"""Create a local certificate authority and mutual-TLS contexts."""

from datetime import datetime, timedelta, timezone
import hashlib
import ipaddress
from pathlib import Path
import re
import ssl

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID


def _validity_window(days):
    if days < 1:
        raise ValueError("certificate validity must be at least one day")
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    return now - timedelta(minutes=1), now + timedelta(days=days)


def _write_private_key(path, private_key):
    path.write_bytes(
        private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
    )
    path.chmod(0o600)


def generate_ca(folder, common_name="MeshWeaver CA", validity_days=3650):
    """Create a self-signed CA; return (certificate_path, private_key_path)."""
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    not_before, not_after = _validity_window(validity_days)
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
    certificate = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(not_before)
        .not_valid_after(not_after)
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=False,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=None,
                decipher_only=None,
            ),
            critical=True,
        )
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(private_key.public_key()),
            critical=False,
        )
        .sign(private_key, hashes.SHA256())
    )
    certificate_path = folder / "ca-cert.pem"
    key_path = folder / "ca-key.pem"
    certificate_path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    _write_private_key(key_path, private_key)
    return certificate_path, key_path


def _node_filename(node_id):
    safe_id = re.sub(r"[^A-Za-z0-9._-]+", "_", node_id).strip("._")
    if not safe_id:
        safe_id = "node"
    suffix = hashlib.sha256(node_id.encode("utf-8")).hexdigest()[:12]
    return f"{safe_id[:48]}-{suffix}"


def _subject_alt_name(name):
    try:
        return x509.IPAddress(ipaddress.ip_address(name))
    except ValueError:
        return x509.DNSName(name)


def generate_node_certificate(
    folder,
    node_id,
    ca_certificate_path,
    ca_key_path,
    validity_days=825,
    subject_alt_names=None,
):
    """Issue a client/server certificate; return (certificate_path, key_path).

    By default, node_id is added as a DNS or IP subject alternative name.
    Pass subject_alt_names to use the hostnames or IP addresses peers connect to.
    """
    if not isinstance(node_id, str) or not node_id:
        raise ValueError("node_id must be a non-empty string")
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    ca_certificate = x509.load_pem_x509_certificate(
        Path(ca_certificate_path).read_bytes()
    )
    ca_key = serialization.load_pem_private_key(
        Path(ca_key_path).read_bytes(),
        password=None,
    )
    if (
        ca_certificate.public_key().public_numbers()
        != ca_key.public_key().public_numbers()
    ):
        raise ValueError("CA certificate and private key do not match")
    try:
        if not ca_certificate.extensions.get_extension_for_class(
            x509.BasicConstraints
        ).value.ca:
            raise ValueError("certificate is not a CA")
    except x509.ExtensionNotFound as exc:
        raise ValueError("certificate is not a CA") from exc

    not_before, not_after = _validity_window(validity_days)
    names = subject_alt_names if subject_alt_names is not None else [node_id]
    if isinstance(names, str):
        names = [names]
    if not names or any(not isinstance(name, str) or not name for name in names):
        raise ValueError("subject alternative names must be non-empty strings")
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, node_id)])
    certificate = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(ca_certificate.subject)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(not_before)
        .not_valid_after(not_after)
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.SubjectAlternativeName([_subject_alt_name(name) for name in names]),
            critical=False,
        )
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=True,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=False,
                crl_sign=False,
                encipher_only=None,
                decipher_only=None,
            ),
            critical=True,
        )
        .add_extension(
            x509.ExtendedKeyUsage(
                [ExtendedKeyUsageOID.CLIENT_AUTH, ExtendedKeyUsageOID.SERVER_AUTH]
            ),
            critical=False,
        )
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(ca_key.public_key()),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    filename = _node_filename(node_id)
    certificate_path = folder / f"{filename}-cert.pem"
    key_path = folder / f"{filename}-key.pem"
    certificate_path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    _write_private_key(key_path, private_key)
    return certificate_path, key_path


def create_server_context(certificate_path, key_path, ca_certificate_path):
    """Build a TLS server context that requires a client certificate."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(str(certificate_path), str(key_path))
    context.load_verify_locations(cafile=str(ca_certificate_path))
    context.verify_mode = ssl.CERT_REQUIRED
    return context


def create_client_context(certificate_path, key_path, ca_certificate_path):
    """Build a TLS client context that verifies the server and presents a cert."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.load_verify_locations(cafile=str(ca_certificate_path))
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(str(certificate_path), str(key_path))
    context.verify_mode = ssl.CERT_REQUIRED
    return context
