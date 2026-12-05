"""Week 1 tests. Run from the project root:  python -m meshweaver.run_tests"""

import asyncio
from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import socket
import ssl
import struct
import tempfile
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from cryptography import x509

from meshweaver import (
    MeshNode,
    TaskNode,
    RemoteTaskError,
    TaskRetryError,
    IntegrityError,
    PeerTable,
    generate_dht_node_id,
    generate_node_id,
    xor_distance,
)
from meshweaver.__main__ import build_parser
from meshweaver.gossip import ResourceRecord
from meshweaver.dashboard import Dashboard
from meshweaver.router import select_best_node
from meshweaver.security import (
    create_client_context,
    create_server_context,
    generate_ca,
    generate_node_certificate,
    generate_signing_key,
    public_key_to_text,
    sign_task,
)
from meshweaver.task_node import (
    _read_frame,
    serialize_task,
    deserialize_task,
    sha256_hex,
)


def run(coro):
    return asyncio.run(coro)


class TestCommandLine(unittest.TestCase):
    def test_dashboard_command_parses_without_starting_a_node(self):
        args = build_parser().parse_args(["dashboard", "--port", "9301"])

        self.assertEqual(args.command, "dashboard")
        self.assertEqual(args.port, 9301)
        self.assertIsNone(args.bootstrap)

    def test_version_option_prints_version_without_starting_a_node(self):
        output = io.StringIO()
        with redirect_stdout(output):
            with self.assertRaises(SystemExit) as exc:
                build_parser().parse_args(["--version"])

        self.assertEqual(exc.exception.code, 0)
        self.assertEqual(output.getvalue().strip(), "meshweaver 0.1.0")


class TestMesh(unittest.TestCase):
    def test_two_nodes_ping_each_other(self):
        async def main():
            async with MeshNode() as a, MeshNode() as b:
                rtt_ab = await a.ping("127.0.0.1", b.port)
                rtt_ba = await b.ping("127.0.0.1", a.port)
                self.assertIsNotNone(rtt_ab)
                self.assertIsNotNone(rtt_ba)
                self.assertIn(b.node_id, a.peers)
                self.assertIn(a.node_id, b.peers)
        run(main())

    def test_ping_dead_peer_times_out(self):
        async def main():
            async with MeshNode() as a:
                self.assertIsNone(await a.ping("127.0.0.1", 9, timeout=0.5))
        run(main())

    def test_garbage_datagram_ignored(self):
        async def main():
            async with MeshNode() as a, MeshNode() as b:
                a._transport.sendto(b"\xff not json", ("127.0.0.1", b.port))
                self.assertIsNotNone(await a.ping("127.0.0.1", b.port))
        run(main())

    def test_bad_udp_hmac_packet_is_dropped(self):
        async def main():
            async with MeshNode(udp_hmac_key="shared secret") as node:
                node._transport.sendto(
                    b'{"type":"PING","id":"test","node_id":"'
                    + b"aa" * 32
                    + b'","hmac":"invalid"}',
                    ("127.0.0.1", node.port),
                )
                await asyncio.sleep(0.02)
                self.assertNotIn("aa" * 32, node.peers)
                self.assertNotIn("aa" * 32, node.peer_table.peers)
        run(main())

    def test_node_stop_is_idempotent(self):
        async def main():
            node = MeshNode()
            await node.start()
            transport = node._transport
            transport_closed = node._transport_closed
            await node.stop()
            await node.stop()
            self.assertIsNone(node._transport)
            self.assertTrue(transport.is_closing())
            self.assertTrue(transport_closed.done())
        run(main())


class TestSerialization(unittest.TestCase):
    def test_roundtrip_lambda_and_closure(self):
        k = 10
        payload, digest = serialize_task(lambda x, y=1: (x + y) * k, 4, y=1)
        func, args, kwargs = deserialize_task(payload, digest)
        self.assertEqual(func(*args, **kwargs), 50)

    def test_tamper_detected(self):
        payload, digest = serialize_task(len, [1, 2, 3])
        with self.assertRaises(IntegrityError):
            deserialize_task(payload[:-1] + b"X", digest)


class TestSecurityCertificates(unittest.TestCase):
    def test_generates_ca_and_node_certificate(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            ca_cert, ca_key = generate_ca(temp_dir)
            node_cert, node_key = generate_node_certificate(
                temp_dir,
                "localhost",
                ca_cert,
                ca_key,
            )

            self.assertTrue(ca_cert.is_file())
            self.assertTrue(ca_key.is_file())
            self.assertTrue(node_cert.is_file())
            self.assertTrue(node_key.is_file())
            ca = x509.load_pem_x509_certificate(ca_cert.read_bytes())
            node = x509.load_pem_x509_certificate(node_cert.read_bytes())
            self.assertTrue(
                ca.extensions.get_extension_for_class(x509.BasicConstraints).value.ca
            )
            self.assertFalse(
                node.extensions.get_extension_for_class(x509.BasicConstraints).value.ca
            )
            self.assertEqual(node.issuer, ca.subject)

    def test_mutual_tls_accepts_a_client_certificate_from_the_ca(self):
        async def main():
            with tempfile.TemporaryDirectory() as temp_dir:
                ca_cert, ca_key = generate_ca(temp_dir)
                server_cert, server_key = generate_node_certificate(
                    temp_dir, "localhost", ca_cert, ca_key
                )
                client_cert, client_key = generate_node_certificate(
                    temp_dir, "client", ca_cert, ca_key
                )
                server_context = create_server_context(
                    server_cert, server_key, ca_cert
                )
                client_context = create_client_context(
                    client_cert, client_key, ca_cert
                )

                async def handle_client(reader, writer):
                    writer.write(b"ok")
                    await writer.drain()
                    writer.close()
                    await writer.wait_closed()

                server = await asyncio.start_server(
                    handle_client,
                    "127.0.0.1",
                    0,
                    ssl=server_context,
                )
                try:
                    port = server.sockets[0].getsockname()[1]
                    writer = None
                    reader, writer = await asyncio.open_connection(
                        "127.0.0.1",
                        port,
                        ssl=client_context,
                        server_hostname="localhost",
                    )
                    self.assertEqual(await reader.readexactly(2), b"ok")
                finally:
                    if writer is not None:
                        writer.close()
                        await asyncio.gather(
                            writer.wait_closed(),
                            return_exceptions=True,
                        )
                    server.close()
                    await server.wait_closed()
        run(main())

    def test_mutual_tls_rejects_a_client_certificate_from_another_ca(self):
        async def main():
            with tempfile.TemporaryDirectory() as temp_dir:
                trusted_dir = os.path.join(temp_dir, "trusted")
                untrusted_dir = os.path.join(temp_dir, "untrusted")
                trusted_ca, trusted_key = generate_ca(trusted_dir)
                other_ca, other_key = generate_ca(untrusted_dir)
                server_cert, server_key = generate_node_certificate(
                    trusted_dir, "localhost", trusted_ca, trusted_key
                )
                client_cert, client_key = generate_node_certificate(
                    untrusted_dir, "untrusted-client", other_ca, other_key
                )
                server_context = create_server_context(
                    server_cert, server_key, trusted_ca
                )
                client_context = create_client_context(
                    client_cert, client_key, trusted_ca
                )

                async def handle_client(reader, writer):
                    writer.write(b"accepted")
                    await writer.drain()
                    writer.close()
                    await writer.wait_closed()

                server = await asyncio.start_server(
                    handle_client,
                    "127.0.0.1",
                    0,
                    ssl=server_context,
                )
                try:
                    port = server.sockets[0].getsockname()[1]
                    writer = None
                    with self.assertRaises(
                        (ssl.SSLError, asyncio.IncompleteReadError, ConnectionError)
                    ):
                        reader, writer = await asyncio.open_connection(
                            "127.0.0.1",
                            port,
                            ssl=client_context,
                            server_hostname="localhost",
                        )
                        await reader.readexactly(1)
                finally:
                    if writer is not None:
                        writer.close()
                        await asyncio.gather(
                            writer.wait_closed(),
                            return_exceptions=True,
                        )
                    server.close()
                    await server.wait_closed()
        run(main())

    def test_task_transfer_uses_mutual_tls(self):
        async def main():
            with tempfile.TemporaryDirectory() as temp_dir:
                ca_cert, ca_key = generate_ca(temp_dir)
                server_cert, server_key = generate_node_certificate(
                    temp_dir,
                    "server",
                    ca_cert,
                    ca_key,
                    subject_alt_names=["127.0.0.1"],
                )
                client_cert, client_key = generate_node_certificate(
                    temp_dir,
                    "client",
                    ca_cert,
                    ca_key,
                    subject_alt_names=["127.0.0.1"],
                )
                async with TaskNode(
                    tls_certfile=server_cert,
                    tls_keyfile=server_key,
                    tls_ca_file=ca_cert,
                    gossip_interval=3600,
                ) as server:
                    async with TaskNode(
                        tls_certfile=client_cert,
                        tls_keyfile=client_key,
                        tls_ca_file=ca_cert,
                        gossip_interval=3600,
                    ) as client:
                        result = await client.submit(
                            "127.0.0.1",
                            server.port,
                            lambda value: value * 2,
                            21,
                        )
                        self.assertEqual(result, 42)
                        self.assertEqual(server.tasks_executed, 1)
        run(main())

    def test_task_transfer_rejects_client_certificate_from_another_ca(self):
        async def main():
            with tempfile.TemporaryDirectory() as temp_dir:
                trusted_dir = os.path.join(temp_dir, "trusted")
                untrusted_dir = os.path.join(temp_dir, "untrusted")
                trusted_ca, trusted_key = generate_ca(trusted_dir)
                other_ca, other_key = generate_ca(untrusted_dir)
                server_cert, server_key = generate_node_certificate(
                    trusted_dir,
                    "server",
                    trusted_ca,
                    trusted_key,
                    subject_alt_names=["127.0.0.1"],
                )
                client_cert, client_key = generate_node_certificate(
                    untrusted_dir,
                    "untrusted-client",
                    other_ca,
                    other_key,
                    subject_alt_names=["127.0.0.1"],
                )
                async with TaskNode(
                    tls_certfile=server_cert,
                    tls_keyfile=server_key,
                    tls_ca_file=trusted_ca,
                    gossip_interval=3600,
                ) as server:
                    async with TaskNode(
                        tls_certfile=client_cert,
                        tls_keyfile=client_key,
                        tls_ca_file=trusted_ca,
                        gossip_interval=3600,
                    ) as client:
                        with self.assertRaises(
                            (ssl.SSLError, asyncio.IncompleteReadError, ConnectionError)
                        ):
                            await client.submit(
                                "127.0.0.1",
                                server.port,
                                lambda: "must not run",
                            )
                        self.assertEqual(server.tasks_executed, 0)
        run(main())


class TestSignedTaskRequests(unittest.TestCase):
    @staticmethod
    def _write_trusted_peers(path, public_keys):
        Path(path).write_text(json.dumps(list(public_keys)), encoding="utf-8")

    @staticmethod
    async def _send_request(client, port, payload, signed_fields=None):
        header = {
            "type": "TASK",
            "task_id": "signed-task-test",
            "node_id": client.node_id,
        }
        if signed_fields is not None:
            header.update(signed_fields)
        header["size"] = len(payload)
        header["sha256"] = sha256_hex(payload)
        encoded_header = json.dumps(header).encode("utf-8")
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            writer.write(
                struct.pack(">I", len(encoded_header))
                + encoded_header
                + payload
            )
            await writer.drain()
            return await _read_frame(reader)
        finally:
            writer.close()
            await asyncio.gather(writer.wait_closed(), return_exceptions=True)

    def test_valid_signed_task_runs(self):
        async def main():
            with tempfile.TemporaryDirectory() as temp_dir:
                server_key = generate_signing_key()
                client_key = generate_signing_key()
                server_trust = os.path.join(temp_dir, "server-trust.json")
                client_trust = os.path.join(temp_dir, "client-trust.json")
                self._write_trusted_peers(
                    server_trust, [public_key_to_text(client_key)]
                )
                self._write_trusted_peers(client_trust, [])
                async with TaskNode(
                    signing_key=server_key,
                    trusted_peers_file=server_trust,
                    gossip_interval=3600,
                ) as server:
                    async with TaskNode(
                        signing_key=client_key,
                        trusted_peers_file=client_trust,
                        gossip_interval=3600,
                    ) as client:
                        result = await client.submit(
                            "127.0.0.1",
                            server.port,
                            lambda value: value * 2,
                            21,
                        )
                        self.assertEqual(result, 42)
                        self.assertEqual(server.tasks_executed, 1)
        run(main())

    def test_unsigned_task_is_rejected(self):
        async def main():
            with tempfile.TemporaryDirectory() as temp_dir:
                server_key = generate_signing_key()
                trust_file = os.path.join(temp_dir, "trust.json")
                self._write_trusted_peers(trust_file, [])
                async with TaskNode(
                    signing_key=server_key,
                    trusted_peers_file=trust_file,
                    gossip_interval=3600,
                ) as server:
                    async with TaskNode(gossip_interval=3600) as client:
                        with self.assertRaisesRegex(
                            RemoteTaskError, "signature|trusted"
                        ):
                            await client.submit(
                                "127.0.0.1",
                                server.port,
                                lambda: "must not run",
                            )
                        self.assertEqual(server.tasks_executed, 0)
        run(main())

    def test_signature_made_by_wrong_key_is_rejected(self):
        async def main():
            with tempfile.TemporaryDirectory() as temp_dir:
                trusted_key = generate_signing_key()
                wrong_key = generate_signing_key()
                server_key = generate_signing_key()
                server_trust = os.path.join(temp_dir, "server-trust.json")
                client_trust = os.path.join(temp_dir, "client-trust.json")
                self._write_trusted_peers(
                    server_trust, [public_key_to_text(trusted_key)]
                )
                self._write_trusted_peers(client_trust, [])
                async with TaskNode(
                    signing_key=server_key,
                    trusted_peers_file=server_trust,
                    gossip_interval=3600,
                ) as server:
                    async with TaskNode(
                        signing_key=wrong_key,
                        trusted_peers_file=client_trust,
                        gossip_interval=3600,
                    ) as client:
                        payload, _ = serialize_task(lambda: "must not run")
                        signed_fields = sign_task(
                            wrong_key, payload, time.time(), "wrong-key-nonce"
                        )
                        signed_fields["public_key"] = public_key_to_text(trusted_key)
                        header, body = await self._send_request(
                            client, server.port, payload, signed_fields
                        )
                        self.assertEqual(header["type"], "ERROR")
                        self.assertEqual(
                            json.loads(body)["kind"], "TaskAuthenticationError"
                        )
                        self.assertEqual(server.tasks_executed, 0)
        run(main())

    def test_unknown_signing_key_is_rejected(self):
        async def main():
            with tempfile.TemporaryDirectory() as temp_dir:
                server_key = generate_signing_key()
                client_key = generate_signing_key()
                unknown_key = generate_signing_key()
                server_trust = os.path.join(temp_dir, "server-trust.json")
                client_trust = os.path.join(temp_dir, "client-trust.json")
                self._write_trusted_peers(
                    server_trust, [public_key_to_text(unknown_key)]
                )
                self._write_trusted_peers(client_trust, [])
                async with TaskNode(
                    signing_key=server_key,
                    trusted_peers_file=server_trust,
                    gossip_interval=3600,
                ) as server:
                    async with TaskNode(
                        signing_key=client_key,
                        trusted_peers_file=client_trust,
                        gossip_interval=3600,
                    ) as client:
                        with self.assertRaisesRegex(
                            RemoteTaskError, "not trusted"
                        ):
                            await client.submit(
                                "127.0.0.1",
                                server.port,
                                lambda: "must not run",
                            )
                        self.assertEqual(server.tasks_executed, 0)
        run(main())

    def test_tampered_signed_payload_is_rejected_before_unpickling(self):
        async def main():
            with tempfile.TemporaryDirectory() as temp_dir:
                server_key = generate_signing_key()
                client_key = generate_signing_key()
                server_trust = os.path.join(temp_dir, "server-trust.json")
                client_trust = os.path.join(temp_dir, "client-trust.json")
                self._write_trusted_peers(
                    server_trust, [public_key_to_text(client_key)]
                )
                self._write_trusted_peers(client_trust, [])
                async with TaskNode(
                    signing_key=server_key,
                    trusted_peers_file=server_trust,
                    gossip_interval=3600,
                ) as server:
                    async with TaskNode(
                        signing_key=client_key,
                        trusted_peers_file=client_trust,
                        gossip_interval=3600,
                    ) as client:
                        payload, _ = serialize_task(lambda: "must not run")
                        signed_fields = sign_task(
                            client_key, payload, time.time(), "tampered-nonce"
                        )
                        tampered_payload = payload[:-1] + bytes(
                            [payload[-1] ^ 1]
                        )
                        header, body = await self._send_request(
                            client, server.port, tampered_payload, signed_fields
                        )
                        self.assertEqual(header["type"], "ERROR")
                        self.assertEqual(
                            json.loads(body)["kind"], "TaskAuthenticationError"
                        )
                        self.assertEqual(server.tasks_executed, 0)
        run(main())

    def test_expired_signed_task_is_rejected(self):
        async def main():
            with tempfile.TemporaryDirectory() as temp_dir:
                server_key = generate_signing_key()
                client_key = generate_signing_key()
                server_trust = os.path.join(temp_dir, "server-trust.json")
                client_trust = os.path.join(temp_dir, "client-trust.json")
                self._write_trusted_peers(
                    server_trust, [public_key_to_text(client_key)]
                )
                self._write_trusted_peers(client_trust, [])
                async with TaskNode(
                    signing_key=server_key,
                    trusted_peers_file=server_trust,
                    gossip_interval=3600,
                ) as server:
                    async with TaskNode(
                        signing_key=client_key,
                        trusted_peers_file=client_trust,
                        gossip_interval=3600,
                    ) as client:
                        payload, _ = serialize_task(lambda: "must not run")
                        signed_fields = sign_task(
                            client_key,
                            payload,
                            time.time() - 61,
                            "expired-nonce",
                        )
                        header, body = await self._send_request(
                            client, server.port, payload, signed_fields
                        )
                        self.assertEqual(header["type"], "ERROR")
                        self.assertIn(
                            "timestamp", json.loads(body)["message"]
                        )
                        self.assertEqual(server.tasks_executed, 0)
        run(main())

    def test_replayed_signed_task_is_rejected(self):
        async def main():
            with tempfile.TemporaryDirectory() as temp_dir:
                server_key = generate_signing_key()
                client_key = generate_signing_key()
                server_trust = os.path.join(temp_dir, "server-trust.json")
                client_trust = os.path.join(temp_dir, "client-trust.json")
                self._write_trusted_peers(
                    server_trust, [public_key_to_text(client_key)]
                )
                self._write_trusted_peers(client_trust, [])
                async with TaskNode(
                    signing_key=server_key,
                    trusted_peers_file=server_trust,
                    gossip_interval=3600,
                ) as server:
                    async with TaskNode(
                        signing_key=client_key,
                        trusted_peers_file=client_trust,
                        gossip_interval=3600,
                    ) as client:
                        payload, _ = serialize_task(sum, [1, 2, 3])
                        signed_fields = sign_task(
                            client_key,
                            payload,
                            time.time() + 30,
                            "replayed-nonce",
                        )
                        first_header, _ = await self._send_request(
                            client, server.port, payload, signed_fields
                        )
                        second_header, second_body = await self._send_request(
                            client, server.port, payload, signed_fields
                        )
                        self.assertEqual(first_header["type"], "RESULT")
                        self.assertEqual(second_header["type"], "ERROR")
                        self.assertEqual(
                            json.loads(second_body)["kind"], "TaskAuthenticationError"
                        )
                        self.assertEqual(server.tasks_executed, 1)
        run(main())


class TestDHT(unittest.TestCase):
    def test_node_ids_are_unique(self):
        ids = {generate_dht_node_id() for _ in range(100)}
        self.assertEqual(len(ids), 100)
        self.assertTrue(all(len(node_id) == 64 for node_id in ids))

    def test_package_generate_node_id_keeps_kademlia_api(self):
        node_id = generate_node_id()
        self.assertIsInstance(node_id, int)
        self.assertLess(node_id, 2**160)

    def test_xor_distance(self):
        first = "00" * 32
        second = "ff" * 32
        self.assertEqual(xor_distance(first, second), int("ff" * 32, 16))
        with self.assertRaises(ValueError):
            xor_distance("00", "0")

    def test_peer_table_insert_duplicate_self_and_ranking(self):
        local = "00" * 32
        table = PeerTable(local)
        peers = [
            ("11" * 32, "127.0.0.1", 9001),
            ("22" * 32, "127.0.0.1", 9002),
            ("33" * 32, "127.0.0.1", 9003),
        ]
        for peer_id, host, port in peers:
            self.assertTrue(table.insert(peer_id, host, port))
        self.assertFalse(table.insert(local, "127.0.0.1", 9000))
        self.assertTrue(table.insert(peers[0][0], "127.0.0.1", 9004))
        self.assertEqual(len(table.peers), 3)
        ranked = table.rank("10" * 32)
        self.assertEqual(ranked[0][0], "11" * 32)

    def test_peer_is_removed_after_three_failed_probes(self):
        peer_id = "11" * 32
        table = PeerTable("00" * 32)
        self.assertTrue(table.insert(peer_id, "127.0.0.1", 9001))
        self.assertFalse(table.mark_failure(peer_id))
        self.assertFalse(table.mark_failure(peer_id))
        self.assertTrue(table.mark_failure(peer_id))
        self.assertNotIn(peer_id, table.peers)

    def test_invalid_discovery_message_is_ignored(self):
        async def main():
            async with MeshNode() as node:
                node._transport.sendto(
                    b'{"type":"PEERS_FOUND","node_id":"bad","peers":"wrong"}',
                    ("127.0.0.1", node.port),
                )
                await asyncio.sleep(0.02)
                self.assertEqual(len(node.peers), 0)
        run(main())

    def test_three_nodes_propagate_peers_bootstrapping_through_b(self):
        async def main():
            async with MeshNode(gossip_interval=3600) as a:
                async with MeshNode(
                    bootstrap_nodes=[("127.0.0.1", a.port)],
                    gossip_interval=3600,
                ) as b:
                    await asyncio.sleep(0.05)
                    async with MeshNode(
                        bootstrap_nodes=[("127.0.0.1", b.port)],
                        gossip_interval=3600,
                    ) as c:
                        await asyncio.sleep(0.15)
                        self.assertIn(b.node_id, a.peers)
                        self.assertIn(a.node_id, b.peers)
                        self.assertIn(b.node_id, c.peers)
                        self.assertIn(c.node_id, b.peers)
                        self.assertIn(c.node_id, a.peers)
        run(main())


class TestGossip(unittest.TestCase):
    def test_local_resource_metrics_are_collected_and_valid(self):
        async def main():
            async with MeshNode(gossip_interval=3600) as node:
                message = await node.gossip.collect_local()
                self.assertIn(message["node_id"], node.gossip.records)
                record = node.gossip.records[message["node_id"]]
                self.assertGreaterEqual(record.cpu_percent, 0)
                self.assertLessEqual(record.cpu_percent, 100)
                self.assertGreaterEqual(record.ram_percent, 0)
                self.assertLessEqual(record.ram_percent, 100)
        run(main())

    def test_two_nodes_exchange_metrics_and_duplicate_is_ignored(self):
        async def main():
            async with MeshNode(gossip_interval=3600) as a:
                async with MeshNode(gossip_interval=3600) as b:
                    message = await a.gossip.collect_local()
                    await b.ping("127.0.0.1", a.port)
                    await asyncio.sleep(0.10)
                    self.assertIn(a.node_id, b.gossip.records)
                    self.assertFalse(b.gossip.update(message))
        run(main())

    def test_three_nodes_and_expiration(self):
        async def main():
            async with MeshNode(gossip_interval=0.05, stale_after=1.0) as a:
                async with MeshNode(
                    bootstrap_nodes=[("127.0.0.1", a.port)],
                    gossip_interval=0.05,
                    stale_after=1.0,
                ) as b:
                    async with MeshNode(
                        bootstrap_nodes=[("127.0.0.1", b.port)],
                        gossip_interval=0.05,
                        stale_after=1.0,
                    ) as c:
                        nodes = (a, b, c)
                        node_ids = {node.node_id for node in nodes}

                        async def wait_for_convergence():
                            while not all(
                                node_ids.issubset(node.gossip.get_all_resources())
                                for node in nodes
                            ):
                                await asyncio.sleep(0.02)

                        await asyncio.wait_for(wait_for_convergence(), timeout=2.0)
                        c.gossip.records[c.node_id].timestamp = 0
                        self.assertEqual(c.gossip.get_resource(c.node_id), None)
        run(main())

    def test_refresh_removes_unreachable_peer(self):
        async def main():
            a = MeshNode(
                gossip_interval=3600,
                refresh_interval=0.02,
                peer_timeout=0.03,
            )
            b = MeshNode(gossip_interval=3600, refresh_interval=0)
            await a.start()
            await b.start()
            try:
                await b.ping("127.0.0.1", a.port)
                self.assertIn(b.node_id, a.peer_table.peers)
                await b.stop()

                async def wait_for_removal():
                    while b.node_id in a.peer_table.peers:
                        await asyncio.sleep(0.02)

                await asyncio.wait_for(wait_for_removal(), timeout=1.0)
                self.assertNotIn(b.node_id, a.peers)
            finally:
                await a.stop()
                await b.stop()

    def test_gossip_stops_with_node_and_task_execution_survives(self):
        async def main():
            async with TaskNode(gossip_interval=3600) as server:
                async with TaskNode(
                    bootstrap_nodes=[("127.0.0.1", server.port)],
                    gossip_interval=3600,
                ) as client:
                    self.assertFalse(client.gossip._task.done())
                    result = await client.submit(
                        "127.0.0.1", server.port, lambda x: x * 2, 21
                    )
                    self.assertEqual(result, 42)
            self.assertTrue(client.gossip._task is None)
        run(main())


class TestRouter(unittest.TestCase):
    def test_selects_lowest_cpu_then_ram_from_fresh_records(self):
        now = 100.0
        peers = SimpleNamespace(
            interval=5.0,
            records={
                "higher-cpu": ResourceRecord(
                    "higher-cpu", 20.0, 10.0, now, 1, "message-1"
                ),
                "higher-ram": ResourceRecord(
                    "higher-ram", 10.0, 40.0, now, 1, "message-2"
                ),
                "best": ResourceRecord(
                    "best", 10.0, 20.0, now, 1, "message-3"
                ),
                "stale": ResourceRecord(
                    "stale", 0.0, 0.0, now - 16.0, 1, "message-4"
                ),
            },
        )

        with patch("meshweaver.router.time.time", return_value=now):
            self.assertEqual(select_best_node(peers), "best")

    def test_returns_none_when_every_record_is_stale(self):
        now = 100.0
        peers = SimpleNamespace(
            interval=5.0,
            records={
                "stale": ResourceRecord(
                    "stale", 1.0, 1.0, now - 16.0, 1, "message-1"
                )
            },
        )

        with patch("meshweaver.router.time.time", return_value=now):
            self.assertIsNone(select_best_node(peers))


class TestDashboard(unittest.TestCase):
    def test_task_table_shows_latest_ten_event_rows(self):
        dashboard = Dashboard(SimpleNamespace())
        with patch("meshweaver.dashboard.time.monotonic", return_value=100.0):
            for index in range(12):
                dashboard._on_task_event(
                    f"task-{index:02}",
                    f"node-{index:02}-long-id",
                    "done" if index == 11 else "running",
                    index,
                )
        with patch("meshweaver.dashboard.time.monotonic", return_value=106.25):
            table = dashboard.build_task_table()

        rows = [
            [column._cells[index] for column in table.columns]
            for index in range(len(table.rows))
        ]
        self.assertEqual(len(rows), 10)
        self.assertEqual(
            [cell.plain if hasattr(cell, "plain") else cell for cell in rows[0]],
            ["task-02", "node-02-long", "RUNNING", "2", "6.2s"],
        )
        self.assertEqual(rows[-1][2].plain, "DONE")
        self.assertEqual(rows[-1][2].style, "bold green")

    def test_build_table_shows_local_peer_metrics_and_heartbeat_status(self):
        now = 100.0
        local_id = "local-node-id"
        alive_id = "alive-peer-id"
        dead_id = "dead-peer-id"
        peer_table = SimpleNamespace(
            peers={
                alive_id: ("127.0.0.1", 9001),
                dead_id: ("127.0.0.2", 9002),
            },
            _failures={},
            items=lambda: iter(
                [
                    (alive_id, "127.0.0.1", 9001),
                    (dead_id, "127.0.0.2", 9002),
                ]
            ),
        )
        node = SimpleNamespace(
            node_id=local_id,
            host="127.0.0.1",
            port=9000,
            peer_table=peer_table,
            gossip=SimpleNamespace(
                stale_after=30.0,
                records={
                    local_id: ResourceRecord(
                        local_id, 5.0, 10.0, 99.0, 1, "local-message"
                    ),
                    alive_id: ResourceRecord(
                        alive_id, 20.25, 30.75, 95.0, 1, "alive-message"
                    ),
                }
            ),
            _heartbeat_failures={dead_id: 3},
            max_missed_heartbeats=3,
            _server_ssl_context=object(),
            _client_ssl_context=None,
            _udp_hmac_key=b"shared",
            _signing_key=object(),
        )
        dashboard = Dashboard(node)
        table = dashboard.build_table(now=now)

        def plain(cell):
            return cell.plain if hasattr(cell, "plain") else str(cell)

        rows = [
            [plain(column._cells[index]) for column in table.columns]
            for index in range(len(table.rows))
        ]
        self.assertEqual(len(rows), 3)
        self.assertEqual(
            rows[0],
            [
                "local-node-i (local)",
                "127.0.0.1:9000",
                "5.0%",
                "10.0%",
                "1.0s",
                "LOCAL",
            ],
        )
        self.assertEqual(
            rows[1],
            [
                alive_id[:12],
                "127.0.0.1:9001",
                "20.2%",
                "30.8%",
                "5.0s",
                "ALIVE",
            ],
        )
        self.assertEqual(rows[2][0], dead_id[:12])
        self.assertEqual(rows[2][-1], "DEAD")
        self.assertEqual(rows[2][2:5], ["-", "-", "-"])
        header = dashboard.build_header().renderable.plain
        self.assertIn("Peers: 2", header)
        self.assertIn("TLS: ON", header)
        self.assertIn("HMAC: ON", header)
        self.assertIn("Signing: ON", header)

    def test_build_table_uses_authoritative_peer_addresses(self):
        first_id = "first-peer-id"
        second_id = "second-peer-id"
        peer_table = SimpleNamespace(
            peers={
                first_id: ("127.0.0.1", 9001),
                second_id: ("127.0.0.1", 9001),
            },
            _failures={},
            items=lambda: iter(
                [
                    (first_id, "127.0.0.1", 9001),
                    (second_id, "127.0.0.1", 9001),
                ]
            ),
        )
        node = SimpleNamespace(
            node_id="local-node-id",
            host="127.0.0.1",
            port=9000,
            peer_table=peer_table,
            gossip=SimpleNamespace(stale_after=30.0, records={}),
            _heartbeat_failures={},
            max_missed_heartbeats=3,
        )
        dashboard = Dashboard(
            node,
            peer_addresses={
                first_id: ("127.0.0.2", 9002),
                second_id: ("127.0.0.3", 9003),
            },
        )
        table = dashboard.build_table(now=100.0)
        addresses = [
            table.columns[1]._cells[index]
            for index in range(1, len(table.rows))
        ]
        self.assertEqual(addresses, ["127.0.0.2:9002", "127.0.0.3:9003"])

    def test_peer_with_expired_gossip_is_stale(self):
        now = 100.0
        peer_id = "stale-peer-id"
        peer_table = SimpleNamespace(
            peers={peer_id: ("127.0.0.1", 9001)},
            _failures={},
            items=lambda: iter([(peer_id, "127.0.0.1", 9001)]),
        )
        node = SimpleNamespace(
            node_id="local-node-id",
            host="127.0.0.1",
            port=9000,
            peer_table=peer_table,
            gossip=SimpleNamespace(
                stale_after=30.0,
                records={
                    peer_id: ResourceRecord(
                        peer_id, 0.0, 20.0, now - 64.8, 1, "stale-message"
                    )
                },
            ),
            _heartbeat_failures={},
            max_missed_heartbeats=3,
        )
        table = Dashboard(node).build_table(now=now)
        status = table.columns[-1]._cells[-1]
        self.assertEqual(status.plain, "STALE")


class TestRemoteExecution(unittest.TestCase):
    def test_task_listeners_receive_creation_and_state_changes(self):
        async def main():
            async with TaskNode(gossip_interval=3600) as node:
                events = []
                node.add_task_listener(lambda *event: events.append(event))
                task = node.submit_task(lambda value: value + 1, 41)
                self.assertEqual(await task, 42)

                with self.assertRaises(ZeroDivisionError):
                    await node.submit_task(lambda: 1 / 0)

                first_task_events = [
                    event for event in events if event[0] == task.task_id
                ]
                self.assertEqual(
                    [event[2] for event in first_task_events],
                    ["pending", "running", "done"],
                )
                self.assertIsNone(first_task_events[0][1])
                self.assertTrue(
                    all(event[1] == node.node_id for event in first_task_events[1:])
                )
                self.assertTrue(all(event[3] == 0 for event in first_task_events))
                self.assertEqual(events[-1][2:], ("failed", 0))
        run(main())

    def test_submit_task_local_fallback(self):
        async def main():
            async with TaskNode(gossip_interval=3600) as node:
                result = await node.submit_task(lambda a, b: a + b, 20, 22)
                self.assertEqual(result, 42)
                self.assertEqual(set(node.task_states.values()), {"done"})
        run(main())

    def test_submit_task_tracks_pending_running_done_and_failed(self):
        async def main():
            async with TaskNode(gossip_interval=3600) as node:
                task = node.submit_task(lambda x: x * 2, 21)
                task_id = task.task_id
                self.assertEqual(node.task_states[task_id], "pending")
                await asyncio.sleep(0)
                self.assertEqual(node.task_states[task_id], "running")
                self.assertEqual(await task, 42)
                self.assertEqual(node.task_states[task_id], "done")

                failed = node.submit_task(lambda: 1 / 0)
                failed_id = failed.task_id
                with self.assertRaises(ZeroDivisionError):
                    await failed
                self.assertEqual(node.task_states[failed_id], "failed")
        run(main())

    def test_submit_task_runs_successfully_on_selected_remote_peer(self):
        async def main():
            async with TaskNode(gossip_interval=3600) as server:
                async with TaskNode(gossip_interval=3600) as client:
                    client.peer_table.insert(
                        server.node_id,
                        "127.0.0.1",
                        server.port,
                    )
                    client.gossip.records[server.node_id] = ResourceRecord(
                        server.node_id,
                        10.0,
                        20.0,
                        time.time(),
                        1,
                        "remote-task-test",
                    )
                    task = client.submit_task(lambda a, b: a * b, 6, 7)
                    task_id = task.task_id
                    self.assertEqual(await task, 42)
                    self.assertEqual(client.task_states[task_id], "done")
                    self.assertEqual(server.tasks_executed, 1)
        run(main())

    def test_submit_task_reroutes_when_assigned_peer_stops(self):
        async def main():
            first = TaskNode(
                gossip_interval=3600,
                heartbeat_interval=0.02,
                max_missed_heartbeats=2,
                peer_timeout=0.02,
            )
            second = TaskNode(gossip_interval=3600)
            client = TaskNode(
                gossip_interval=3600,
                heartbeat_interval=0.02,
                max_missed_heartbeats=2,
                max_task_retries=2,
                peer_timeout=0.02,
            )
            await first.start()
            await second.start()
            await client.start()
            try:
                for peer in (first, second):
                    client.peer_table.insert(peer.node_id, "127.0.0.1", peer.port)
                now = time.time()
                client.gossip.records[first.node_id] = ResourceRecord(
                    first.node_id, 1.0, 10.0, now, 1, "first-task-peer"
                )
                client.gossip.records[second.node_id] = ResourceRecord(
                    second.node_id, 50.0, 10.0, now, 1, "second-task-peer"
                )

                async def slow_task():
                    await asyncio.sleep(0.5)
                    return "completed"

                task = client.submit_task(slow_task)
                task_id = task.task_id

                async def wait_for_assignment():
                    while not first._writers:
                        await asyncio.sleep(0.005)

                await asyncio.wait_for(wait_for_assignment(), timeout=1.0)
                await asyncio.sleep(0.03)
                await first.stop()

                self.assertEqual(await asyncio.wait_for(task, timeout=2.0), "completed")
                self.assertEqual(client.task_states[task_id], "done")
                self.assertEqual(second.tasks_executed, 1)
            finally:
                await client.stop()
                await second.stop()
                await first.stop()
        run(main())

    def test_submit_task_stops_after_retry_limit(self):
        async def main():
            peer = TaskNode(
                gossip_interval=3600,
                heartbeat_interval=0.01,
                max_missed_heartbeats=2,
                peer_timeout=0.01,
            )
            client = TaskNode(
                gossip_interval=3600,
                heartbeat_interval=0.01,
                max_missed_heartbeats=2,
                max_task_retries=0,
                peer_timeout=0.01,
            )
            await peer.start()
            await client.start()
            try:
                client.peer_table.insert(peer.node_id, "127.0.0.1", peer.port)
                client.gossip.records[peer.node_id] = ResourceRecord(
                    peer.node_id, 1.0, 10.0, time.time(), 1, "stopped-peer"
                )
                await peer.stop()

                task = client.submit_task(lambda: "unreachable")
                with self.assertRaisesRegex(TaskRetryError, "unavailable"):
                    await asyncio.wait_for(task, timeout=1.0)
                self.assertEqual(client.task_states[task.task_id], "failed")
            finally:
                await client.stop()
                await peer.stop()
        run(main())

    def test_fixed_port_start_failure_closes_udp_transport(self):
        async def main():
            blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            blocker.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            blocker.bind(("127.0.0.1", 0))
            blocker.listen()
            port = blocker.getsockname()[1]
            node = TaskNode(port=port)
            try:
                with self.assertRaises(OSError):
                    await node.start()
                self.assertIsNone(node._transport)
                self.assertIsNone(node._server)
            finally:
                await node.stop()
                blocker.close()
        run(main())

    def test_repeated_start_and_stop_are_idempotent(self):
        async def main():
            node = TaskNode(gossip_interval=3600)
            await node.start()
            server = node._server
            await node.start()
            self.assertIs(node._server, server)
            await node.stop()
            await node.stop()
            self.assertIsNone(node._server)
            self.assertIsNone(node._transport)
        run(main())

    def test_execute_lambda_remotely(self):
        async def main():
            async with TaskNode() as server, TaskNode() as client:
                r = await client.submit("127.0.0.1", server.port, lambda a, b: a * b, 6, 7)
                self.assertEqual(r, 42)
                self.assertEqual(server.tasks_executed, 1)
        run(main())

    def test_execute_function_with_closure_and_kwargs(self):
        async def main():
            factor = 3
            def scale(xs, *, offset=0):
                return [x * factor + offset for x in xs]
            async with TaskNode() as server, TaskNode() as client:
                r = await client.submit("127.0.0.1", server.port, scale, [1, 2, 3], offset=1)
                self.assertEqual(r, [4, 7, 10])
        run(main())

    def test_execute_async_function(self):
        async def main():
            async def slow_add(a, b):
                await asyncio.sleep(0.05)
                return a + b
            async with TaskNode() as server, TaskNode() as client:
                self.assertEqual(await client.submit("127.0.0.1", server.port, slow_add, 2, 3), 5)
        run(main())

    def test_remote_exception_propagates(self):
        async def main():
            async with TaskNode() as server, TaskNode() as client:
                with self.assertRaises(RemoteTaskError) as ctx:
                    await client.submit("127.0.0.1", server.port, lambda: 1 / 0)
                self.assertIn("ZeroDivisionError", str(ctx.exception))
        run(main())

    def test_tampered_payload_rejected_by_receiver(self):
        async def main():
            async with TaskNode() as server, TaskNode() as client:
                payload, digest = serialize_task(lambda: "should never run")
                bad = payload[:-1] + bytes([payload[-1] ^ 0xFF])
                with self.assertRaises(IntegrityError):
                    await client._submit_raw("127.0.0.1", server.port, bad, digest)
                self.assertEqual(server.tasks_executed, 0)
        run(main())

    def test_large_payload(self):
        async def main():
            data = list(range(200_000))
            async with TaskNode() as server, TaskNode() as client:
                self.assertEqual(await client.submit("127.0.0.1", server.port, sum, data), sum(data))
        run(main())

    def test_concurrent_tasks(self):
        async def main():
            async with TaskNode() as server, TaskNode() as client:
                rs = await asyncio.gather(*[
                    client.submit("127.0.0.1", server.port, lambda n: n * n, i) for i in range(20)
                ])
                self.assertEqual(rs, [i * i for i in range(20)])
        run(main())

    def test_mesh_and_task_share_one_port(self):
        async def main():
            async with TaskNode() as a, TaskNode() as b:
                self.assertIsNotNone(await a.ping("127.0.0.1", b.port))
                self.assertEqual(await a.submit("127.0.0.1", b.port, str.upper, "ok"), "OK")
        run(main())


if __name__ == "__main__":
    unittest.main(verbosity=2)
