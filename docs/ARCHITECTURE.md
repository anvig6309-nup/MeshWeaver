# MeshWeaver Architecture

## System Overview

MeshWeaver is a Python 3.10+ peer-to-peer distributed task framework. It separates lightweight UDP control traffic from TCP task execution. UDP carries ping/discovery/gossip messages, while a TaskNode starts a TCP listener on the same port number for framed task requests and responses.

```text
+----------------------+          UDP JSON datagrams             +----------------------+
|      Mesh/Client     |  PING/PONG, FIND_PEERS, PEERS_FOUND,  |      Peer Mesh       |
|      TaskNode        |  GOSSIP_RESOURCE, optional HMAC       |      TaskNodes       |
+----------+-----------+<---------------------------------------->+----------+-----------+
           |                                                              |
           | gossip resources / peer table / heartbeat                     | gossip resources
           v                                                              v
+----------------------+           load-aware routing           +----------------------+
|   Task Submission    |---------------------------------------->|   Remote Executor    |
| submit_task / submit |  TASK frame over TCP (mTLS optional)  |   TCP / cloudpickle  |
+----------+-----------+                                        +----------+-----------+
           |                                                              |
           | result, error, or peer failure                                  |
           +----------------------<---------------------------------------+
                                           |
                           re-route to another eligible peer
                                           |
+----------------------+<------------------+--------------------------+----------------------+
|  Security Envelope   | Optional mTLS, UDP HMAC-SHA256, Ed25519 signing, replay/allowlist checks |
+---------------------------------------------------------------------------------------------+
```

## Modules

| Module | Responsibility |
|---|---|
| `mesh_node.py` | Async UDP transport, node lifecycle, ping/pong, bootstrap discovery, peer refresh, and datagram dispatch. |
| `dht.py` | Live 256-bit hexadecimal node IDs, XOR distance, XOR-ranked peer lookup, bounded peer buckets, and three-failure peer removal. |
| `kademlia.py` | Standalone 160-bit Kademlia-style data structures: Contact, KBucket, and RoutingTable. It does not implement live network RPCs. |
| `gossip.py` | Collect CPU and RAM percentages with psutil, version and deduplicate gossip messages, forward them, and expire stale records. |
| `router.py` | Select the lowest-load eligible gossip peer, excluding the local and already-attempted nodes. |
| `task_node.py` | Task serialization, TCP framing, local/remote execution, task state events, heartbeat monitoring, and bounded re-routing. |
| `dashboard.py` | Rich terminal display for peer health, gossip metrics, security modes, and the latest ten task events. |
| `security/certs.py` | Local CA creation and CA-signed RSA certificates, including TLS server/client contexts for mutual TLS. |
| `security/signing.py` | Ed25519 key generation/loading, task envelope signing, public-key allowlist support, and signature verification. |
| `__main__.py` | `meshweaver dashboard --port ... [--bootstrap host:port]` and version handling. |
| `run_tests.py`, `test_kademlia.py` | Integration/unit verification and standalone Kademlia data-structure tests. |

## Message Types

### UDP control messages

| Type | Key fields | Purpose |
|---|---|---|
| `PING` | `id`, `node_id`, `ts` | Probe peer liveness. |
| `PONG` | matching `id`, `node_id`, `ts` | Complete a ping future. |
| `FIND_PEERS` | `node_id`, `target`, `request_id` | Request peers ranked near a target ID. |
| `PEERS_FOUND` | `node_id`, `request_id`, `peers` | Return peer IDs and host/port entries. |
| `GOSSIP_RESOURCE` | `node_id`, `cpu_percent`, `ram_percent`, `timestamp`, `sequence`, `message_id` | Propagate resource and membership telemetry. |

Datagrams are JSON and are capped at 64 KiB. When UDP HMAC is enabled, `_send` adds an HMAC-SHA256 field calculated over the canonical JSON body; receivers with the same key drop unsigned or invalid packets.

### TCP task frames

The TaskNode sends a frame containing:

1. A four-byte big-endian header length.
2. A JSON header.
3. Payload bytes.

| Frame type | Header fields | Payload |
|---|---|---|
| `TASK` | `type`, `task_id`, `size`, `sha256`; optional Ed25519 fields | cloudpickle tuple `(func, args, kwargs)` |
| `RESULT` | `type`, `task_id`, `size`, `sha256` | cloudpickle result |
| `ERROR` | `type`, `task_id`, `size`, `sha256` | JSON error kind, message, and traceback |

The implementation limits frame headers to 64 KiB and task payloads to 10 MiB.

## Discovery and Gossip Flow

1. A MeshNode generates a 256-bit hexadecimal ID from 32 cryptographically random bytes hashed with SHA-256.
2. `PeerTable` stores at most 256 peers, with a maximum bucket size of 20, and ranks peers by XOR distance.
3. On startup, a node pings each configured bootstrap peer, then sends `FIND_PEERS`.
4. `PEERS_FOUND` inserts returned addresses into the peer table and shares known resource records.
5. `PING` and `PONG` update peer knowledge and mark refresh probes successful.
6. `GossipEngine` samples CPU and RAM with psutil every five seconds by default. It adds an increasing per-node sequence and a unique message ID.
7. Gossip messages are accepted only if the payload is valid, the message ID is new, and the sequence is newer than the existing record. Accepted records are forwarded to known peers.
8. The normal refresh loop runs every 30 seconds by default, probes up to 20 ranked peers, and removes a peer after three consecutive failed probes.
9. Gossip records expire after 30 seconds by default and are deleted when accessors remove stale resources.

The standalone `kademlia.py` module provides equivalent 160-bit ID and k-bucket concepts for in-memory use, but the live UDP protocol is implemented by `dht.py` and `PeerTable`.

## Load-Aware Routing

`select_best_node`:

- Excludes the local node and any peer ID in the retry exclusion set.
- Considers records whose age is no more than three gossip intervals.
- Sorts candidates by CPU percentage, then RAM percentage, then node ID.
- Returns no candidate if all relevant records are stale or absent.

For `submit_task`, no eligible peer before a remote attempt triggers local execution. Remote attempts stop and raise `TaskRetryError` if the node's attempted peers become unavailable and no other live peer remains. This differs from the direct `submit(host, port, ...)` API, which targets one address explicitly.

## Task Execution Flow

1. `submit_task` creates a UUID task ID and stores it in `task_states` as `pending`.
2. The callable and arguments are serialized with cloudpickle, and a SHA-256 digest is produced.
3. The router chooses the best eligible peer; no peer triggers the local executor.
4. A remote task becomes `running` and is recorded in `_assigned_tasks`.
5. The task and optional security metadata are sent in a TCP frame.
6. The receiver verifies task authentication before deserialization, verifies the payload SHA-256 value, and runs coroutine functions directly or blocking functions in an asyncio executor.
7. The receiver returns a cloudpickle-encoded `RESULT`, or a JSON `ERROR` frame for callable exceptions and verification failures.
8. The submitter verifies the response digest before deserialization.
9. The task state changes to `done` on success or `failed` on failure; awaiting the returned task yields the result or exception.

Task event listeners receive task ID, assigned node, state, and retry count. The dashboard consumes these callbacks.

## Heartbeat and Re-Routing

The TaskNode heartbeat monitor runs every second by default. It checks peers that currently hold assigned tasks:

- A successful ping resets the peer's consecutive failure count.
- A missed heartbeat increments the count.
- After three missed heartbeats by default, the peer is marked dead.
- The peer is removed from `PeerTable`, `peers`, and gossip records.
- Active task assignments are marked `failed` and their waiting re-route event is set.

The submit/re-route loop increments a retry count, excludes the failed peer, and chooses another eligible peer. The default maximum is three retries. If no live peer remains, `TaskRetryError` is raised. Heartbeat monitoring is separate from the regular peer refresh: regular refresh removes a peer after three failed probes, while task heartbeat removal is tied to assigned-task failures.

Connection failures also initiate heartbeat-based detection. The submitter waits for a dead-peer event or the bounded detection window before recording `_PeerUnavailable`.

## Security Layers

### Mutual TLS

`tls_certfile`, `tls_keyfile`, and `tls_ca_file` must be supplied together. The security package creates a local self-signed CA and RSA node certificates. The server requires a client certificate and both endpoints validate certificates against the shared CA with TLS 1.2 or newer. Certificate subject alternative names must match the host used for the connection.

### UDP HMAC-SHA256

Each participating MeshNode or TaskNode can receive the same non-empty `udp_hmac_key` string or bytes. HMAC-SHA256 protects ping, discovery, and gossip JSON datagrams. A configured receiver strips and verifies the HMAC and drops unsigned or altered packets. Security is opt-in and an unauthenticated UDP warning is emitted when it is not configured.

### Ed25519 task signing

Outbound task signing uses Ed25519. `signing_key` and `trusted_peers_file` must be configured together. An outbound envelope contains:

- Submitter public key.
- Timestamp.
- UUID nonce.
- Ed25519 signature.

The receiver must find the public key in its trusted-peer JSON list. It rejects stale timestamps outside the configurable replay window, invalid signatures, and reused `(public_key, nonce)` pairs. Verification is completed before `cloudpickle.loads`. Used nonce entries are cleaned within the replay window.

### Integrity and compatibility

Every TCP payload and response also carries a SHA-256 digest. The receiving code verifies the digest with a constant-time HMAC comparison before deserialization. This detects corruption but is not peer authentication. Task signing and mTLS are optional; without them the code preserves backward-compatible unauthenticated behavior with warning logs.
