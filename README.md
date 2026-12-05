# MeshWeaver

**A decentralized, broker-free async task queue for Python.**

[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-blue)](https://www.python.org/)
[![Version 0.1.0](https://img.shields.io/badge/version-0.1.0-informational)](pyproject.toml)
[![asyncio](https://img.shields.io/badge/asyncio-native-blueviolet)](https://docs.python.org/3/library/asyncio.html)

## 30-second pitch

Central brokers can become a single point of failure for edge devices.
MeshWeaver explores a different shape: a decentralized, broker-free task queue
where Python nodes discover peers, share lightweight CPU/RAM reports, and
submit work directly to one another. It is an educational, working prototype
built with Python's `asyncio`.

### Why it's interesting

- No Redis, RabbitMQ, or central broker is required.
- Nodes can bootstrap through a peer and exchange peer addresses.
- Fresh gossip reports help choose a peer for task execution.
- Tasks run locally when no eligible remote peer is found before a remote attempt.
- An unavailable assigned peer can trigger retries on another eligible peer.
- Optional transport and task-request security mechanisms are included.
- A live terminal dashboard shows peer health, resource reports, and task state.

### A real Week 2 demo run

Captured from `python demo_week2.py` in a three-node local run. Node IDs,
ports, and resource readings naturally vary between runs.

```text
A c9439184569f listening on port 52611
B a78120c13d5a bootstrapped through A on port 52612
C b2bb2c83cfe8 bootstrapped through B on port 52613
Resource gossip converged across all 3 demo nodes.
A peers: a78120c13d5a, b2bb2c83cfe8
B peers: c9439184569f, b2bb2c83cfe8
C peers: c9439184569f, a78120c13d5a
Resource table:
A [('c9439184569f', 47.5, 77.7), ('a78120c13d5a', 56.2, 77.7), ('b2bb2c83cfe8', 0.0, 77.7)]
B [('c9439184569f', 47.5, 77.7), ('a78120c13d5a', 56.2, 77.7), ('b2bb2c83cfe8', 0.0, 77.7)]
C [('c9439184569f', 47.5, 77.7), ('a78120c13d5a', 56.2, 77.7), ('b2bb2c83cfe8', 0.0, 77.7)]
```

### Contents

- [Features](#features)
- [How it works](#how-it-works)
- [Quick start](#quick-start)
- [Python usage](#python-usage)
- [Security configuration](#security-configuration)
- [Technical documentation](#technical-documentation)
- [Dashboard](#dashboard)
- [Project layout](#project-layout)
- [Testing](#testing)
- [Limitations and roadmap](#limitations-and-roadmap)
- [Contributors and credits](#contributors-and-credits)

## Features

| Capability | What it does | Implementation |
|---|---|---|
| UDP mesh and peer discovery | `PING`/`PONG`, bootstrap, peer exchange, and periodic peer refresh | [`meshweaver/mesh_node.py`](meshweaver/mesh_node.py), [`meshweaver/dht.py`](meshweaver/dht.py) |
| Resource gossip | Samples CPU/RAM and forwards deduplicated, expiring resource records | [`meshweaver/gossip.py`](meshweaver/gossip.py), [`meshweaver/mesh_node.py`](meshweaver/mesh_node.py) |
| Peer selection | Selects among fresh gossip records using CPU, RAM, then node ID | [`meshweaver/router.py`](meshweaver/router.py), [`meshweaver/task_node.py`](meshweaver/task_node.py) |
| Task execution | Sends serialized Python callables and arguments over framed TCP; returns results or remote errors | [`meshweaver/task_node.py`](meshweaver/task_node.py) |
| Task tracking and recovery | Assigns task IDs, reports state changes, monitors assigned peers, and retries on another peer when possible | [`meshweaver/task_node.py`](meshweaver/task_node.py) |
| Optional mutual TLS | Creates certificates and TLS contexts for task connections | [`meshweaver/security/certs.py`](meshweaver/security/certs.py), [`meshweaver/task_node.py`](meshweaver/task_node.py) |
| Optional UDP authentication | HMAC-SHA256 authentication for mesh and gossip datagrams | [`meshweaver/mesh_node.py`](meshweaver/mesh_node.py) |
| Optional signed requests | Ed25519 signatures, trusted-public-key allowlist, timestamp window, and nonce replay checks | [`meshweaver/security/signing.py`](meshweaver/security/signing.py), [`meshweaver/task_node.py`](meshweaver/task_node.py) |
| Live dashboard and CLI | Displays peers and recent task states; provides `meshweaver dashboard` | [`meshweaver/dashboard.py`](meshweaver/dashboard.py), [`meshweaver/__main__.py`](meshweaver/__main__.py), [`pyproject.toml`](pyproject.toml) |
| Standalone Kademlia data structures | 160-bit IDs, contacts, k-buckets, and an in-memory routing table; not the live `MeshNode` discovery protocol | [`meshweaver/kademlia.py`](meshweaver/kademlia.py) |

## How it works

```text
                         bootstrap / peer exchange (UDP)
                 ┌──────────────────────────────────────────┐
                 │                                          │
        ┌────────▼────────┐      UDP PING/PONG,       ┌─────▼──────────┐
        │   TaskNode A    │<──── discovery, gossip ──>│   TaskNode B   │
        │                 │                            │                │
        │ PeerTable       │                            │ PeerTable      │
        │ GossipEngine    │                            │ GossipEngine   │
        └────────┬────────┘                            └───────┬────────┘
                 │                                             │
                 │ submit_task: TCP TASK frame                 │ run callable
                 └────────────────────────────────────────────>│
                   TCP RESULT or ERROR frame                   │
                 <─────────────────────────────────────────────┘

              No broker or central coordinator sits in the path.
```

Each `TaskNode` combines the UDP-based `MeshNode` with a TCP task server on
the same numeric port. The default host is `127.0.0.1`; port `0` asks the
operating system to choose an available port.

### Discovery

1. A joining node pings each configured bootstrap address and requests peers.
2. `FIND_PEERS` and `PEERS_FOUND` datagrams exchange node IDs and addresses.
3. Newly heard peers can be announced to known peers. A periodic refresh pings
   a bounded set of known peers and drops peers after repeated failures.

### Gossip

`GossipEngine` samples local CPU and RAM using `psutil` outside the asyncio
event loop. It publishes a record immediately and then at its configured
interval. Nodes forward new records to known peers; message IDs suppress
duplicates and per-node sequence numbers prevent older updates replacing
newer ones. Records expire based on their timestamp.

### Routing and task execution

`submit_task(func, *args, **kwargs)` creates an awaitable task with a unique
task ID. The router considers non-local gossip records no older than three
gossip intervals and selects the smallest `(CPU, RAM, node ID)` tuple. If no
eligible peer is available before any remote attempt, the task runs locally.

For remote execution, `cloudpickle` serializes the function, positional
arguments, and keyword arguments. A framed TCP request carries the payload
and its SHA-256 digest. The receiver verifies the request, unpickles and runs
the callable, then returns a result or remote error in a TCP frame. Coroutine
functions are awaited; synchronous callables run in an executor.

### Heartbeat and re-routing

While tasks are assigned to remote peers, the task node periodically pings
those peers. After the configured number of missed heartbeats, the assigned
peer is marked unavailable and the task can be retried on another eligible
peer, subject to the retry limit. If no other peer remains after an attempted
remote assignment, the task fails with `TaskRetryError`; it does not silently
fall back to local execution in that case.

### Security flow

Task TLS, UDP HMAC authentication, and signed task requests are optional and
independently configured. TLS protects the TCP task connection; HMAC
authenticates UDP control and gossip messages; signed requests authenticate
allowed task submitters and reject expired or replayed requests. SHA-256
detects payload changes but is not authentication by itself. See
[Security configuration](#security-configuration).

## Quick start

### Windows PowerShell

Clone the default branch (`main`), create a virtual environment, install the
editable package, and start the dashboard:

```powershell
git clone --branch main https://github.com/anvig6309-nup/MeshWeaver.git
Set-Location MeshWeaver
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e .
meshweaver --version
meshweaver dashboard --port 9301
```

The dashboard command runs until you press `Ctrl+C`. To join through an
already-running peer, pass its address:

```powershell
meshweaver dashboard --port 9301 --bootstrap 127.0.0.1:9001
```

The command-line dashboard defaults to port `9301`. The bootstrap address is
written as `host:port`; IPv6 addresses can be bracketed, for example
`[::1]:9001`.

### Linux/macOS (not tested on Linux or macOS)

These are standard shell equivalents; they have not been run as part of this
verification:

```sh
git clone --branch main https://github.com/anvig6309-nup/MeshWeaver.git
cd MeshWeaver
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e .
meshweaver --version
meshweaver dashboard --port 9301
```

## Python usage

`TaskNode.submit_task` returns an awaitable task. Its `task_id` attribute
identifies that task, and `node.task_states` maps task IDs to their latest
state. This small example has no remote peer, so it demonstrates the documented
local fallback:

```python
import asyncio

from meshweaver import TaskNode


async def main():
    async with TaskNode() as node:
        task = node.submit_task(pow, 2, 8)
        task_id = task.task_id
        print("task id:", task_id)
        print("state:", node.task_states[task_id])  # pending

        result = await task
        print("result:", result)
        print("state:", node.task_states[task_id])  # done


asyncio.run(main())
```

The states used by `TaskNode` are `pending`, `running`, `done`, and `failed`.
When a remote peer becomes unavailable, a retry may add a `failed` event for
that assignment before the task is assigned again. A task's result or exception
is obtained by awaiting the returned task.

For a live three-node discovery and gossip demonstration, run:

```powershell
python demo_week2.py
```

For direct remote `submit` (the lower-level host/port API), open two terminals:

```powershell
# Terminal 1
python demo_node.py 9001
```

```powershell
# Terminal 2
python demo_client.py 9001
```

`demo_client.py` pings the peer and submits a Fibonacci function with
`TaskNode.submit`. It reports when the peer is unreachable instead of trying
the task submission.

## Security configuration

Security is opt-in. If the options below are omitted, task TLS, UDP HMAC, and
task signing are disabled, and the node logs a warning for each disabled
channel. Use these controls with peers you trust; they do not make
untrusted pickle payloads safe.

### Mutual TLS for task TCP

Pass all three TLS parameters to a `TaskNode`:

- `tls_certfile`: this node's certificate file.
- `tls_keyfile`: this node's private key file.
- `tls_ca_file`: CA certificate used to verify peer certificates.

All three must be supplied together. The server requires client certificates,
and clients verify the server against the configured CA. Both peers need
certificates signed by the expected CA, and the certificate subject
alternative name must match the host used for the connection.

`meshweaver.security.generate_ca()` creates a local CA;
`generate_node_certificate()` issues a node certificate and key. Keep private
keys private. For example, certificate paths can be supplied as:

```python
import asyncio

from meshweaver import TaskNode


async def main():
    async with TaskNode(
        tls_certfile="certs/node-cert.pem",
        tls_keyfile="certs/node-key.pem",
        tls_ca_file="certs/ca-cert.pem",
    ) as node:
        print("TLS configured for node on port", node.port)


asyncio.run(main())
```

### HMAC authentication for UDP

Pass a non-empty `udp_hmac_key` (a `str` or `bytes`) to every `MeshNode` or
`TaskNode` that should communicate. All participating nodes must use the same
key. MeshWeaver authenticates `PING`/`PONG`, discovery, and gossip datagrams
with HMAC-SHA256; a node configured with a key drops unsigned or invalidly
signed packets.

```python
import asyncio

from meshweaver import TaskNode


async def main():
    async with TaskNode(
        udp_hmac_key="shared-secret-from-your-secret-store"
    ) as node:
        print("UDP HMAC enabled for node on port", node.port)


asyncio.run(main())
```

Do not use a literal example key for a real deployment; distribute secrets
through an appropriate secret-management mechanism.

### Signed task requests

Task signing uses Ed25519. Configure both `signing_key` and
`trusted_peers_file` on a node, or omit both. `signing_key` accepts an
Ed25519 private-key object or a PEM file path. The trusted-peers file is a
JSON list of base64-encoded public keys. A receiving node's list must include
the public key of each submitter it should accept.

The `meshweaver.security` helpers include `generate_signing_key()`,
`serialize_private_key()`, and `public_key_to_text()`. For example, create a
trust-list file containing the public key for an allowed submitter:

```python
import json
from pathlib import Path

from meshweaver.security import generate_signing_key, public_key_to_text

submitter_key = generate_signing_key()
Path("trusted-peers.json").write_text(
    json.dumps([public_key_to_text(submitter_key)]),
    encoding="utf-8",
)
```

Use the corresponding private key as the submitter's `signing_key` and the
receiver's trust-list path as its `trusted_peers_file`. Nodes that sign
outbound requests also need both options set locally; their own trust file
controls which inbound submitters they accept. The default `replay_window` is
60 seconds. Receivers verify the allowlist, timestamp, nonce, and signature
before deserializing a signed task.

## Technical documentation

### Message types and transports

Mesh control and discovery messages are JSON datagrams over UDP:

| Type | Purpose and main fields |
|---|---|
| `PING` | Liveness probe with message `id`, `node_id`, and timestamp. |
| `PONG` | Response with the matching `id` and responder `node_id`. |
| `FIND_PEERS` | Requests peers near a `target`, identified by `request_id`. |
| `PEERS_FOUND` | Returns a list of peer `node_id`, `host`, and `port` entries. |
| `GOSSIP_RESOURCE` | Carries `node_id`, CPU/RAM percentages, timestamp, sequence, and `message_id`. |

When UDP HMAC is enabled, outgoing datagrams include an HMAC field. Task
requests and responses use TCP on the node's TCP listener, which shares the
UDP node's port number. TCP frames contain a four-byte big-endian header
length, a JSON header, and payload bytes. Task payloads are not JSON. The
implementation caps a task payload at 10 MiB and a frame header at 64 KiB.

### Peer table and identifiers

The live `MeshNode` uses a 256-bit hexadecimal node ID generated from random
bytes with SHA-256. `PeerTable` is bounded to 256 peers by default, with at
most 20 entries per XOR-distance bucket. Peer lookup responses rank known
peers by XOR distance to the requested target. The periodic refresh defaults
to every 30 seconds; each pass probes up to 20 ranked peers, using a default
one-second `peer_timeout`. A peer is removed after three consecutive failed
probes.

`meshweaver.kademlia` is a separate, standalone set of data structures: it
uses 160-bit integer IDs and k-buckets, and its module documentation notes that
it does not implement network RPCs. The live discovery protocol is the
256-bit-ID `PeerTable` in `meshweaver.dht`.

### Gossip format and expiry

The default gossip interval is 5 seconds and `stale_after` is 30 seconds.
Each record contains:

```text
node_id, cpu_percent, ram_percent, timestamp, sequence, message_id
```

CPU and RAM are percentages. Newer per-node sequence values replace older
ones; previously seen message IDs are ignored. Records older than
`stale_after` are deleted when resource accessors clean up expired data.

### Routing, task states, and retry defaults

The router excludes the local node and already-attempted peers. A record is
eligible if its age is at most three times the gossip interval. It selects by
ascending CPU percentage, then RAM percentage, then node ID (the deterministic
tie-break). If there is no eligible peer before a remote attempt, execution
falls back to the local node.

`submit_task` creates a UUID-based task ID and records state transitions in
`task_states`. The default `max_task_retries` is 3. If all attempted remote
peers become unavailable and no eligible peer remains, the task raises
`TaskRetryError`; it is not then run locally. A task callable raising an
exception is recorded as `failed` and its exception is raised to the awaiter.

### Heartbeat defaults

The task heartbeat monitor defaults to a one-second interval and three missed
heartbeats (`max_missed_heartbeats=3`). It monitors peers with active assigned
tasks. A peer marked dead is removed from peer and gossip state, and waiting
tasks may be rerouted subject to their retry limits. Separately, the regular
peer refresh uses `refresh_interval=30.0` and `peer_timeout=1.0` by default.

### Signed request defaults

`replay_window` defaults to 60 seconds. Signed requests carry the submitter's
public key, timestamp, nonce, and signature. The receiver checks the key
allowlist, time window, signature, and nonce reuse before task deserialization.

## Dashboard

Run a standalone dashboard on the default port:

```powershell
meshweaver dashboard --port 9301
```

The dashboard refreshes once per second. Its peer table shows the node ID
prefix, address, CPU/RAM readings, gossip age, and local/alive/stale/dead
status. Its task table shows the latest ten tracked tasks, including task ID
prefix, assigned node, current state, retry count, and elapsed time. The header reports
peer count and whether TLS, UDP HMAC, and task signing are enabled.

To see a local three-node mesh alongside the dashboard, run
`python demo_dashboard.py`. Press `Ctrl+C` to stop it.

## Project layout

```text
MeshWeaver/
  meshweaver/
    __init__.py
    __main__.py
    mesh_node.py
    dht.py
    kademlia.py
    gossip.py
    router.py
    task_node.py
    dashboard.py
    security/
      __init__.py
      certs.py
      signing.py
    run_tests.py
    test_kademlia.py
  demo_node.py
  demo_client.py
  demo_week2.py
  demo_dashboard.py
  pyproject.toml
  requirements.txt
```

`pyproject.toml` defines the setuptools package, its dependencies, and the
`meshweaver` console entry point. The package requires Python 3.10 or newer.

## Testing

Run the integration/unit suite and the standalone Kademlia data-structure
tests from the repository root, using the project's virtual environment:

```powershell
python -m meshweaver.run_tests
python -m meshweaver.test_kademlia
```

Both commands completed successfully in the Windows `.venv` during this
README update.

## Limitations and roadmap

### Current limitations

- This is an educational prototype, not a production queue or a complete
  Kademlia-compatible implementation. The live peer table and discovery
  protocol are lightweight and in-memory.
- Task state, peer state, and gossip records are held in memory; there is no
  durable queue or restart recovery.
- Security is opt-in. Without configuration, UDP messages and task
  connections do not get the optional authentication or TLS described above.
- `cloudpickle` deserialization can execute code. Do not accept task payloads
  from peers you do not trust; a digest alone does not make a payload safe.
- Retries address detected peer unavailability, not exactly-once execution.
  If a connection fails after a remote callable has started, the caller cannot
  infer from that failure alone whether the callable's side effects occurred.

### Possible next steps

These are roadmap ideas, not implemented features:

- Explore durable task/state storage and recovery.
- Expand protocol interoperability, failure-injection, and multi-host testing.
- Evaluate a fuller Kademlia lookup protocol if broader network discovery is a
  project goal.

## Contributors and credits

The Week 1 foundation is credited to the team. `git shortlog -sn HEAD` lists
these contributors (names exactly as recorded in Git):

- Hemanth Kumar Kunchapu
- anvig6309-nup
- anvi gupta
- Prudhvi Chalapareddy

### Hemanth Kumar Kunchapu (@hemanthkumarkunchapu-pixel): Week 2 to Week 4

- Peer discovery and gossip
- Load-aware routing
- `submit_task` and task states
- Heartbeat monitor and re-routing
- Mutual TLS and certificates
- HMAC-authenticated UDP
- Signed task requests with allowlist and replay protection
- Live dashboard with task panel
- Pip packaging and CLI
- Test suite growth

## Credits and safety note

MeshWeaver uses `asyncio` for networking and task coordination, `cloudpickle`
for callable serialization, `psutil` for resource sampling, `cryptography`
for TLS and Ed25519 primitives, and `rich` for the terminal dashboard.

Only run nodes with peers you trust. Unpickling task payloads executes code.
SHA-256 detects payload corruption; it does not authenticate a peer.
