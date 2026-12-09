# MeshWeaver

**A decentralized, broker-free async task queue for Python.**

[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-blue)](https://www.python.org/)
[![Version 0.1.0](https://img.shields.io/badge/version-0.1.0-informational)](pyproject.toml)
[![asyncio](https://img.shields.io/badge/asyncio-native-blueviolet)](https://docs.python.org/3/library/asyncio.html)

MeshWeaver is a Python-based peer-to-peer distributed compute framework that enables nodes to self-organize, exchange real-time resource telemetry, route serialized workloads to optimal peers, recover automatically from node failures, and enforce end-to-end cryptographic security before task deserialization.
---
## Key Capabilities
| Domain | Implementation Highlights |
| :--- | :--- |
| **Peer Discovery & Routing** | DHT-based node discovery with unique node IDs, XOR-distance routing, and bootstrap peer joining |
| **Gossip Telemetry** | Asynchronous UDP gossip propagating peer membership, CPU utilization, and RAM metrics across the mesh |
| **Load-Aware Scheduling** | `router.py` (`select_best_node`) filters stale telemetry (>3 gossip intervals), excludes the local node, ranks by lowest CPU, and breaks ties by RAM |
| **Remote Task Execution** | `submit_task` serializes functions via `cloudpickle`, dispatches asynchronously, returns an awaitable result, and falls back locally when no live peer is available |
| **Fault Tolerance** | Explicit task state machine (`pending`, `running`, `done`, `failed`), active heartbeat monitoring on assigned peers, dead-peer detection, and bounded task re-routing |
| **Zero-Trust Security (Optional)** | CA-issued per-node certificates, mutual TLS (mTLS) for task transfer, HMAC-SHA256 authenticated UDP packets, and Ed25519 signed task requests verified before unpickling |
| **Observability & Packaging** | Real-time `rich` terminal dashboard fed by task state hooks, `pyproject.toml` packaging, CLI entry point, and a **55-test** automated verification suite |
---
## Architecture Overview
MeshWeaver separates lightweight control-plane coordination (UDP) from reliable, authenticated workload transfer (mTLS over TCP), with a modular security envelope that remains backward-compatible with unauthenticated mode.
```text
┌────────────────────────────────────┐      ┌─────────────────────────────────────────┐
│
 
CLI & Rich Terminal Dashboard      │      │ Control Plane (UDP + HMAC-SHA256)│
│ meshweaver dashboard --port 9301 │      │ -DHT Discovery (IDs & XOR Routing)│
└─────────────────┬──────────────────┘    │ -Gossip Engine (CPU, RAM & Peer Table)│
                  │                       │ - Heartbeat Monitor (Dead-Peer Checks)│
                  ▼                       └────────────────────┬────────────────────┘
┌────────────────────────────────────┐                           │
│ MeshWeaver Node                    │◄──────────────────────────┤ Re-routes failed
│ submit_task & State Event Hooks    ├──────────────────────────►│ Peer telemetry
└─────────────────┬──────────────────┘                           │
                  │                                              ▼
                  |                         ┌─────────────────────────────────────────┐
                  |                        │ Scheduling & Execution                  │
                  └────────────────────────►│ - router.py: select_best_node(peers)    │
                                            │ -Local / Remote Executor (cloudpickle)  │
                                            └────────────────────▲────────────────────┘
                                                                 │
                                            ┌────────────────────┴────────────────────┐
                                            │ Security Package (Optional Mode)        │
                                            │ - Local CA & Per-Node mTLS Certificates │
                                            │ - HMAC-SHA256 Authenticated UDP Packets │
                                            │-Ed25519 Verify-Before-Unpickle          │
                                            │   (Allowlist + Timestamp + Nonce)       │
                                            └─────────────────────────────────────────┘
```
---
## Task Lifecycle & Fault Recovery
Every submitted task is assigned a unique identifier and tracked through explicit state transitions, emitting events to the live dashboard and enabling deterministic recovery when a worker node drops mid-execution.
```text
  submit_task       ┌───────────┐    ┌───────────┐    ┌───────────┐
 ──────────────────►│  pending  ├───►│  running  ├───►│   done    │
                    └─────▲─────┘    └─────┬─────┘    └───────────┘
                          │                │
                          │                │error or missed heartbeats
                          │                ▼
                          │          ┌───────────┐retry limit exhausted
                          └──────────┤  failed   ├──────────────────────────► [terminal]
                    re-route         └───────────┘
               (within retry limit)

```
### Routing & Fallback Rules
1. **Staleness Filtering:** Records older than **3 gossip intervals** are ignored by `select_best_node(peers)`.
2. **Self-Exclusion:** The router explicitly excludes the local node when selecting remote peers.
3. **Resource Ranking:** Eligible peers are ordered by **lowest CPU load**, using **RAM utilization** as a tie-breaker.
4. **Graceful Local Fallback:** If all peer records are stale or no live peer is available, `submit_task` executes the workload locally.
5. **Mid-Task Failover:** If an assigned peer misses consecutive heartbeats, it is marked dead and its active tasks are automatically re-queued to another healthy peer up to the configured retry limit.
---
## Security Architecture
MeshWeaver enforces defense-in-depth across network transport, control messages, and payload execution—designed around the principle that **all cryptographic verification must complete before `cloudpickle` deserialization**, since unpickling executes arbitrary code.
| Layer | Mechanism | Protection Provided |
| :--- | :--- | :--- |
| **Control Plane (UDP)** | HMAC-SHA256 signatures on ping, discovery, and gossip packets | Drops unsigned or tampered packets in the absence of Python stdlib DTLS |
| **Task Transfer Channel** | Mutual TLS (mTLS) with CA-signed per-node certificates | Authenticates both sender and receiver against a shared Certificate Authority |
| **Task Payload Envelope** | Ed25519 signature + submitter public key + timestamp + random nonce | Verifies sender identity via a trusted-peers allowlist and blocks stale or replayed requests prior to unpickling |
| **Backward Compatibility** | Optional security mode with explicit warning logs | Preserves interoperability with earlier unauthenticated setups and demos |
---
## Installation & Usage
### Prerequisites
- Python 3.x
- `pip`
### Install from Source
MeshWeaver is packaged via `pyproject.toml`:
```bash
pip install .
```
For editable/development installation:
```bash
pip install -e .
```
### Launch the Live Terminal Dashboard
Start the `rich`-powered monitoring interface:
```bash
meshweaver dashboard --port 9301
```
The dashboard displays:
- **Cluster & Node Health:** Local node details alongside every peer's network address, CPU load, RAM usage, gossip age, and liveness status (`alive` or `stale`).
- **Live Task Panel:** Real-time task status updates (`pending`, `running`, `done`, `failed`) triggered directly via state-change event hooks.
> **Windows Networking Note:** Windows environments may occasionally refuse randomly allocated ephemeral ports; MeshWeaver demos and test harnesses automatically retry binding on an alternate port when this occurs.
---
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
---
## Development Roadmap & Work Breakdown
Below is a complete, week-by-week breakdown of the architecture, engineering deliverables, validation scenarios, and design insights across all four development milestones.
### Milestone Summary
| Phase | Focus Area | Core Deliverables | Verification |
| :--- | :--- | :--- | :--- |
| **Week 1** | Foundations & Async Transport | Async Python UDP messaging, `cloudpickle` serialization study, P2P task execution model | Socket communication & remote execution prototypes |
| **Week 2** | Discovery & Gossip Mesh | Unique node IDs, DHT discovery, XOR-distance routing, UDP gossip protocol | 3-node bootstrap cluster propagating CPU & RAM telemetry |
| **Week 3** | Scheduling & Fault Tolerance | `router.py` (`select_best_node`), `submit_task`, task state machine, heartbeat monitor | Stale-table unit tests & live mid-task node termination recovery |
| **Week 4** | Security, Tooling & Packaging | `security` package (CA, mTLS, HMAC-SHA256, Ed25519), `rich` dashboard, `pyproject.toml` | **55 passing tests** across routing, security, replay defense & failover |
---
### Week 1 — Project Architecture & Asynchronous Networking
- **Architectural Foundation:** Studied MeshWeaver's peer-to-peer topology and designed the asynchronous message-passing layer that underpins distributed coordination.
- **Async UDP Communication:** Implemented non-blocking node-to-node communication in Python using `asyncio` and UDP sockets, establishing message exchange primitives between peers.
- **Task Serialization Model:** Investigated function and closure serialization with `cloudpickle` to enable arbitrary Python callables to be dispatched and executed remotely across nodes.
### Week 2 — Peer Discovery & Gossip Resource Sharing
- **DHT & XOR Routing:** Implemented Distributed Hash Table (DHT) node discovery using unique node identifiers and XOR-distance peer routing.
- **Gossip Telemetry Protocol:** Built asynchronous gossip dissemination so peers continuously share membership lists alongside live CPU and memory utilization metrics.
- **Multi-Node Validation:** Verified network convergence in a **three-node test setup** where nodes joined via bootstrap peers and confirmed that CPU and RAM data propagated cleanly across the cluster.
### Week 3 — Load-Aware Routing, Task Submission & Fault Tolerance
- **Load-Aware Router (`router.py`):**
  - Implemented `select_best_node(peers)` reading the gossip engine's CPU and RAM load table.
  - Added stale-entry eviction (ignoring records older than **3 gossip intervals**) and local-node exclusion so a node never routes remote tasks to itself.
  - Implemented lowest-CPU selection with RAM as a tie-breaker, tested against synthetic load tables including all-stale edge cases.
- **Task Submission API (`submit_task`):**
  - Integrated router selection, `cloudpickle` serialization, remote dispatch, and awaitable result resolution.
  - Added unique task IDs and explicit lifecycle states (`pending`, `running`, `done`, `failed`), plus automatic local execution fallback when no peer is available.
- **Heartbeat Monitor & Failover:**
  - Built active heartbeat pinging for peers holding assigned tasks, marking unresponsive nodes dead after consecutive missed heartbeats.
  - Implemented automated task re-routing to healthy peers with a bounded retry limit, verified by killing a worker mid-task and confirming completion elsewhere.
- **Engineering Takeaway:** Router accuracy is bounded by gossip freshness—stale-record filtering is as critical as scoring logic—and explicit task states make failure recovery deterministic and observable.
### Week 4 — Cryptographic Security, Live Dashboard & Packaging
- **Transport & Packet Security (`security` package):**
  - Built Certificate Authority (CA) and per-node certificate generation, migrating task transfers onto **mutual TLS (mTLS)** requiring shared-CA certificates on both endpoints.
  - Added **HMAC-SHA256** authentication to UDP ping, discovery, and gossip packets (compensating for the absence of DTLS in Python's standard library), dropping any unsigned or invalid packet.
- **Verify-Before-Unpickle Task Signing (Ed25519):**
  - Attached the submitter's public key, timestamp, random nonce, and Ed25519 signature to every task request.
  - Enforced trusted-peers allowlist verification, freshness checks, and replay prevention **before** invoking `cloudpickle` deserialization.
  - Kept all security controls optional with clear warning logs in legacy mode to preserve backward compatibility with earlier demos.
- **Live Terminal Dashboard (`rich`):**
  - Created a real-time TUI displaying the local node and all peers (address, CPU, RAM, gossip age, and `alive`/`stale` status) alongside an event-hook-driven task panel.
- **Packaging & Verification:**
  - Configured `pyproject.toml` for `pip` installation and the `meshweaver dashboard --port 9301` CLI command.
  - Expanded and verified the test suite to **55 passing tests**, incorporating port-retry resilience for Windows ephemeral port refusals.
- **Engineering Takeaway:** Security verification must always precede deserialization because unpickling executes code; making new capabilities opt-in preserves stability across prior milestones.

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

- **Week 1 foundation** (UDP mesh node, ping, cloudpickle task execution,
  SHA-256 integrity check): `anvi gupta (@anvig6309-nup)`

### Hemanth Kumar Kunchapu (@hemanthkumarkunchapu-pixel): Week 2 to Week 4

- peer discovery and gossip
- load-aware routing
- `submit_task` and task states
- heartbeat monitor and re-routing
- mutual TLS and certificates
- HMAC-authenticated UDP
- signed task requests with allowlist and replay protection
- live dashboard with task panel
- pip packaging and CLI
- test suite growth
- README and documentation

## Acknowledgements and safety note

MeshWeaver uses `asyncio` for networking and task coordination, `cloudpickle`
for callable serialization, `psutil` for resource sampling, `cryptography`
for TLS and Ed25519 primitives, and `rich` for the terminal dashboard.

Only run nodes with peers you trust. Unpickling task payloads executes code.
SHA-256 detects payload corruption; it does not authenticate a peer.
