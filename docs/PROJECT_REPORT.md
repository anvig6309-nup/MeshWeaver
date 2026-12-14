# MeshWeaver Project Report

## Introduction

MeshWeaver is a broker-free, peer-to-peer Python task framework. Nodes discover one another over UDP, exchange CPU and RAM telemetry, rank available peers using gossip freshness and resource load, and execute serialized Python callables over TCP. The project uses Python's asyncio model and includes explicit task states, heartbeat monitoring, optional mutual TLS, authenticated UDP control packets, signed task requests, and a Rich terminal dashboard.

The repository is packaged as version 0.1.0 and requires Python 3.10 or newer.

## Objectives

- Implement asynchronous peer-to-peer UDP communication.
- Discover nodes through bootstrap addresses and lightweight XOR-ranked peer tables.
- Exchange CPU and RAM telemetry asynchronously between nodes.
- Route tasks to peers with fresh, low-load resource records.
- Serialize closures and callables and execute them on remote nodes.
- Track task state and recover assigned work when peers stop responding.
- Provide optional mutual-TLS transport security and UDP/task authentication.
- Add replay and integrity protections before deserializing task payloads.
- Provide a live terminal dashboard and command-line entry point.
- Validate discovery, gossip, routing, execution, security, and failover behavior with automated tests.

## Week-by-Week Work

### Week 1 - Foundations and Async Transport

**Contributors:** Team foundation work, credited to the project team, including Anvi Gupta (@anvig6309-nup) for the documented Week 1 foundation.

- Defined the peer-to-peer MeshWeaver architecture and broker-free execution model.
- Added asyncio-based UDP ping and response communication.
- Studied cloudpickle serialization for functions, closures, arguments, and keyword arguments.
- Implemented the initial function-shipping and remote-execution model.
- Added payload serialization, transport integrity checking, and a baseline node lifecycle.
- Established the TCP-versus-UDP separation for task payloads and control messaging.

### Week 2 - Discovery and Gossip Mesh

**Contributor:** Hemanth Kumar Kunchapu (@hemanthkumarkunchapu-pixel)

- Added 256-bit SHA-256-based hexadecimal node IDs.
- Implemented the live XOR-distance `PeerTable`, bounded peer storage, and peer buckets.
- Added bootstrap joining and `PING`, `PONG`, `FIND_PEERS`, and `PEERS_FOUND` handling.
- Added periodic peer refresh and removal after three consecutive failed probes.
- Implemented psutil-based CPU and RAM collection.
- Added versioned and de-duplicated `GOSSIP_RESOURCE` messages.
- Added gossip forwarding, peer-specific resource sharing, stale-record expiry, and three-node convergence demonstrations.
- Added the standalone 160-bit Kademlia-style Contact, KBucket, and RoutingTable data structures.

### Week 3 - Routing, Tasks, Heartbeats, and Failover

**Contributor:** Hemanth Kumar Kunchapu (@hemanthkumarkunchapu-pixel)

- Implemented load-aware `select_best_node` ranking by CPU, RAM, and node ID.
- Added stale-record filtering and attempted-peer exclusion.
- Added UUID task IDs and explicit `pending`, `running`, `done`, and `failed` states.
- Implemented awaitable `submit_task` calls with local fallback when no live remote candidate exists.
- Added direct `submit(host, port, ...)` task execution.
- Added TCP frame framing, 10 MiB payload and 64 KiB header limits, SHA-256 response integrity, and remote exception propagation.
- Added task listeners and state-change events for dashboard observability.
- Implemented heartbeat monitoring for peers with active assigned tasks.
- Added missed-heartbeat counting, dead-peer removal, task re-routing, retry limits, and task failure events.

### Week 4 - Security, Dashboard, and Packaging

**Contributor:** Hemanth Kumar Kunchapu (@hemanthkumarkunchapu-pixel)

- Added a local Certificate Authority and CA-signed node certificates.
- Added mutual TLS for task TCP connections with certificate-required server verification.
- Added HMAC-SHA256 authentication for UDP ping, discovery, and gossip messages.
- Added Ed25519 task signing with submitter public keys, timestamps, nonces, and signatures.
- Added trusted-peer allowlists and replay-nonce protection before task deserialization.
- Added a Rich terminal dashboard for peer topology, resource values, liveness, security status, and recent tasks.
- Added the `meshweaver` console entry point and dashboard/port/bootstrap CLI arguments.
- Completed setuptools packaging and dependency declarations.
- Expanded the automated verification suite and added Windows ephemeral-port retry handling.

## Testing Results

### Automated Suite

Validation was run through the repository's `.venv` using:

- `python -m meshweaver.run_tests`
- `python -m meshweaver.test_kademlia`

Actual recorded results:

| Suite | Tests | Result |
|---|---:|---|
| `meshweaver.run_tests` integration and unit suite | 55 | Passed in 5.045 seconds |
| `meshweaver.test_kademlia` standalone data-structure suite | 18 | Passed in 0.006 seconds |

### Coverage Areas

The integration/unit suite covers command-line parsing, UDP ping and garbage/HMAC packet handling, shutdown, TCP task serialization and tamper detection, certificates and mutual TLS, Ed25519 signed and replayed requests, DHT ID and peer-table behavior, gossip convergence and expiry, refresh removal, load-aware routing, dashboard tables, local execution fallback, remote execution, exceptions, state transitions, and peer failover.

The standalone suite covers 160-bit ID generation, XOR distance properties, bucket placement, bucket replacement behavior, contact refresh/removal, routing-table close-peer selection, exclusions, full buckets, and self-ID handling.

## Implemented Examples and Demos

- `demo_node.py` starts a TaskNode on a selected port and keeps it running.
- `demo_client.py` pings a peer and executes a Fibonacci function remotely.
- `demo_week2.py` starts three nodes through bootstrap addresses and waits for gossip convergence.
- `demo_dashboard.py` creates a local three-node topology and submits successful and intentionally failing tasks to demonstrate live task events.
- `meshweaver dashboard --port 9301` starts a standalone dashboard node.

## Limitations

- MeshWeaver is an educational prototype, not a production durable task queue.
- Peer, task, nonce, and gossip state remain in memory. It has no durable queue or restart recovery.
- The live discovery implementation is a lightweight 256-bit peer table rather than a complete Kademlia network protocol.
- Security is optional. Nodes without UDP HMAC, TLS, or signing emit warnings and preserve unauthenticated compatibility.
- cloudpickle deserialization can execute code. Signed and trusted task peers are therefore required for defense against malicious callable payloads.
- SHA-256 integrity checking detects corruption but does not authenticate the peer.
- Retries provide peer-failure recovery, not exactly-once execution. A connection failure after remote code begins cannot prove whether side effects occurred.
- Task execution is in-memory and does not provide durable work persistence or distributed result storage.
- Gossip routing quality depends on gossip and peer-record freshness.
- The standalone 160-bit Kademlia module provides data structures only; it does not implement live RPC discovery.

## Future Work

The following items are proposals for future development and are not currently implemented:

- Add durable task/state storage and restart recovery.
- Add distributed or persistent result storage.
- Expand protocol interoperability and formal message-version negotiation.
- Add broader multi-host and WAN failure-injection testing.
- Explore a fuller network implementation for the Kademlia-style structures.
- Add stronger operational controls for certificate, secret, and trusted-peer lifecycle management.
- Extend observability with structured logs or metrics in addition to the terminal dashboard.
- Consider exactly-once or at-least-once semantics with explicit side-effect safeguards.
