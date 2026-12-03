"""Week 1 / Task Serialization: ship a Python function to a peer and run it.

Mesh pings stay on UDP (see mesh_node.py). Task payloads can be large, so they
travel over TCP on the SAME port number as the node's UDP socket.

TCP frame (both directions):
    [4-byte big-endian header length][JSON header][payload bytes]
Header: {"type": "TASK"|"RESULT"|"ERROR", "task_id": ..., "sha256": ..., "size": N}
Signed requests also include public_key, timestamp, nonce, and signature.

SECURITY NOTE: unpickling executes code. Only run nodes on networks/peers you
trust. The SHA-256 digest detects corruption/tampering in transit; it is NOT
authentication.
"""

import asyncio
import hashlib
import hmac
import inspect
import json
import logging
import math
import struct
import time
import traceback
import uuid

import cloudpickle

from .mesh_node import MeshNode
from .router import select_best_node
from .security import (
    create_client_context,
    create_server_context,
    load_signing_key,
    load_trusted_peers,
    sign_task,
    verify_task,
)

MAX_PAYLOAD = 10 * 1024 * 1024  # 10 MB safety cap
MAX_HEADER = 64 * 1024
logger = logging.getLogger(__name__)


def _is_finite_number(value):
    try:
        return math.isfinite(value)
    except (OverflowError, TypeError, ValueError):
        return False


class IntegrityError(Exception):
    """Payload hash did not match."""


class RemoteTaskError(Exception):
    """The task raised an exception on the remote node."""


class TaskRetryError(Exception):
    """A task could not be completed after retrying unavailable peers."""


class _PeerUnavailable(Exception):
    """The peer assigned to a task failed its heartbeat checks."""


class TaskAuthenticationError(Exception):
    """A signed task request failed authentication or replay checks."""


# ---------- serialization helpers ----------
def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def serialize_task(func, *args, **kwargs):
    """Pickle (func, args, kwargs) by value. Returns (payload_bytes, sha256_hex)."""
    payload = cloudpickle.dumps((func, args, kwargs))
    return payload, sha256_hex(payload)


def verify(payload: bytes, expected_hash: str):
    if not hmac.compare_digest(sha256_hex(payload), str(expected_hash)):
        raise IntegrityError("SHA-256 mismatch: payload corrupted or tampered with")


def deserialize_task(payload: bytes, expected_hash: str):
    verify(payload, expected_hash)
    return cloudpickle.loads(payload)  # -> (func, args, kwargs)


# ---------- framing helpers ----------
async def _write_frame(writer, header: dict, payload: bytes = b""):
    header = dict(header, size=len(payload), sha256=sha256_hex(payload))
    raw = json.dumps(header).encode("utf-8")
    writer.write(struct.pack(">I", len(raw)) + raw + payload)
    await writer.drain()


async def _read_frame(reader):
    (hlen,) = struct.unpack(">I", await reader.readexactly(4))
    if hlen > MAX_HEADER:
        raise ValueError("header too large")
    header = json.loads((await reader.readexactly(hlen)).decode("utf-8"))
    size = int(header.get("size", 0))
    if size < 0 or size > MAX_PAYLOAD:
        raise ValueError("payload too large")
    payload = await reader.readexactly(size) if size else b""
    return header, payload


class TaskNode(MeshNode):
    """A MeshNode that can also receive tasks and submit tasks to peers."""

    def __init__(
        self,
        host="127.0.0.1",
        port=0,
        node_id=None,
        heartbeat_interval=1.0,
        max_missed_heartbeats=3,
        max_task_retries=3,
        tls_certfile=None,
        tls_keyfile=None,
        tls_ca_file=None,
        signing_key=None,
        trusted_peers_file=None,
        replay_window=60.0,
        **kwargs,
    ):
        super().__init__(host, port, node_id, **kwargs)
        tls_files = (tls_certfile, tls_keyfile, tls_ca_file)
        if any(path is not None for path in tls_files) and not all(
            path is not None for path in tls_files
        ):
            raise ValueError(
                "tls_certfile, tls_keyfile, and tls_ca_file must be configured together"
            )
        if all(path is not None for path in tls_files):
            self._server_ssl_context = create_server_context(*tls_files)
            self._client_ssl_context = create_client_context(*tls_files)
        else:
            self._server_ssl_context = None
            self._client_ssl_context = None
            logger.warning(
                "Task transfer TLS is disabled; configure tls_certfile, "
                "tls_keyfile, and tls_ca_file for mutual TLS"
            )
        if (
            not isinstance(replay_window, (int, float))
            or isinstance(replay_window, bool)
            or replay_window <= 0
            or not _is_finite_number(replay_window)
        ):
            raise ValueError("replay_window must be a positive finite number")
        if (signing_key is None) != (trusted_peers_file is None):
            raise ValueError(
                "signing_key and trusted_peers_file must be configured together"
            )
        self._signing_key = None
        self._trusted_public_keys = frozenset()
        self._seen_task_nonces = {}
        self._last_nonce_cleanup = 0.0
        self.replay_window = replay_window
        if signing_key is not None:
            self._signing_key = load_signing_key(signing_key)
            self._trusted_public_keys = load_trusted_peers(trusted_peers_file)
        else:
            logger.warning(
                "Task request signing is disabled; configure signing_key and "
                "trusted_peers_file to authenticate task submitters"
            )
        if heartbeat_interval <= 0:
            raise ValueError("heartbeat_interval must be positive")
        if max_missed_heartbeats < 1:
            raise ValueError("max_missed_heartbeats must be at least 1")
        if max_task_retries < 0:
            raise ValueError("max_task_retries cannot be negative")
        self.heartbeat_interval = heartbeat_interval
        self.max_missed_heartbeats = max_missed_heartbeats
        self.max_task_retries = max_task_retries
        self._server = None
        self._writers = set()
        self._handlers = set()
        self.tasks_executed = 0
        self.task_states = {}
        self.tasks = self.task_states
        self._task_specs = {}
        self._assigned_tasks = {}
        self._heartbeat_failures = {}
        self._task_listeners = []
        self._task_assignments = {}
        self._task_retries = {}

    async def start(self):
        if self._server is not None:
            return self
        if self.port != 0:
            await super().start()
            try:
                self._server = await asyncio.start_server(
                    self._handle_client,
                    self.host,
                    self.port,
                    ssl=self._server_ssl_context,
                )
                self._start_heartbeat_monitor()
                return self
            except OSError:
                await super().stop()
                raise
        # port 0: find a port that is free for BOTH UDP and TCP
        last_exc = None
        for _ in range(20):
            await super().start()
            try:
                self._server = await asyncio.start_server(
                    self._handle_client,
                    self.host,
                    self.port,
                    ssl=self._server_ssl_context,
                )
                self._start_heartbeat_monitor()
                return self
            except OSError as exc:
                last_exc = exc
                await super().stop()
                self.port = 0
        raise last_exc

    async def stop(self):
        server = self._server
        if server is not None:
            server.close()
            self._server = None
        handlers = list(self._handlers)
        for handler in handlers:
            handler.cancel()
        if handlers:
            await asyncio.gather(*handlers, return_exceptions=True)
        if server is not None:
            await server.wait_closed()
        writers = list(self._writers)
        for writer in writers:
            if not writer.is_closing():
                writer.close()
        if writers:
            await asyncio.gather(
                *(self._wait_for_writer(writer) for writer in writers),
                return_exceptions=True,
            )
        await super().stop()

    @staticmethod
    async def _wait_for_writer(writer):
        try:
            await writer.wait_closed()
        except (ConnectionError, asyncio.CancelledError):
            pass

    def _start_heartbeat_monitor(self):
        self._background_tasks.add(asyncio.create_task(self._heartbeat_loop()))

    async def _heartbeat_loop(self):
        try:
            while True:
                await asyncio.sleep(self.heartbeat_interval)
                for peer_id in list(self._assigned_tasks):
                    address = self.peer_table.peers.get(peer_id)
                    if address is None:
                        address = self.peers.get(peer_id)
                    response = None
                    if address is not None:
                        try:
                            response = await self.ping(
                                address[0],
                                address[1],
                                timeout=self.peer_timeout,
                            )
                        except (OSError, ValueError):
                            response = None
                    if response is None:
                        failures = self._heartbeat_failures.get(peer_id, 0) + 1
                        self._heartbeat_failures[peer_id] = failures
                        if failures >= self.max_missed_heartbeats:
                            self._mark_peer_dead(peer_id)
                    else:
                        self._heartbeat_failures.pop(peer_id, None)
                        self.peer_table.mark_success(peer_id)
        except asyncio.CancelledError:
            return

    def _mark_peer_dead(self, peer_id):
        self._heartbeat_failures.pop(peer_id, None)
        self.peer_table.remove(peer_id)
        self.peers.pop(peer_id, None)
        self.gossip.records.pop(peer_id, None)
        for task_id in self._assigned_tasks.get(peer_id, ()):
            spec = self._task_specs.get(task_id)
            if spec is not None:
                self._set_task_state(
                    task_id,
                    "failed",
                    peer_id,
                    self._task_retries.get(task_id, 0),
                )
                spec["peer_dead"].set()

    # ---------- receiving side ----------
    async def _handle_client(self, reader, writer):
        handler = asyncio.current_task()
        self._handlers.add(handler)
        self._writers.add(writer)
        try:
            header, payload = await _read_frame(reader)
            if header.get("type") != "TASK":
                raise ValueError("expected TASK frame")
            task_id = header.get("task_id")
            try:
                self._verify_task_request(header, payload)
                func, args, kwargs = deserialize_task(payload, header["sha256"])
                loop = asyncio.get_running_loop()
                if inspect.iscoroutinefunction(func):
                    result = await func(*args, **kwargs)
                else:
                    # run blocking code off the event loop so the node stays responsive
                    result = await loop.run_in_executor(None, lambda: func(*args, **kwargs))
                    if inspect.isawaitable(result):
                        result = await result
                self.tasks_executed += 1
                await _write_frame(
                    writer, {"type": "RESULT", "task_id": task_id},
                    cloudpickle.dumps(result),
                )
            except Exception as exc:  # task failed / integrity failed
                err = {"kind": type(exc).__name__, "message": str(exc),
                       "traceback": traceback.format_exc()}
                await _write_frame(
                    writer, {"type": "ERROR", "task_id": task_id},
                    json.dumps(err).encode("utf-8"),
                )
        except (asyncio.IncompleteReadError, ValueError, ConnectionError):
            pass  # malformed/aborted connection - drop it
        finally:
            if not writer.is_closing():
                writer.close()
            await self._wait_for_writer(writer)
            self._writers.discard(writer)
            self._handlers.discard(handler)

    def _verify_task_request(self, header, payload):
        if self._signing_key is None:
            return

        public_key = header.get("public_key")
        timestamp = header.get("timestamp")
        nonce = header.get("nonce")
        signature = header.get("signature")
        if (
            not isinstance(public_key, str)
            or public_key not in self._trusted_public_keys
        ):
            raise TaskAuthenticationError("task submitter is not trusted")
        if (
            not isinstance(timestamp, (int, float))
            or isinstance(timestamp, bool)
            or not _is_finite_number(timestamp)
            or abs(time.time() - timestamp) > self.replay_window
        ):
            raise TaskAuthenticationError(
                "task request timestamp is outside the allowed window"
            )
        if not isinstance(nonce, str) or not nonce:
            raise TaskAuthenticationError("task request nonce is missing")
        if not verify_task(payload, public_key, timestamp, nonce, signature):
            raise TaskAuthenticationError("task request signature is invalid")

        now = time.time()
        if now - self._last_nonce_cleanup >= min(self.replay_window, 30.0):
            self._seen_task_nonces = {
                key: signed_at
                for key, signed_at in self._seen_task_nonces.items()
                if now - signed_at <= self.replay_window
            }
            self._last_nonce_cleanup = now
        nonce_key = (public_key, nonce)
        if nonce_key in self._seen_task_nonces:
            raise TaskAuthenticationError("task request nonce has already been used")
        self._seen_task_nonces[nonce_key] = timestamp

    # ---------- sending side ----------
    def add_task_listener(self, listener):
        """Register a callback called with task ID, assigned node, state, retries."""
        if not callable(listener):
            raise TypeError("task listener must be callable")
        self._task_listeners.append(listener)
        return listener

    def remove_task_listener(self, listener):
        """Unregister a previously added task listener."""
        self._task_listeners.remove(listener)

    def _set_task_state(self, task_id, state, assigned_node=None, retries=None):
        changed = (
            task_id not in self.task_states
            or self.task_states[task_id] != state
            or (
                assigned_node is not None
                and self._task_assignments.get(task_id) != assigned_node
            )
            or (
                retries is not None
                and self._task_retries.get(task_id) != retries
            )
        )
        if assigned_node is not None:
            self._task_assignments[task_id] = assigned_node
        if retries is not None:
            self._task_retries[task_id] = retries
        self.task_states[task_id] = state
        if not changed:
            return
        assigned_node = self._task_assignments.get(task_id)
        retries = self._task_retries.get(task_id, 0)
        for listener in tuple(self._task_listeners):
            try:
                listener(task_id, assigned_node, state, retries)
            except Exception:
                logger.exception("Task event listener failed for %s", task_id)

    def submit_task(self, func, *args, **kwargs):
        """Submit func(*args, **kwargs) and return an awaitable task result."""
        task_id = uuid.uuid4().hex
        self._task_assignments[task_id] = None
        self._task_retries[task_id] = 0
        self._set_task_state(task_id, "pending")
        self._task_specs[task_id] = {
            "func": func,
            "args": args,
            "kwargs": kwargs,
            "peer_id": None,
            "peer_dead": None,
        }
        task = asyncio.create_task(self._execute_task(task_id, func, args, kwargs))
        task.task_id = task_id
        return task

    async def _execute_task(self, task_id, func, args, kwargs):
        retries = 0
        try:
            payload, digest = serialize_task(func, *args, **kwargs)
            attempted_peers = set()
            while True:
                peer_id = select_best_node(self.gossip, exclude=attempted_peers)
                peer = self.peer_table.peers.get(peer_id) if peer_id is not None else None
                if peer is None and peer_id is not None:
                    peer = self.peers.get(peer_id)

                if peer is None:
                    if not attempted_peers:
                        self._set_task_state(
                            task_id, "running", self.node_id, retries
                        )
                        result = await self._run_local(func, args, kwargs)
                        self._set_task_state(
                            task_id, "done", self.node_id, retries
                        )
                        return result
                    raise TaskRetryError(
                        f"Task {task_id} failed: no other live peer is available "
                        f"after {retries} retries"
                    )

                self._set_task_state(task_id, "running", peer_id, retries)
                dead_event = asyncio.Event()
                spec = self._task_specs[task_id]
                spec["peer_id"] = peer_id
                spec["peer_dead"] = dead_event
                self._assigned_tasks.setdefault(peer_id, set()).add(task_id)
                try:
                    result = await self._submit_assigned(
                        task_id,
                        peer_id,
                        peer,
                        payload,
                        digest,
                        dead_event,
                    )
                    self._set_task_state(task_id, "done", peer_id, retries)
                    return result
                except _PeerUnavailable as exc:
                    attempted_peers.add(peer_id)
                    retries += 1
                    self._set_task_state(task_id, "failed", peer_id, retries)
                    if retries > self.max_task_retries:
                        raise TaskRetryError(
                            f"Task {task_id} failed: peer {peer_id} became "
                            f"unavailable after {self.max_task_retries} retries"
                        ) from exc
                finally:
                    self._unassign_task(task_id, peer_id)
        except asyncio.CancelledError:
            self._set_task_state(
                task_id,
                "failed",
                self._task_assignments.get(task_id),
                retries,
            )
            raise
        except Exception:
            self._set_task_state(
                task_id,
                "failed",
                self._task_assignments.get(task_id),
                retries,
            )
            raise
        finally:
            self._task_specs.pop(task_id, None)

    async def _run_local(self, func, args, kwargs):
        if inspect.iscoroutinefunction(func):
            return await func(*args, **kwargs)
        loop = asyncio.get_running_loop()
        result = await loop.run_in_executor(None, lambda: func(*args, **kwargs))
        if inspect.isawaitable(result):
            return await result
        return result

    async def _submit_assigned(
        self,
        task_id,
        peer_id,
        peer,
        payload,
        digest,
        dead_event,
    ):
        host, port = peer
        call = asyncio.create_task(
            self._submit_raw(
                host,
                port,
                payload,
                digest,
                timeout=30.0,
                task_id=task_id,
            )
        )
        dead = asyncio.create_task(dead_event.wait())
        try:
            done, _ = await asyncio.wait(
                (call, dead),
                return_when=asyncio.FIRST_COMPLETED,
            )
            if dead in done and dead_event.is_set():
                raise _PeerUnavailable(f"Peer {peer_id} failed its heartbeat")
            return await call
        except (OSError, asyncio.IncompleteReadError, asyncio.TimeoutError) as exc:
            detection_timeout = (
                self.heartbeat_interval
                + self.max_missed_heartbeats
                * (self.heartbeat_interval + self.peer_timeout)
                + 0.1
            )
            try:
                await asyncio.wait_for(dead_event.wait(), detection_timeout)
            except asyncio.TimeoutError:
                raise _PeerUnavailable(f"Peer {peer_id} stopped responding") from exc
            raise _PeerUnavailable(f"Peer {peer_id} failed its heartbeat") from exc
        finally:
            if not call.done():
                call.cancel()
                await asyncio.gather(call, return_exceptions=True)
            dead.cancel()
            await asyncio.gather(dead, return_exceptions=True)

    def _unassign_task(self, task_id, peer_id):
        assigned = self._assigned_tasks.get(peer_id)
        if assigned is not None:
            assigned.discard(task_id)
            if not assigned:
                self._assigned_tasks.pop(peer_id, None)
                self._heartbeat_failures.pop(peer_id, None)
        spec = self._task_specs.get(task_id)
        if spec is not None:
            spec["peer_id"] = None
            spec["peer_dead"] = None

    async def submit(self, host, port, func, *args, timeout=30.0, **kwargs):
        """Run func(*args, **kwargs) on the peer at (host, port); return its result."""
        payload, digest = serialize_task(func, *args, **kwargs)
        return await self._submit_raw(host, port, payload, digest, timeout)

    async def _submit_raw(
        self,
        host,
        port,
        payload,
        digest,
        timeout=30.0,
        task_id=None,
    ):
        async def _go():
            reader, writer = await asyncio.open_connection(
                host,
                port,
                ssl=self._client_ssl_context,
                server_hostname=host if self._client_ssl_context is not None else None,
            )
            try:
                header = {"type": "TASK", "task_id": task_id or uuid.uuid4().hex,
                          "node_id": self.node_id}
                if self._signing_key is not None:
                    header.update(
                        sign_task(
                            self._signing_key,
                            payload,
                            time.time(),
                            uuid.uuid4().hex,
                        )
                    )
                raw = json.dumps(dict(header, size=len(payload), sha256=digest)).encode()
                writer.write(struct.pack(">I", len(raw)) + raw + payload)
                await writer.drain()
                rheader, rpayload = await _read_frame(reader)
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except (ConnectionError, asyncio.CancelledError):
                    pass
            if rheader.get("type") == "ERROR":
                info = json.loads(rpayload.decode("utf-8"))
                if info["kind"] == "IntegrityError":
                    raise IntegrityError(info["message"])
                raise RemoteTaskError(f'{info["kind"]}: {info["message"]}\n{info["traceback"]}')
            verify(rpayload, rheader["sha256"])
            return cloudpickle.loads(rpayload)

        return await asyncio.wait_for(_go(), timeout)
