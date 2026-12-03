"""Live terminal dashboard for MeshWeaver peer topology."""

import asyncio
from collections import OrderedDict
import time

from rich import box
from rich.console import Group
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text


class Dashboard:
    """Render a node's known peers, resource gossip, and recent tasks."""

    def __init__(self, node, peer_addresses=None):
        self.node = node
        self.peer_addresses = dict(peer_addresses or {})
        self._tasks = OrderedDict()
        add_listener = getattr(node, "add_task_listener", None)
        if callable(add_listener):
            add_listener(self._on_task_event)

    def _on_task_event(self, task_id, assigned_node, state, retries):
        task = self._tasks.get(task_id)
        if task is None:
            task = {"started_at": time.monotonic()}
            self._tasks[task_id] = task
        task.update(
            assigned_node=assigned_node,
            state=state,
            retries=retries,
        )

    @staticmethod
    def _address(host, port):
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        return f"{host}:{port}"

    def _security_state(self):
        tls = (
            getattr(self.node, "_server_ssl_context", None) is not None
            or getattr(self.node, "_client_ssl_context", None) is not None
        )
        hmac_enabled = getattr(self.node, "_udp_hmac_key", None) is not None
        signing = getattr(self.node, "_signing_key", None) is not None
        return tls, hmac_enabled, signing

    def build_header(self):
        tls, hmac_enabled, signing = self._security_state()
        peer_count = len(self.node.peer_table.peers)
        details = Text()
        details.append("MeshWeaver Mesh Dashboard\n", style="bold cyan")
        details.append(f"Node: {self.node.node_id}\n", style="bold")
        details.append(
            f"Address: {self._address(self.node.host, self.node.port)}"
            f"    Peers: {peer_count}\n"
        )
        details.append("TLS: ", style="bold")
        details.append("ON" if tls else "OFF", style="green" if tls else "yellow")
        details.append("    HMAC: ", style="bold")
        details.append(
            "ON" if hmac_enabled else "OFF",
            style="green" if hmac_enabled else "yellow",
        )
        details.append("    Signing: ", style="bold")
        details.append(
            "ON" if signing else "OFF",
            style="green" if signing else "yellow",
        )
        return Panel(details, box=box.ROUNDED)

    def build_table(self, now=None):
        now = time.time() if now is None else now
        table = Table(
            title="Known peers",
            box=box.SIMPLE_HEAVY,
            header_style="bold cyan",
            show_lines=False,
        )
        table.add_column("Node ID")
        table.add_column("Address")
        table.add_column("CPU", justify="right")
        table.add_column("RAM", justify="right")
        table.add_column("Gossip age", justify="right")
        table.add_column("Status", justify="center")

        records = self.node.gossip.records
        local_id = self.node.node_id
        local_record = records.get(local_id)
        table.add_row(
            Text(f"{local_id[:12]} (local)", style="bold cyan"),
            self._address(self.node.host, self.node.port),
            self._percentage(local_record, "cpu_percent"),
            self._percentage(local_record, "ram_percent"),
            self._age(local_record, now),
            Text("LOCAL", style="bold cyan"),
        )

        heartbeat_failures = getattr(self.node, "_heartbeat_failures", {})
        peer_failures = getattr(self.node.peer_table, "_failures", {})
        heartbeat_limit = getattr(self.node, "max_missed_heartbeats", 3)
        stale_after = self.node.gossip.stale_after
        peers = sorted(self.node.peer_table.items(), key=lambda entry: entry[0])
        for peer_id, host, port in peers:
            record = records.get(peer_id)
            dead = (
                heartbeat_failures.get(peer_id, 0) >= heartbeat_limit
                or peer_failures.get(peer_id, 0) >= 3
            )
            stale = record is not None and now - record.timestamp > stale_after
            if dead:
                status = Text("DEAD", style="bold red")
            elif stale:
                status = Text("STALE", style="bold yellow")
            else:
                status = Text("ALIVE", style="bold green")
            host, port = self.peer_addresses.get(peer_id, (host, port))
            table.add_row(
                peer_id[:12],
                self._address(host, port),
                self._percentage(record, "cpu_percent"),
                self._percentage(record, "ram_percent"),
                self._age(record, now),
                status,
            )
        return table

    def build_task_table(self, now=None):
        now = time.monotonic() if now is None else now
        table = Table(
            title="Recent tasks",
            box=box.SIMPLE_HEAVY,
            header_style="bold cyan",
            show_lines=False,
        )
        table.add_column("Task ID")
        table.add_column("Assigned node")
        table.add_column("State", justify="center")
        table.add_column("Retries", justify="right")
        table.add_column("Elapsed", justify="right")

        styles = {
            "pending": "bold yellow",
            "running": "bold cyan",
            "done": "bold green",
            "failed": "bold red",
        }
        for task_id, task in list(self._tasks.items())[-10:]:
            assigned_node = task["assigned_node"]
            state = task["state"]
            elapsed = max(0.0, now - task["started_at"])
            table.add_row(
                task_id[:12],
                assigned_node[:12] if assigned_node else "-",
                Text(state.upper(), style=styles[state]),
                str(task["retries"]),
                f"{elapsed:.1f}s",
            )
        return table

    @staticmethod
    def _percentage(record, field):
        if record is None:
            return "-"
        value = getattr(record, field, None)
        return "-" if value is None else f"{value:.1f}%"

    @staticmethod
    def _age(record, now):
        if record is None:
            return "-"
        return f"{max(0.0, now - record.timestamp):.1f}s"

    def render(self):
        return Group(
            self.build_header(),
            self.build_table(),
            self.build_task_table(),
        )

    async def run(self):
        """Display and refresh the dashboard once per second until cancelled."""
        with Live(
            self.render(),
            refresh_per_second=1,
            screen=True,
        ) as live:
            while True:
                await asyncio.sleep(1)
                live.update(self.render())
