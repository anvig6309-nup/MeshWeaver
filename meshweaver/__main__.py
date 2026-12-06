"""Command-line entry point for MeshWeaver."""

import argparse
import asyncio

from . import __version__
from .dashboard import Dashboard
from .task_node import TaskNode


def build_parser():
    parser = argparse.ArgumentParser(prog="meshweaver")
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    dashboard = commands.add_parser("dashboard", help="show the live mesh dashboard")
    dashboard.add_argument("--port", type=int, default=9301)
    dashboard.add_argument(
        "--bootstrap",
        type=_parse_bootstrap,
        help="join a mesh through a host:port address",
    )
    return parser


def _parse_bootstrap(value):
    if value.startswith("["):
        closing = value.find("]")
        if closing < 0 or value[closing + 1 : closing + 2] != ":":
            raise argparse.ArgumentTypeError("bootstrap must be host:port")
        host = value[1:closing]
        port_text = value[closing + 2 :]
    else:
        host, separator, port_text = value.rpartition(":")
        if not separator:
            raise argparse.ArgumentTypeError("bootstrap must be host:port")
    try:
        port = int(port_text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("bootstrap port must be an integer") from exc
    if not host or not 1 <= port <= 65535:
        raise argparse.ArgumentTypeError("bootstrap must be host:port")
    return host, port


async def _run_dashboard(args):
    bootstrap_nodes = [args.bootstrap] if args.bootstrap else []
    async with TaskNode(port=args.port, bootstrap_nodes=bootstrap_nodes) as node:
        await Dashboard(node).run()


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        asyncio.run(_run_dashboard(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
