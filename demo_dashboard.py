"""Show a live topology dashboard for a three-node local mesh."""

import asyncio

from meshweaver import TaskNode
from meshweaver.dashboard import Dashboard


async def main():
    async with TaskNode(gossip_interval=1.0) as a:
        async with TaskNode(
            bootstrap_nodes=[("127.0.0.1", a.port)],
            gossip_interval=1.0,
        ) as b:
            async with TaskNode(
                bootstrap_nodes=[("127.0.0.1", b.port)],
                gossip_interval=1.0,
            ) as c:
                await asyncio.sleep(0.2)
                peer_addresses = {
                    node.node_id: (node.host, node.port)
                    for node in (b, c)
                }
                await Dashboard(a, peer_addresses=peer_addresses).run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
