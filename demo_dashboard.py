"""Show a live topology dashboard for a three-node local mesh."""

import asyncio

from meshweaver import TaskNode
from meshweaver.dashboard import Dashboard


def fail_demo_task():
    raise RuntimeError("intentional dashboard demo failure")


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
                dashboard = Dashboard(a, peer_addresses=peer_addresses)
                tasks = [
                    a.submit_task(pow, 2, 8),
                    a.submit_task(sum, [1, 2, 3]),
                    a.submit_task(fail_demo_task),
                ]
                task_results = asyncio.gather(*tasks, return_exceptions=True)
                try:
                    await dashboard.run()
                finally:
                    if not task_results.done():
                        task_results.cancel()
                    await asyncio.gather(task_results, return_exceptions=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
