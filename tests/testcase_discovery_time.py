"""Week 4 tests for measuring DHT peer discovery time."""

import asyncio
import time
import unittest

from meshweaver.config import NodeConfig
from meshweaver.dht.node import DHT
from meshweaver.node import Node


DISCOVERY_TIMEOUT = 20
CHECK_INTERVAL = 0.1


def make_node(name, seeds=None):
    """Create a real node with only the DHT module."""

    config = NodeConfig(
        name=name,
        host="127.0.0.1",
        port=0,
        seeds=seeds or [],
        rpc_timeout=1.0,
        peer_refresh_interval=0.5,
        peer_liveness_interval=1.0,
        peer_max_misses=3,
        multicast_enabled=False,
    )

    return Node(config, modules=[DHT()])


async def wait_for_discovery(seed, expected_peers):
    """Wait until the seed discovers the expected number of peers."""

    loop = asyncio.get_running_loop()
    start_time = loop.time()
    deadline = start_time + DISCOVERY_TIMEOUT

    while loop.time() < deadline:
        if len(seed.peers()) >= expected_peers:
            return loop.time() - start_time

        await asyncio.sleep(CHECK_INTERVAL)

    return None


class TestDiscoveryTime(unittest.IsolatedAsyncioTestCase):
    """Measure discovery time in 10-node and 20-node networks."""

    async def measure_network_discovery(self, node_count, prefix):
        """Start a network and measure the time to discover all joiners."""

        nodes = []

        try:
            # Start the first node as the seed.
            seed = make_node(f"{prefix}-0")
            await seed.start()
            nodes.append(seed)

            seed_address = seed.address

            # Start measuring before the joining nodes are started.
            start_time = time.perf_counter()

            # Start all remaining nodes using the seed address.
            for number in range(1, node_count):
                node = make_node(
                    f"{prefix}-{number}",
                    seeds=[seed_address],
                )

                await node.start()
                nodes.append(node)

            # Wait until the seed discovers every joining node.
            elapsed = await wait_for_discovery(
                seed,
                expected_peers=node_count - 1,
            )

            total_elapsed = time.perf_counter() - start_time

            self.assertIsNotNone(
                elapsed,
                f"Discovery failed for the {node_count}-node network. "
                f"Elapsed startup time: {total_elapsed:.2f} seconds.",
            )

            print(
                f"\n{node_count}-node network discovery time: "
                f"{elapsed:.3f} seconds"
            )

            return elapsed

        finally:
            # Stop every node, even if the test fails.
            for node in reversed(nodes):
                await node.stop()

    async def test_discovery_time_with_10_nodes(self):
        """Measure discovery time for 10 nodes."""

        elapsed = await self.measure_network_discovery(
            10,
            "discovery-10",
        )

        self.assertGreaterEqual(elapsed, 0)

    async def test_discovery_time_with_20_nodes(self):
        """Measure discovery time for 20 nodes."""

        elapsed = await self.measure_network_discovery(
            20,
            "discovery-20",
        )

        self.assertGreaterEqual(elapsed, 0)


if __name__ == "__main__":
    unittest.main()

