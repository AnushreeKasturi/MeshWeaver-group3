
"""Week 4 network integration tests for Member C - DHT."""

import asyncio
import unittest

from meshweaver.config import NodeConfig
from meshweaver.dht.node import DHT
from meshweaver.node import Node


DISCOVERY_TIMEOUT = 15
CHECK_INTERVAL = 0.1


def make_config(name, seeds=None):
    """Create a configuration for a local test node."""

    return NodeConfig(
        name=name,
        host="127.0.0.1",
        port=0,
        seeds=seeds or [],
        rpc_timeout=1.0,
        peer_refresh_interval=1.0,
        peer_liveness_interval=1.0,
        peer_max_misses=3,
        multicast_enabled=False,
    )


def make_node(name, seeds=None):
    """Create a real Node with only the DHT module."""

    config = make_config(name, seeds)
    return Node(config, modules=[DHT()])


async def wait_until(condition, timeout=DISCOVERY_TIMEOUT):
    """Wait until a condition becomes true or the timeout expires."""

    loop = asyncio.get_running_loop()
    end_time = loop.time() + timeout

    while loop.time() < end_time:
        if condition():
            return True

        await asyncio.sleep(CHECK_INTERVAL)

    return condition()


class TestWeek4Network(unittest.IsolatedAsyncioTestCase):
    """Real network tests for joining, leaving and peer discovery."""

    async def start_network(self, count, prefix):
        """Start a seed node followed by nodes joining through that seed."""

        nodes = []

        try:
            # Start the first node as the seed.
            seed = make_node(f"{prefix}-0")
            await seed.start()
            nodes.append(seed)

            # Get the actual address assigned by the operating system.
            seed_address = seed.address

            # Start the remaining nodes using the seed address.
            for number in range(1, count):
                node = make_node(
                    f"{prefix}-{number}",
                    seeds=[seed_address],
                )

                await node.start()
                nodes.append(node)

            return nodes

        except Exception:
            await self.stop_network(nodes)
            raise

    async def stop_network(self, nodes):
        """Stop all supplied nodes safely."""

        for node in reversed(nodes):
            await node.stop()

    async def test_discovery_with_10_nodes(self):
        """Check peer discovery with 10 real network nodes."""

        nodes = await self.start_network(10, "week4-10")

        try:
            seed = nodes[0]

            discovered = await wait_until(
                lambda: len(seed.peers()) >= 9
            )

            self.assertTrue(
                discovered,
                "The seed node did not discover all 9 joining nodes.",
            )

            # Wait until every joining node discovers at least one peer.
            joining_discovered = await wait_until(
                lambda: all(
                    len(node.peers()) >= 1
                    for node in nodes[1:]
                )
            )

            self.assertTrue(
                joining_discovered,
                "Not all joining nodes discovered at least one peer.",
            )

        finally:
            await self.stop_network(nodes)

    async def test_discovery_with_20_nodes(self):
        """Check peer discovery with 20 real network nodes."""

        nodes = await self.start_network(20, "week4-20")

        try:
            seed = nodes[0]

            discovered = await wait_until(
                lambda: len(seed.peers()) >= 19
            )

            self.assertTrue(
                discovered,
                "The seed node did not discover all 19 joining nodes.",
            )

            # Wait until every joining node discovers at least one peer.
            joining_discovered = await wait_until(
                lambda: all(
                    len(node.peers()) >= 1
                    for node in nodes[1:]
                )
            )

            self.assertTrue(
                joining_discovered,
                "Not all joining nodes discovered at least one peer.",
            )

        finally:
            await self.stop_network(nodes)

    async def test_peer_removal_when_nodes_leave(self):
        """Check that stopped nodes are eventually removed from peer lists."""

        nodes = await self.start_network(5, "week4-leave")

        try:
            seed = nodes[0]
            leaving_nodes = nodes[-2:]

            # Wait until the seed discovers all four joining nodes.
            initial_discovery = await wait_until(
                lambda: len(seed.peers()) >= 4
            )

            self.assertTrue(
                initial_discovery,
                "The seed node did not discover all joining nodes.",
            )

            # Get the IDs of the nodes that will leave.
            leaving_ids = {
                node.modules[0].node.node_id
                for node in leaving_nodes
            }

            leaving_hex_ids = {
                format(node_id, "040x")
                for node_id in leaving_ids
            }

            # Stop the selected nodes.
            for node in leaving_nodes:
                await node.stop()

            # Keep only the nodes that are still running.
            nodes = [
                node for node in nodes
                if node not in leaving_nodes
            ]

            # Wait until the seed removes the stopped peers.
            removed = await wait_until(
                lambda: all(
                    peer.node_id not in leaving_hex_ids
                    for peer in seed.peers()
                ),
                timeout=15,
            )

            self.assertTrue(
                removed,
                "The seed node did not remove stopped peers.",
            )

        finally:
            await self.stop_network(nodes)

    async def test_dashboard_peer_information(self):
        """Check that peer information is available for the dashboard."""

        nodes = await self.start_network(3, "week4-dashboard")

        try:
            seed = nodes[0]

            discovered = await wait_until(
                lambda: len(seed.peers()) >= 2
            )

            self.assertTrue(
                discovered,
                "The seed node did not discover the joining nodes.",
            )

            # Check Node.peers().
            peers = seed.peers()

            self.assertIsInstance(peers, list)
            self.assertGreaterEqual(len(peers), 2)

            for peer in peers:
                self.assertTrue(hasattr(peer, "node_id"))
                self.assertTrue(hasattr(peer, "address"))

            # Check Node.status().
            status = seed.status()

            self.assertIn("peer_list", status)
            self.assertIsInstance(status["peer_list"], list)
            self.assertGreaterEqual(len(status["peer_list"]), 2)

            for peer in status["peer_list"]:
                self.assertIn("node_id", peer)
                self.assertIn("host", peer)
                self.assertIn("port", peer)

        finally:
            await self.stop_network(nodes)


if __name__ == "__main__":
    unittest.main()
