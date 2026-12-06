
"""Week 4 tests for load-aware peer selection."""

import time
import unittest

from gossip.router import (
    select_best_peer,
    select_best_peer_from_store,
)
from gossip.peer_store import PeerLoad, PeerLoadStore


class TestRouterWeek4(unittest.TestCase):

    def setUp(self):
        self.now = 1000.0

    def make_peer(self, node_id, cpu, ram, timestamp=None):
        if timestamp is None:
            timestamp = self.now - 2

        return {
            "node_id": node_id,
            "cpu_usage": cpu,
            "free_ram_gb": ram,
            "timestamp": timestamp,
        }

    def test_select_lowest_cpu_peer(self):
        peers = [
            self.make_peer("node-a", 70, 4),
            self.make_peer("node-b", 20, 3),
            self.make_peer("node-c", 50, 8),
        ]

        selected = select_best_peer(peers, now=self.now)

        self.assertEqual(selected["node_id"], "node-b")

    def test_higher_ram_used_as_tiebreaker(self):
        peers = [
            self.make_peer("node-a", 20, 3),
            self.make_peer("node-b", 20, 8),
        ]

        selected = select_best_peer(peers, now=self.now)

        self.assertEqual(selected["node_id"], "node-b")

    def test_stale_peer_is_ignored(self):
        peers = [
            self.make_peer("node-a", 5, 8, timestamp=980),
            self.make_peer("node-b", 30, 4, timestamp=998),
        ]

        selected = select_best_peer(
            peers,
            stale_after=15,
            now=self.now,
        )

        self.assertEqual(selected["node_id"], "node-b")

    def test_all_stale_peers_return_none(self):
        peers = [
            self.make_peer("node-a", 10, 8, timestamp=970),
            self.make_peer("node-b", 20, 4, timestamp=975),
        ]

        selected = select_best_peer(
            peers,
            stale_after=15,
            now=self.now,
        )

        self.assertIsNone(selected)

    def test_invalid_cpu_is_ignored(self):
        peers = [
            self.make_peer("node-a", 120, 8),
            self.make_peer("node-b", 30, 4),
        ]

        selected = select_best_peer(peers, now=self.now)

        self.assertEqual(selected["node_id"], "node-b")

    def test_negative_ram_is_ignored(self):
        peers = [
            self.make_peer("node-a", 10, -2),
            self.make_peer("node-b", 30, 4),
        ]

        selected = select_best_peer(peers, now=self.now)

        self.assertEqual(selected["node_id"], "node-b")

    def test_empty_node_id_is_ignored(self):
        peers = [
            self.make_peer("", 5, 8),
            self.make_peer("node-b", 30, 4),
        ]

        selected = select_best_peer(peers, now=self.now)

        self.assertEqual(selected["node_id"], "node-b")

    def test_empty_peer_list_returns_none(self):
        selected = select_best_peer([], now=self.now)

        self.assertIsNone(selected)

    def test_peer_load_object_selection(self):
        peer = PeerLoad(
            node_id="node-a",
            cpu_usage=15,
            free_ram_gb=6,
            timestamp=100,
            received_at=time.monotonic(),
        )

        selected = select_best_peer([peer])

        self.assertIs(selected, peer)

    def test_select_best_peer_from_store(self):
        store = PeerLoadStore(stale_after=15)

        store.peers["node-a"] = PeerLoad(
            node_id="node-a",
            cpu_usage=60,
            free_ram_gb=4,
            timestamp=100,
            received_at=time.monotonic(),
            stale_after=15,
        )

        store.peers["node-b"] = PeerLoad(
            node_id="node-b",
            cpu_usage=20,
            free_ram_gb=6,
            timestamp=100,
            received_at=time.monotonic(),
            stale_after=15,
        )

        selected = select_best_peer_from_store(store)

        self.assertEqual(selected.node_id, "node-b")

    def test_stale_peer_in_store_is_ignored(self):
        store = PeerLoadStore(stale_after=15)

        store.peers["node-a"] = PeerLoad(
            node_id="node-a",
            cpu_usage=5,
            free_ram_gb=8,
            timestamp=100,
            received_at=time.monotonic() - 20,
            stale_after=15,
        )

        store.peers["node-b"] = PeerLoad(
            node_id="node-b",
            cpu_usage=30,
            free_ram_gb=4,
            timestamp=100,
            received_at=time.monotonic(),
            stale_after=15,
        )

        selected = select_best_peer_from_store(store)

        self.assertEqual(selected.node_id, "node-b")

    def test_empty_store_returns_none(self):
        store = PeerLoadStore()

        selected = select_best_peer_from_store(store)

        self.assertIsNone(selected)


if __name__ == "__main__":
    unittest.main()
