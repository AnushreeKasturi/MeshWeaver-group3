
"""Week 3 unit tests for peer router."""

import unittest
from unittest.mock import MagicMock
from types import SimpleNamespace

from gossip.router import (
    select_best_peer,
    select_best_peer_from_store,
)


class TestSelectBestPeer(unittest.TestCase):

    def setUp(self):
        self.now = 1000.0

    def test_select_peer_with_lowest_cpu(self):
        peers = [
            {
                "node_id": "NODE_A",
                "cpu_usage": 60,
                "free_ram_gb": 4,
                "timestamp": 995,
            },
            {
                "node_id": "NODE_B",
                "cpu_usage": 20,
                "free_ram_gb": 2,
                "timestamp": 995,
            },
        ]

        result = select_best_peer(peers, now=self.now)

        self.assertEqual(result["node_id"], "NODE_B")

    def test_select_peer_with_higher_ram_when_cpu_is_equal(self):
        peers = [
            {
                "node_id": "NODE_A",
                "cpu_usage": 30,
                "free_ram_gb": 4,
                "timestamp": 995,
            },
            {
                "node_id": "NODE_B",
                "cpu_usage": 30,
                "free_ram_gb": 8,
                "timestamp": 995,
            },
        ]

        result = select_best_peer(peers, now=self.now)

        self.assertEqual(result["node_id"], "NODE_B")

    def test_skip_stale_peer(self):
        peers = [
            {
                "node_id": "NODE_A",
                "cpu_usage": 10,
                "free_ram_gb": 8,
                "timestamp": 980,
            },
            {
                "node_id": "NODE_B",
                "cpu_usage": 40,
                "free_ram_gb": 4,
                "timestamp": 995,
            },
        ]

        result = select_best_peer(peers, now=self.now)

        self.assertEqual(result["node_id"], "NODE_B")

    def test_return_none_when_all_peers_are_stale(self):
        peers = [
            {
                "node_id": "NODE_A",
                "cpu_usage": 20,
                "free_ram_gb": 4,
                "timestamp": 970,
            }
        ]

        result = select_best_peer(peers, now=self.now)

        self.assertIsNone(result)

    def test_skip_invalid_cpu_usage(self):
        peers = [
            {
                "node_id": "NODE_A",
                "cpu_usage": 120,
                "free_ram_gb": 8,
                "timestamp": 995,
            },
            {
                "node_id": "NODE_B",
                "cpu_usage": 40,
                "free_ram_gb": 4,
                "timestamp": 995,
            },
        ]

        result = select_best_peer(peers, now=self.now)

        self.assertEqual(result["node_id"], "NODE_B")

    def test_skip_peer_with_negative_ram(self):
        peers = [
            {
                "node_id": "NODE_A",
                "cpu_usage": 10,
                "free_ram_gb": -2,
                "timestamp": 995,
            },
            {
                "node_id": "NODE_B",
                "cpu_usage": 40,
                "free_ram_gb": 4,
                "timestamp": 995,
            },
        ]

        result = select_best_peer(peers, now=self.now)

        self.assertEqual(result["node_id"], "NODE_B")

    def test_skip_peer_with_empty_node_id(self):
        peers = [
            {
                "node_id": "",
                "cpu_usage": 10,
                "free_ram_gb": 8,
                "timestamp": 995,
            },
            {
                "node_id": "NODE_B",
                "cpu_usage": 40,
                "free_ram_gb": 4,
                "timestamp": 995,
            },
        ]

        result = select_best_peer(peers, now=self.now)

        self.assertEqual(result["node_id"], "NODE_B")

    def test_return_none_for_empty_peer_list(self):
        result = select_best_peer([], now=self.now)

        self.assertIsNone(result)

    def test_support_object_peer_records(self):
        peers = [
            SimpleNamespace(
                node_id="NODE_A",
                cpu_usage=50,
                free_ram_gb=4,
                timestamp=995,
            ),
            SimpleNamespace(
                node_id="NODE_B",
                cpu_usage=20,
                free_ram_gb=3,
                timestamp=995,
            ),
        ]

        result = select_best_peer(peers, now=self.now)

        self.assertEqual(result.node_id, "NODE_B")

    def test_skip_peer_with_missing_fields(self):
        peers = [
            {
                "node_id": "NODE_A",
                "cpu_usage": 10,
                "timestamp": 995,
            },
            {
                "node_id": "NODE_B",
                "cpu_usage": 40,
                "free_ram_gb": 4,
                "timestamp": 995,
            },
        ]

        result = select_best_peer(peers, now=self.now)

        self.assertEqual(result["node_id"], "NODE_B")

    def test_skip_future_timestamp(self):
        peers = [
            {
                "node_id": "NODE_A",
                "cpu_usage": 10,
                "free_ram_gb": 8,
                "timestamp": 1005,
            },
            {
                "node_id": "NODE_B",
                "cpu_usage": 40,
                "free_ram_gb": 4,
                "timestamp": 995,
            },
        ]

        result = select_best_peer(peers, now=self.now)

        self.assertEqual(result["node_id"], "NODE_B")


class TestSelectBestPeerFromStore(unittest.TestCase):

    def test_select_best_peer_from_store(self):
        peer_store = MagicMock()

        peer_store.get_fresh_peers.return_value = {
            "NODE_A": {
                "node_id": "NODE_A",
                "cpu_usage": 50,
                "free_ram_gb": 4,
                "timestamp": 995,
            },
            "NODE_B": {
                "node_id": "NODE_B",
                "cpu_usage": 20,
                "free_ram_gb": 3,
                "timestamp": 995,
            },
        }

        result = select_best_peer_from_store(
            peer_store,
            now=1000.0,
        )

        self.assertEqual(result["node_id"], "NODE_B")
        peer_store.get_fresh_peers.assert_called_once()

    def test_return_none_when_store_is_empty(self):
        peer_store = MagicMock()
        peer_store.get_fresh_peers.return_value = {}

        result = select_best_peer_from_store(
            peer_store,
            now=1000.0,
        )

        self.assertIsNone(result)
        peer_store.get_fresh_peers.assert_called_once()


if __name__ == "__main__":
    unittest.main()
