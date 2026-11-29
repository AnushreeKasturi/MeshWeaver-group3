"""Unit tests for Member C - DHT Week 3."""

import unittest
import time

from meshweaver.dht.bucket import KBucket
from meshweaver.dht.routing_table import RoutingTable
from meshweaver.dht.node_id import get_bucket_index


class TestKBucketWeek3(unittest.TestCase):

    def test_add_peer_timestamp(self):
        bucket = KBucket()
        bucket.add_peer(100)

        self.assertIsNotNone(bucket.get_last_seen(100))

    def test_update_peer_timestamp(self):
        bucket = KBucket()

        bucket.add_peer(100)
        old_time = bucket.get_last_seen(100)

        time.sleep(0.01)
        bucket.add_peer(100)

        new_time = bucket.get_last_seen(100)

        self.assertGreaterEqual(new_time, old_time)

    def test_remove_peer(self):
        bucket = KBucket()
        bucket.add_peer(100)

        bucket.remove_peer(100)

        self.assertNotIn(100, bucket.get_peers())

    def test_bucket_idle_detection(self):
        bucket = KBucket()
        bucket.last_refreshed = time.monotonic() - 10

        self.assertTrue(bucket.is_idle(5))

    def test_mark_bucket_refreshed(self):
        bucket = KBucket()

        old_time = bucket.last_refreshed
        time.sleep(0.01)
        bucket.mark_refreshed()

        self.assertGreater(bucket.last_refreshed, old_time)

    def test_refreshed_bucket_is_not_idle(self):
        bucket = KBucket()

        bucket.last_refreshed = time.monotonic() - 10
        bucket.mark_refreshed()

        self.assertFalse(bucket.is_idle(5))


class TestRoutingTableWeek3(unittest.TestCase):

    def setUp(self):
        self.local_id = 1000
        self.routing_table = RoutingTable(self.local_id)

    def test_get_idle_buckets(self):
        bucket = self.routing_table.get_bucket(5)
        bucket.last_refreshed = time.monotonic() - 10

        idle_buckets = self.routing_table.get_idle_buckets(5)

        self.assertIn(5, idle_buckets)

    def test_mark_bucket_refreshed(self):
        self.routing_table.mark_bucket_refreshed(5)

        bucket = self.routing_table.get_bucket(5)

        self.assertFalse(bucket.is_idle(5))

    def test_remove_peer_from_routing_table(self):
        peer_id = self.local_id ^ (1 << 10)

        self.routing_table.add_peer(peer_id)
        result = self.routing_table.remove_peer(peer_id)

        self.assertTrue(result)
        self.assertNotIn(
            peer_id,
            self.routing_table.get_all_peers(),
        )

    def test_generated_target_belongs_to_bucket(self):
        bucket_index = 20

        target_id = self.local_id ^ (1 << bucket_index)

        result = get_bucket_index(self.local_id, target_id)

        self.assertEqual(result, bucket_index)


if __name__ == "__main__":
    unittest.main()
