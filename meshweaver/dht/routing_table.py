"""Kademlia routing table."""

from .bucket import KBucket
from .node_id import get_bucket_index

ID_BITS = 160


class RoutingTable:

    def __init__(self, local_node_id):
        self.local_node_id = local_node_id
        self.buckets = [
            KBucket() for _ in range(ID_BITS)
        ]

    def add_peer(self, peer_id):
        if peer_id == self.local_node_id:
            return False

        index = get_bucket_index(
            self.local_node_id,
            peer_id
        )

        if index == -1:
            return False

        result = self.buckets[index].add_peer(peer_id)

        # None means added or already present.
        # A peer ID means the bucket is full.
        return result is None

    def remove_peer(self, peer_id):
        index = get_bucket_index(
            self.local_node_id,
            peer_id
        )

        if index == -1:
            return False

        bucket = self.buckets[index]

        if peer_id not in bucket.get_peers():
            return False

        bucket.remove_peer(peer_id)
        return True

    def get_bucket(self, index):
        if not 0 <= index < ID_BITS:
            raise IndexError("Invalid bucket index")

        return self.buckets[index]

    def get_all_peers(self):
        peers = []

        for bucket in self.buckets:
            peers.extend(bucket.get_peers())

        return peers

    def get_peer_count(self):
        return len(self.get_all_peers())

    def get_idle_buckets(self, idle_seconds):
        """Return indexes of buckets that need refreshing."""

        return [
            index
            for index, bucket in enumerate(self.buckets)
            if bucket.is_idle(idle_seconds)
        ]

    def mark_bucket_refreshed(self, index):
        """Mark a bucket as refreshed."""
        self.get_bucket(index).mark_refreshed()

    def get_bucket_index(self, peer_id):
        """Get the bucket index for a peer."""
        return get_bucket_index(
            self.local_node_id,
            peer_id
        )

