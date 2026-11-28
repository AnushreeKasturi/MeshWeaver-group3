"""Kademlia K-Bucket with peer activity tracking."""

import time
from collections import OrderedDict

K = 20


class KBucket:

    def __init__(self):
        # Peer ID -> last-seen timestamp
        self.peers = OrderedDict()

        # Last time this bucket was refreshed
        self.last_refreshed = time.monotonic()

    def add_peer(self, peer_id):
        """Add a peer or return the oldest peer if bucket is full."""

        now = time.monotonic()

        if peer_id in self.peers:
            self.peers[peer_id] = now
            self.peers.move_to_end(peer_id)
            return None

        if len(self.peers) < K:
            self.peers[peer_id] = now
            return None

        return next(iter(self.peers))

    def remove_peer(self, peer_id):
        """Remove a peer from the bucket."""
        self.peers.pop(peer_id, None)

    def get_peers(self):
        """Return all peer IDs."""
        return list(self.peers.keys())

    def get_last_seen(self, peer_id):
        """Return the last-seen timestamp."""
        return self.peers.get(peer_id)

    def mark_refreshed(self):
        """Update the bucket refresh timestamp."""
        self.last_refreshed = time.monotonic()

    def is_idle(self, idle_seconds):
        """Check whether the bucket has been idle."""
        return (
            time.monotonic() - self.last_refreshed
            >= idle_seconds
        )

    def size(self):
        """Return the number of peers."""
        return len(self.peers)
