
from meshweaver.dht.bucket import KBucket, K


# -------------------------------------------------
# BASIC BUCKET TESTS
# -------------------------------------------------

def test_add_peer():
    bucket = KBucket()

    bucket.add_peer(10)

    assert 10 in bucket.get_peers()


def test_duplicate_peer():
    bucket = KBucket()

    bucket.add_peer(10)
    bucket.add_peer(10)

    assert bucket.size() == 1


def test_remove_peer():
    bucket = KBucket()

    bucket.add_peer(10)
    bucket.remove_peer(10)

    assert 10 not in bucket.get_peers()


def test_bucket_size():
    bucket = KBucket()

    for i in range(5):
        bucket.add_peer(i)

    assert bucket.size() == 5


def test_bucket_capacity():
    bucket = KBucket()

    for i in range(K):
        bucket.add_peer(i)

    assert bucket.size() == K


def test_full_bucket_returns_oldest_peer():
    bucket = KBucket()

    for i in range(K):
        bucket.add_peer(i)

    result = bucket.add_peer(100)

    assert result == 0
    assert bucket.size() == K


def test_existing_peer_moves_to_end():
    bucket = KBucket()

    bucket.add_peer(1)
    bucket.add_peer(2)
    bucket.add_peer(3)

    bucket.add_peer(1)

    assert bucket.get_peers() == [2, 3, 1]


# -------------------------------------------------
# WEEK 3: IDLE BUCKET TESTS
# -------------------------------------------------

def test_new_bucket_is_not_idle():
    bucket = KBucket()

    assert bucket.is_idle(60) is False


def test_bucket_becomes_idle():
    bucket = KBucket()

    bucket.last_refreshed -= 120

    assert bucket.is_idle(60) is True


def test_recently_refreshed_bucket_is_not_idle():
    bucket = KBucket()

    bucket.mark_refreshed()

    assert bucket.is_idle(60) is False


def test_mark_refreshed_updates_timestamp():
    """Check that mark_refreshed updates the timestamp."""

    bucket = KBucket()

    # Move the previous timestamp backwards by 10 seconds.
    bucket.last_refreshed -= 10

    old_timestamp = bucket.last_refreshed

    bucket.mark_refreshed()

    assert bucket.last_refreshed > old_timestamp


# -------------------------------------------------
# WEEK 3: PEER REMOVAL TESTS
# -------------------------------------------------

def test_remove_missing_peer():
    bucket = KBucket()

    # remove_peer() returns None, so check that the bucket stays empty.
    bucket.remove_peer(999)

    assert bucket.get_peers() == []


def test_remove_peer_updates_bucket_size():
    bucket = KBucket()

    bucket.add_peer(10)
    bucket.add_peer(20)

    bucket.remove_peer(10)

    assert bucket.size() == 1


def test_remove_peer_preserves_other_peers():
    bucket = KBucket()

    bucket.add_peer(10)
    bucket.add_peer(20)
    bucket.add_peer(30)

    bucket.remove_peer(20)

    assert bucket.get_peers() == [10, 30]
