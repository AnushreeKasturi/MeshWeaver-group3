
"""Unit and integration tests for Member C - DHT Week 3."""

import asyncio
import json
import socket
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from meshweaver.dht import bootstrap as bootstrap_module
from meshweaver.dht.node import DHT
from meshweaver.dht.routing_table import RoutingTable
from meshweaver.protocol import (
    node_id_to_hex,
    PeerInfo,
)


TEST_MULTICAST_GROUP = "239.255.42.99"
TEST_MULTICAST_PORT = 10099


def make_dht():
    """Create a lightweight DHT instance for testing."""

    dht = DHT()

    dht.node = SimpleNamespace(
        node_id=100,
        id_hex=node_id_to_hex(100),
        address=("127.0.0.1", 9000),
        config=SimpleNamespace(
            seeds=[("127.0.0.1", 9001)],
            port=9000,
            rpc_timeout=2.0,
            peer_refresh_interval=2.0,
            peer_liveness_interval=2.0,
            bucket_idle_seconds=60.0,
            peer_max_misses=3,
            multicast_enabled=True,
            multicast_group=TEST_MULTICAST_GROUP,
            multicast_port=TEST_MULTICAST_PORT,
            multicast_interval=0.2,
            k=20,
        ),
        request=None,
    )

    dht.routing_table = RoutingTable(100)
    dht.log = MagicMock()

    return dht


def make_multicast_dht(node_id, port):
    """Create a DHT instance for multicast testing."""

    dht = DHT()

    dht.node = SimpleNamespace(
        node_id=node_id,
        id_hex=node_id_to_hex(node_id),
        address=("127.0.0.1", port),
        config=SimpleNamespace(
            seeds=[],
            port=port,
            rpc_timeout=2.0,
            peer_refresh_interval=2.0,
            peer_liveness_interval=2.0,
            bucket_idle_seconds=60.0,
            peer_max_misses=3,
            multicast_enabled=True,
            multicast_group=TEST_MULTICAST_GROUP,
            multicast_port=TEST_MULTICAST_PORT,
            multicast_interval=0.2,
            k=20,
        ),
        request=None,
    )

    dht.routing_table = RoutingTable(node_id)
    dht.log = MagicMock()

    return dht


async def wait_for_peers(dhts, expected_count, timeout=5.0):
    """Wait until every DHT discovers the expected number of peers."""

    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout

    while loop.time() < deadline:
        if all(
            dht.routing_table.get_peer_count() >= expected_count
            for dht in dhts
        ):
            return

        await asyncio.sleep(0.1)

    counts = [
        dht.routing_table.get_peer_count()
        for dht in dhts
    ]

    raise AssertionError(
        f"Expected {expected_count} peers per node, got {counts}"
    )


# ---------------------------------------------------------
# BOOTSTRAP TESTS
# ---------------------------------------------------------

def test_bootstrap_connects_to_seed(monkeypatch):
    """Bootstrap should connect to an available seed."""

    dht = make_dht()

    async def fake_request(*args, **kwargs):
        return SimpleNamespace(
            sender_id=node_id_to_hex(200)
        )

    dht.node.request = fake_request

    async def fake_lookup(dht_instance, target_id):
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    asyncio.run(bootstrap_module.bootstrap(dht))

    assert 200 in dht.routing_table.get_all_peers()
    assert dht.peer_addresses[200] == ("127.0.0.1", 9001)


def test_bootstrap_handles_seed_failure(monkeypatch):
    """Bootstrap should handle an unavailable seed."""

    dht = make_dht()

    async def fake_request(*args, **kwargs):
        raise TimeoutError("Seed unavailable")

    dht.node.request = fake_request

    async def fake_lookup(dht_instance, target_id):
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    asyncio.run(bootstrap_module.bootstrap(dht))

    assert dht.routing_table.get_peer_count() == 0


def test_bootstrap_uses_configured_seed():
    """Bootstrap should use the configured seed address."""

    dht = make_dht()

    assert dht.node.config.seeds == [
        ("127.0.0.1", 9001)
    ]


# ---------------------------------------------------------
# LIVENESS LOOP TESTS
# ---------------------------------------------------------

def test_liveness_loop_uses_configured_interval(monkeypatch):
    """Liveness loop should use its configured interval."""

    dht = make_dht()
    calls = []

    async def fake_sleep(interval):
        calls.append(interval)
        raise asyncio.CancelledError

    monkeypatch.setattr(
        bootstrap_module.asyncio,
        "sleep",
        fake_sleep,
    )

    try:
        asyncio.run(bootstrap_module.liveness_loop(dht))
    except asyncio.CancelledError:
        pass

    assert calls == [2.0]


def test_dead_peer_removed_after_three_failed_pings(monkeypatch):
    """A peer should be removed after three consecutive PING failures."""

    dht = make_dht()
    dht.node.config.seeds = []

    peer_id = 200

    dht.peer_addresses[peer_id] = ("127.0.0.1", 9001)
    dht.routing_table.add_peer(peer_id)

    async def fake_request_ping(dht_instance, target_peer):
        return False

    monkeypatch.setattr(
        bootstrap_module,
        "request_ping",
        fake_request_ping,
    )

    sleep_calls = 0

    async def fake_sleep(interval):
        nonlocal sleep_calls

        assert interval == 2.0
        sleep_calls += 1

        if sleep_calls > 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(
        bootstrap_module,
        "asyncio",
        asyncio,
    )

    monkeypatch.setattr(
        bootstrap_module.asyncio,
        "sleep",
        fake_sleep,
    )

    try:
        asyncio.run(bootstrap_module.liveness_loop(dht))
    except asyncio.CancelledError:
        pass

    assert peer_id not in dht.routing_table.get_all_peers()
    assert peer_id not in dht.peer_addresses


def test_peer_leave_event_logged_after_removal(monkeypatch):
    """Removing an unresponsive peer should log peer.leave."""

    dht = make_dht()
    dht.node.config.seeds = []

    peer_id = 200

    dht.peer_addresses[peer_id] = ("127.0.0.1", 9001)
    dht.routing_table.add_peer(peer_id)

    async def fake_request_ping(dht_instance, target_peer):
        return False

    monkeypatch.setattr(
        bootstrap_module,
        "request_ping",
        fake_request_ping,
    )

    sleep_calls = 0

    async def fake_sleep(interval):
        nonlocal sleep_calls

        sleep_calls += 1

        if sleep_calls > 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(
        bootstrap_module.asyncio,
        "sleep",
        fake_sleep,
    )

    try:
        asyncio.run(bootstrap_module.liveness_loop(dht))
    except asyncio.CancelledError:
        pass

    dht.log.event.assert_called_once_with(
        "peer.leave",
        peer=peer_id,
        reason="no reply",
    )


def test_peer_failure_counter_resets_after_success(monkeypatch):
    """A successful PING should reset the failure counter."""

    dht = make_dht()
    dht.node.config.seeds = []

    peer_id = 200

    dht.peer_addresses[peer_id] = ("127.0.0.1", 9001)
    dht.routing_table.add_peer(peer_id)

    ping_results = iter([
        False,
        True,
        False,
        False,
    ])

    async def fake_request_ping(dht_instance, target_peer):
        return next(ping_results)

    monkeypatch.setattr(
        bootstrap_module,
        "request_ping",
        fake_request_ping,
    )

    sleep_calls = 0

    async def fake_sleep(interval):
        nonlocal sleep_calls

        assert interval == 2.0
        sleep_calls += 1

        if sleep_calls > 4:
            raise asyncio.CancelledError

    monkeypatch.setattr(
        bootstrap_module,
        "asyncio",
        asyncio,
    )

    monkeypatch.setattr(
        bootstrap_module.asyncio,
        "sleep",
        fake_sleep,
    )

    try:
        asyncio.run(bootstrap_module.liveness_loop(dht))
    except asyncio.CancelledError:
        pass

    assert peer_id in dht.routing_table.get_all_peers()
    assert peer_id in dht.peer_addresses


# ---------------------------------------------------------
# BUCKET REFRESH TESTS
# ---------------------------------------------------------

def test_refresh_loop_uses_configured_interval(monkeypatch):
    """Refresh loop should use the configured interval."""

    dht = make_dht()
    calls = []

    async def fake_sleep(interval):
        calls.append(interval)
        raise asyncio.CancelledError

    monkeypatch.setattr(
        bootstrap_module.asyncio,
        "sleep",
        fake_sleep,
    )

    try:
        asyncio.run(bootstrap_module.refresh_loop(dht))
    except asyncio.CancelledError:
        pass

    assert calls == [2.0]


def test_refresh_loop_refreshes_idle_bucket(monkeypatch):
    """Refresh loop should refresh a non-empty idle bucket."""

    dht = make_dht()
    dht.node.config.seeds = []

    lookup_targets = []

    async def fake_lookup(dht_instance, target_id):
        lookup_targets.append(target_id)
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    bucket_index = 3
    peer_id = dht.node.node_id ^ 8

    dht.routing_table.add_peer(peer_id)
    dht.peer_addresses[peer_id] = ("127.0.0.1", 9001)

    bucket = dht.routing_table.get_bucket(bucket_index)
    previous_refresh_time = bucket.last_refreshed

    for index, current_bucket in enumerate(dht.routing_table.buckets):
        current_bucket.is_idle = (
            lambda idle_seconds, i=index: i == bucket_index
        )

    sleep_calls = 0

    async def fake_sleep(interval):
        nonlocal sleep_calls

        assert interval == 2.0
        sleep_calls += 1

        if sleep_calls > 1:
            raise asyncio.CancelledError

    monkeypatch.setattr(
        bootstrap_module.asyncio,
        "sleep",
        fake_sleep,
    )

    try:
        asyncio.run(bootstrap_module.refresh_loop(dht))
    except asyncio.CancelledError:
        pass

    assert len(lookup_targets) == 1

    distance = dht.node.node_id ^ lookup_targets[0]

    assert 8 <= distance <= 15
    assert bucket.last_refreshed >= previous_refresh_time


def test_refresh_loop_skips_empty_buckets(monkeypatch):
    """Refresh loop should not look up empty buckets."""

    dht = make_dht()
    dht.node.config.seeds = []

    lookup_targets = []

    async def fake_lookup(dht_instance, target_id):
        lookup_targets.append(target_id)
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    sleep_calls = 0

    async def fake_sleep(interval):
        nonlocal sleep_calls

        sleep_calls += 1

        if sleep_calls > 1:
            raise asyncio.CancelledError

    monkeypatch.setattr(
        bootstrap_module.asyncio,
        "sleep",
        fake_sleep,
    )

    try:
        asyncio.run(bootstrap_module.refresh_loop(dht))
    except asyncio.CancelledError:
        pass

    assert lookup_targets == []


def test_empty_idle_buckets_are_not_returned():
    """Empty buckets should not be selected for refresh."""

    routing_table = RoutingTable(100)

    assert routing_table.get_idle_buckets(0) == []


# ---------------------------------------------------------
# RECENTLY REMOVED PEER TESTS
# ---------------------------------------------------------

def test_recently_removed_peer_cannot_be_readded():
    """A recently removed peer should be blocked during cooldown."""

    dht = make_dht()

    peer_id = 200

    peer = PeerInfo(
        node_id=node_id_to_hex(peer_id),
        host="127.0.0.1",
        port=9001,
    )

    assert dht.add_peer(peer) is True

    assert peer_id in dht.routing_table.get_all_peers()

    assert dht.remove_peer(peer_id) is True

    assert peer_id not in dht.routing_table.get_all_peers()

    assert dht.add_peer(peer) is False

    assert peer_id not in dht.routing_table.get_all_peers()


def test_peer_can_be_readded_after_cooldown():
    """A peer can be added again after the cooldown expires."""

    dht = make_dht()

    peer_id = 200

    peer = PeerInfo(
        node_id=node_id_to_hex(peer_id),
        host="127.0.0.1",
        port=9001,
    )

    dht.add_peer(peer)
    dht.remove_peer(peer_id)

    dht.recently_removed[peer_id] = (
        time.monotonic() - 31
    )

    assert dht.add_peer(peer) is True

    assert peer_id in dht.routing_table.get_all_peers()


# ---------------------------------------------------------
# MULTICAST DISCOVERY TESTS
# ---------------------------------------------------------

def test_multicast_two_nodes_discover_each_other(monkeypatch):
    """Two nodes with no seeds discover each other using multicast."""

    dht1 = make_multicast_dht(101, 9101)
    dht2 = make_multicast_dht(102, 9102)

    async def fake_lookup(dht_instance, target_id):
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    async def run_test():
        tasks = [
            asyncio.create_task(
                bootstrap_module.multicast_discovery(dht1)
            ),
            asyncio.create_task(
                bootstrap_module.multicast_discovery(dht2)
            ),
        ]

        try:
            await wait_for_peers([dht1, dht2], 1)

            assert 102 in dht1.routing_table.get_all_peers()
            assert 101 in dht2.routing_table.get_all_peers()

        finally:
            for dht in [dht1, dht2]:
                await dht.stop()

            for task in tasks:
                task.cancel()

            await asyncio.gather(
                *tasks,
                return_exceptions=True,
            )

    asyncio.run(run_test())


def test_multicast_ignores_own_announcement(monkeypatch):
    """A node must not add itself after receiving its own announcement."""

    dht = make_multicast_dht(103, 9103)

    async def fake_lookup(dht_instance, target_id):
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    async def run_test():
        task = asyncio.create_task(
            bootstrap_module.multicast_discovery(dht)
        )

        try:
            loop = asyncio.get_running_loop()
            deadline = loop.time() + 5.0

            while dht._multicast_socket is None:
                if loop.time() >= deadline:
                    raise AssertionError(
                        "Multicast socket did not become ready"
                    )
                await asyncio.sleep(0.01)

            # Allow the node to receive its own multicast announcement.
            await asyncio.sleep(0.3)

            assert dht.routing_table.get_peer_count() == 0

        finally:
            await dht.stop()
            task.cancel()

            await asyncio.gather(
                task,
                return_exceptions=True,
            )

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "announcement",
    [
        b"not-json",
        json.dumps(
            {"host": "127.0.0.1", "port": 9104}
        ).encode(),
    ],
)
def test_multicast_ignores_invalid_announcement(
    monkeypatch,
    announcement,
):
    """Malformed announcements must not crash multicast discovery."""

    dht = make_multicast_dht(104, 9104)

    async def fake_lookup(dht_instance, target_id):
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    async def run_test():
        task = asyncio.create_task(
            bootstrap_module.multicast_discovery(dht)
        )

        sender = socket.socket(
            socket.AF_INET,
            socket.SOCK_DGRAM,
        )

        try:
            loop = asyncio.get_running_loop()
            deadline = loop.time() + 5.0

            # Wait until the multicast socket is ready.
            while dht._multicast_socket is None:
                if loop.time() >= deadline:
                    raise AssertionError(
                        "Multicast socket did not become ready"
                    )
                await asyncio.sleep(0.01)

            # Send the test packet to the multicast group.
            sender.sendto(
                announcement,
                (
                    TEST_MULTICAST_GROUP,
                    TEST_MULTICAST_PORT,
                ),
            )

            # Wait until the invalid packet is processed.
            while not dht.log.warning.called:
                if loop.time() >= deadline:
                    raise AssertionError(
                        "Invalid multicast announcement was not processed"
                    )
                await asyncio.sleep(0.01)

            assert not task.done()
            assert dht.routing_table.get_peer_count() == 0

        finally:
            sender.close()
            await dht.stop()
            task.cancel()

            await asyncio.gather(
                task,
                return_exceptions=True,
            )

    asyncio.run(run_test())


def test_multicast_socket_closed_after_stop(monkeypatch):
    """Stopping DHT closes its multicast socket and clears the reference."""

    dht = make_multicast_dht(105, 9105)

    async def fake_lookup(dht_instance, target_id):
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    async def run_test():
        task = asyncio.create_task(
            bootstrap_module.multicast_discovery(dht)
        )

        try:
            loop = asyncio.get_running_loop()
            deadline = loop.time() + 5.0

            while dht._multicast_socket is None:
                if loop.time() >= deadline:
                    raise AssertionError(
                        "Multicast socket did not become ready"
                    )
                await asyncio.sleep(0.01)

            await dht.stop()

            assert dht._multicast_socket is None

        finally:
            await dht.stop()
            task.cancel()

            await asyncio.gather(
                task,
                return_exceptions=True,
            )

    asyncio.run(run_test())


# ---------------------------------------------------------
# PEER LIST TEST
# ---------------------------------------------------------

def test_peer_list_returns_peer_objects():
    """Peer list must expose node_id and address as object attributes."""

    dht = DHT()

    dht.peer_addresses[200] = ("127.0.0.1", 9001)

    peers = dht.peer_list()

    assert len(peers) == 1

    peer = peers[0]

    assert peer.node_id == node_id_to_hex(200)
    assert peer.address == ("127.0.0.1", 9001)


# ---------------------------------------------------------
# LATE SEED RETRY TEST
# ---------------------------------------------------------

def test_refresh_loop_retries_seed_when_seed_starts_late(monkeypatch):
    """A node should discover its seed when the seed starts later."""

    dht = make_dht()
    seed_ready = False

    async def fake_request(*args, **kwargs):
        if not seed_ready:
            raise ConnectionError("Seed is not running yet")

        return SimpleNamespace(
            sender_id=node_id_to_hex(200)
        )

    dht.node.request = fake_request

    async def fake_lookup(dht_instance, target_id):
        return []

    monkeypatch.setattr(
        bootstrap_module,
        "iterative_find_node",
        fake_lookup,
    )

    async def run_test():
        nonlocal seed_ready

        await bootstrap_module.bootstrap(dht)

        assert dht.routing_table.get_peer_count() == 0

        seed_ready = True

        sleep_calls = 0

        async def fake_sleep(interval):
            nonlocal sleep_calls

            assert interval == 2.0
            sleep_calls += 1

            if sleep_calls > 1:
                raise asyncio.CancelledError

        monkeypatch.setattr(
            bootstrap_module.asyncio,
            "sleep",
            fake_sleep,
        )

        try:
            await bootstrap_module.refresh_loop(dht)
        except asyncio.CancelledError:
            pass

        assert 200 in dht.routing_table.get_all_peers()
        assert dht.peer_addresses[200] == ("127.0.0.1", 9001)

    asyncio.run(run_test())
