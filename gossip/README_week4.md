# Week 4 – Router Testing and Validation (Member D)

## 1. Overview

In Week 4, the focus was on testing and validating the load-aware peer selection functionality in the MeshWeaver Gossip module.

The router uses CPU usage and available RAM information stored in the peer store to identify a suitable peer for task execution.

## 2. Objectives

- Validate load-aware peer selection.
- Verify that stale peer records are ignored.
- Test peer selection using `PeerLoadStore`.
- Handle invalid resource information safely.
- Verify router behaviour when no eligible peers are available.

## 3. Implementation

### 3.1 Load-aware peer selection

The router selects a suitable peer based on the following rules:

1. Ignore stale or invalid peer records.
2. Select the peer with the lowest CPU usage.
3. If CPU usage is equal, select the peer with the highest free RAM.
4. Return no eligible peer if no valid fresh peer is available.

### 3.2 Peer store integration

The `select_best_peer_from_store()` function retrieves fresh peer records from `PeerLoadStore` and passes them for peer selection.

It uses the fresh peer records rather than selecting from stale or outdated information.

### 3.3 Stale record handling

The router checks whether peer load information is stale before considering a peer.

The `is_stale` property of `PeerLoad` helps determine whether the stored peer information is still valid.

## 4. Test Cases

The Week 4 router tests cover:

- Selecting the peer with the lowest CPU usage.
- Selecting the peer with the highest free RAM when CPU usage is equal.
- Ignoring stale peer records.
- Handling invalid CPU and RAM values.
- Handling an empty peer list.
- Handling an empty peer store.
- Selecting a peer using `PeerLoadStore`.
- Handling stale `PeerLoad` records.

## 5. Testing Results

The router and peer-store checks were tested successfully.

The team lead also tested the Member D branch after merging it with the main branch and confirmed that all tests passed.

## 6. Files Involved

- `meshweaver/gossip/router.py` – Load-aware peer selection logic.
- `meshweaver/gossip/peer_store.py` – Stores peer load information and handles stale records.
- `tests/gossip/` – Contains Gossip module unit tests, including router tests.



Week 4 improved the reliability of load-aware peer selection by validating fresh peer information, handling invalid records, and testing different routing scenarios.

The team lead reviewed the implementation and confirmed that the Member D branch passed testing after integration with the main branch.
