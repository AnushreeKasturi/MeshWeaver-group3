# MeshWeaver – Week 3 (Member C: DHT)

## Overview
Week 3 focuses on improving the reliability of the Distributed Hash Table (DHT) by refreshing idle buckets, detecting and removing dead peers, and storing task records in the DHT.

## Work Completed

- **Dead Peer Detection:** Added periodic PING checks to identify inactive peers and remove peers after 3 consecutive failed responses.
- **Peer Removal Logging:** Logged peer departure events when a peer is removed due to no response.
- **Idle Bucket Refresh:** Implemented idle bucket detection and refresh using iterative node lookup.
- **Task Record Storage:** Added methods to store and retrieve task records using task ID, assigned node, and status.
- **Task Status Updates:** Implemented task status updates for stored task records.
- **Testing:** Added unit and integration tests for peer removal, idle bucket refresh, and task record storage and retrieval.

## Task Record Structure

Each task record stores:

- Task ID
- Assigned node
- Task status

Supported task statuses include pending, assigned, running, done, failed, and re-routed.

## Testing

Tests were added to verify peer health checks, dead peer removal, idle bucket refresh, task record storage, retrieval, and status updates.

## Outcome

The DHT is improved with peer health monitoring, routing table maintenance, and task record storage, helping MeshWeaver maintain better reliability and task information availability in a distributed network.

## Technologies Used

- Python
- Asyncio
- Kademlia DHT
- Pytest
- UDP Networking
