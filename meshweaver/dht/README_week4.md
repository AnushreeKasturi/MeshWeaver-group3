# Week 4 – Network Testing and Performance Evaluation

## Overview
Week 4 focused on testing the MeshWeaver Distributed Hash Table (DHT) with multiple nodes, measuring peer discovery performance, and exposing peer information for the dashboard.

## Objectives
- Test the network with 10 to 20 nodes.
- Verify peer discovery when nodes join the network.
- Test network behaviour when nodes leave or become unavailable.
- Measure the time required for peer discovery.
- Expose the peer list for dashboard integration.

## Implementation
The following improvements and tests were completed:

1. Added Week 4 network testing.
2. Tested peer discovery in 10-node and 20-node networks.
3. Measured discovery time using automated tests.
4. Tested node joining and leaving scenarios.
5. Verified peer information maintained by the DHT.
6. Exposed peer information through the `peer_list()` method.
7. Added and verified GitHub Actions workflow for automated testing.

## Performance Results

| Network Size | Discovery Time |
|---|---:|
| 10 nodes | 0.104 seconds |
| 20 nodes | 0.114 seconds |

The results show that peer discovery completed successfully in both network configurations.

## Testing

Run the complete test suite using:

```bash
python -m pytest -s tests -q
```

### Test Results
- Total tests passed: 254
- Execution time: 34.65 seconds
- GitHub Actions workflow: Passed

## Dashboard Integration
The DHT exposes peer information using the `peer_list()` method. This allows the dashboard to display available network peers and their information.

## Outcome
Week 4 successfully validated peer discovery in 10-node and 20-node networks, measured discovery performance, and prepared peer information for dashboard integration.
