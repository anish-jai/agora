# Agora benchmarks

Apple M3, Dec 3, 2026. `go test ./agora -run '^$' -bench . -benchtime 20x`, test timers.

| Benchmark | Setup | Median (p50) | p99 |
|---|---|---|---|
| Read, 10 KB | 2-8 nodes, no loss | 0.05-0.11 ms | 0.05-0.13 ms |
| Read, 10 KB | 2-8 nodes, 1% loss | 0.04-0.15 ms | 0.05-0.26 ms |
| Read over real UDP | 3 / 5 / 8 nodes, localhost | 0.12 / 0.11 / 0.11 ms | 0.13 / 0.16 / 0.14 ms |
| Edit request | 3 nodes, 0% / 1% / 10% loss | 0.11 / 0.20 / 0.26 ms | 0.15 / 0.24 / 99.1 ms |
| Roster propagation | 2-8 nodes | 0.07-0.29 ms | 0.13-0.61 ms |
| Bandwidth, idle | 2 to 8 nodes | 710 to 4,949 bytes per heartbeat | |
| Bandwidth, one owner editing | 2 to 8 nodes | 1,277 to 5,534 bytes per heartbeat | |
| Owner failover | detection timer 400 / 800 / 1200 ms | 644 / 1,044 / 1,444 ms | 649 / 1,244 / 1,449 ms |
| Orchestrator failover | 3 / 5 / 7 nodes | 494 / 493 / 493 ms | 499 / 499 / 498 ms |
| Planned handover, 50 files | 3 / 5 / 7 nodes | 44 / 38 / 36 ms | 48 / 45 / 46 ms |

**Read**, median / p99 in ms:

| Nodes | 2 | 3 | 4 | 5 | 6 | 7 | 8 |
|---|---|---|---|---|---|---|---|
| No loss | 0.05 / 0.06 | 0.05 / 0.05 | 0.05 / 0.06 | 0.05 / 0.09 | 0.05 / 0.05 | 0.08 / 0.09 | 0.11 / 0.13 |
| 1% loss | 0.05 / 0.17 | 0.10 / 0.11 | 0.10 / 0.13 | 0.15 / 0.26 | 0.07 / 0.09 | 0.05 / 0.06 | 0.04 / 0.05 |

**Roster propagation**, median / p99 in ms:

| Nodes | 2 | 3 | 4 | 5 | 6 | 7 | 8 |
|---|---|---|---|---|---|---|---|
| | 0.08 / 0.14 | 0.26 / 0.60 | 0.07 / 0.13 | 0.09 / 0.19 | 0.13 / 0.35 | 0.22 / 0.61 | 0.29 / 0.44 |

**Bandwidth**, bytes per heartbeat for the whole room:

| Nodes | 2 | 3 | 4 | 5 | 6 | 7 | 8 |
|---|---|---|---|---|---|---|---|
| Idle | 710 | 1,423 | 2,119 | 2,834 | 3,543 | 4,242 | 4,949 |
| One owner editing every beat | 1,277 | 1,945 | 2,679 | 3,370 | 4,102 | 4,809 | 5,534 |

**Timers**:

| Timer | Test value | Default |
|---|---|---|
| Heartbeat | 50 ms | 1,000 ms |
| Dead | 400 ms | 3,000 ms |
| Reassign | 200 ms | 3,000 ms |
| Lease | 500 ms | 4,000 ms |
| Request timeout | 400 ms | 2,000 ms |
