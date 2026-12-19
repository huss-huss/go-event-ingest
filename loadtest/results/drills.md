| drill | failure | accepted (202) | in ClickHouse | missing | extra (from 503/timeouts) | p99 | 429/503 | zero loss |
|---|---|---|---|---|---|---|---|---|
| drill_broker | Redpanda stopped 20s | 1921500 | 2268129 | 0 | 346629 | 5098.3 ms | 7549 | PASS |
| drill_clickhouse | ClickHouse stopped 45s | 2700100 | 2700100 | 0 | 0 | 12.8 ms | 0 | PASS |
| drill_sink | sink frozen 45s | 2700100 | 2700100 | 0 | 0 | 15.7 ms | 0 | PASS |
| drill_noisy_acme | acme next to a noisy neighbour | 2700300 | 2700300 | 0 | 0 | 14.3 ms | 0 | PASS |
| drill_noisy_globex | globex flooding (429s expected) | 183900 | 183900 | 0 | 0 | 10.9 ms | 7162 | PASS |
