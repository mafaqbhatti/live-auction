| scenario | clients | lock mode | ops/s (median) | accepted/s | p50 ms | p95 ms | throughput vs global | audit replay | errors |
|---|---:|---|---:|---:|---:|---:|---:|---|---:|
| crit0ms | 10 | global | 1714 | 502 | 5.51 | 9.05 | 1.00x | 5/5 PASS | 0 |
| crit0ms | 10 | item | 1763 | 501 | 5.22 | 8.86 | 1.03x | 5/5 PASS | 0 |
| crit0ms | 50 | global | 1014 | 167 | 34.22 | 116.10 | 1.00x | 5/5 PASS | 0 |
| crit0ms | 50 | item | 1065 | 184 | 33.58 | 116.04 | 1.05x | 5/5 PASS | 0 |
| crit0ms | 100 | global | 1001 | 129 | 71.74 | 266.34 | 1.00x | 5/5 PASS | 0 |
| crit0ms | 100 | item | 1033 | 137 | 68.09 | 241.52 | 1.03x | 5/5 PASS | 0 |
| crit0ms | 200 | global | 530 | 48 | 301.41 | 638.00 | 1.00x | 5/5 PASS | 0 |
| crit0ms | 200 | item | 529 | 82 | 81.67 | 2088.48 | 1.00x | 5/5 PASS | 0 |
| crit1ms | 10 | global | 871 | 254 | 10.29 | 18.55 | 1.00x | 5/5 PASS | 0 |
| crit1ms | 10 | item | 1040 | 300 | 8.56 | 17.47 | 1.19x | 5/5 PASS | 0 |
| crit1ms | 50 | global | 702 | 114 | 56.01 | 117.14 | 1.00x | 5/5 PASS | 0 |
| crit1ms | 50 | item | 1038 | 183 | 35.18 | 116.18 | 1.48x | 5/5 PASS | 0 |
| crit1ms | 100 | global | 577 | 70 | 137.83 | 276.98 | 1.00x | 5/5 PASS | 0 |
| crit1ms | 100 | item | 729 | 100 | 94.64 | 409.02 | 1.26x | 5/5 PASS | 0 |
| crit1ms | 200 | global | 471 | 41 | 397.49 | 682.64 | 1.00x | 5/5 PASS | 0 |
| crit1ms | 200 | item | 523 | 54 | 257.56 | 1028.25 | 1.11x | 5/5 PASS | 0 |
