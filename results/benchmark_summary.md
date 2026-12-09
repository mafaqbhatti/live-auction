| scenario | clients | lock mode | ops/s (median) | accepted/s | p50 ms | p95 ms | throughput vs global | audit replay | errors |
|---|---:|---|---:|---:|---:|---:|---:|---|---:|
| crit0ms | 10 | global | 1703 | 531 | 5.48 | 9.76 | 1.00x | 5/5 PASS | 0 |
| crit0ms | 10 | item | 1719 | 520 | 5.42 | 8.78 | 1.01x | 5/5 PASS | 0 |
| crit0ms | 50 | global | 1029 | 175 | 35.24 | 122.29 | 1.00x | 5/5 PASS | 0 |
| crit0ms | 50 | item | 1504 | 248 | 29.05 | 60.30 | 1.46x | 5/5 PASS | 0 |
| crit0ms | 100 | global | 1017 | 133 | 69.29 | 235.32 | 1.00x | 5/5 PASS | 0 |
| crit0ms | 100 | item | 992 | 130 | 61.67 | 239.53 | 0.98x | 5/5 PASS | 0 |
| crit0ms | 200 | global | 571 | 52 | 258.43 | 637.82 | 1.00x | 5/5 PASS | 0 |
| crit0ms | 200 | item | 612 | 82 | 92.38 | 1374.41 | 1.07x | 5/5 PASS | 0 |
| crit1ms | 10 | global | 999 | 291 | 9.64 | 14.39 | 1.00x | 5/5 PASS | 0 |
| crit1ms | 10 | item | 1665 | 470 | 5.38 | 10.24 | 1.67x | 5/5 PASS | 0 |
| crit1ms | 50 | global | 832 | 134 | 48.46 | 112.47 | 1.00x | 5/5 PASS | 0 |
| crit1ms | 50 | item | 946 | 166 | 36.31 | 138.08 | 1.14x | 5/5 PASS | 0 |
| crit1ms | 100 | global | 607 | 76 | 125.73 | 259.09 | 1.00x | 5/5 PASS | 0 |
| crit1ms | 100 | item | 803 | 110 | 85.72 | 334.45 | 1.32x | 5/5 PASS | 0 |
| crit1ms | 200 | global | 555 | 49 | 264.51 | 604.64 | 1.00x | 5/5 PASS | 0 |
| crit1ms | 200 | item | 564 | 57 | 265.61 | 955.18 | 1.02x | 5/5 PASS | 0 |
