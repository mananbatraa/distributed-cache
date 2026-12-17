Machine: 4 CPUs, Linux 6.18.44-fc-v2771; Redis v=7.0.15; go1.26.0
Requests: 200000 per test, 50 clients, 64-byte values, random keys from 100k

| Target | Test | Requests/s | p50 ms | p99 ms |
|---|---|---:|---:|---:|
| Redis, pipeline 1 | SET | 113960 | 0.239 | 0.543 |
| Redis, pipeline 1 | GET | 118554 | 0.231 | 0.551 |
| Redis, pipeline 1 | INCR | 110803 | 0.239 | 0.543 |
| Redis, pipeline 1 | MSET (10 keys) | 59613 | 0.775 | 1.231 |
| dcache, pipeline 1 | SET | 117509 | 0.231 | 0.663 |
| dcache, pipeline 1 | GET | 122624 | 0.223 | 0.543 |
| dcache, pipeline 1 | INCR | 115540 | 0.231 | 0.727 |
| dcache, pipeline 1 | MSET (10 keys) | 87796 | 0.327 | 3.959 |
| Redis, pipeline 16 | SET | 564972 | 1.319 | 2.367 |
| Redis, pipeline 16 | GET | 657895 | 1.151 | 1.495 |
| Redis, pipeline 16 | INCR | 772201 | 0.951 | 1.407 |
| Redis, pipeline 16 | MSET (10 keys) | 84998 | 9.239 | 11.935 |
| dcache, pipeline 16 | SET | 754717 | 0.751 | 5.895 |
| dcache, pipeline 16 | GET | 980392 | 0.655 | 3.631 |
| dcache, pipeline 16 | INCR | 800000 | 0.815 | 5.943 |
| dcache, pipeline 16 | MSET (10 keys) | 170648 | 3.847 | 18.063 |
| Redis Cluster x3, pipeline 1 | SET | 199402 | 0.095 | 0.471 |
| Redis Cluster x3, pipeline 1 | GET | 266312 | 0.087 | 0.175 |
| Redis Cluster x3, pipeline 1 | INCR | 266312 | 0.087 | 0.215 |
| Redis Cluster x3, pipeline 1 | MSET (10 keys) | 133244 | 0.271 | 0.631 |
| dcache cluster x3, pipeline 1 | SET | 199402 | 0.103 | 1.175 |
| dcache cluster x3, pipeline 1 | GET | 199601 | 0.095 | 1.159 |
| dcache cluster x3, pipeline 1 | INCR | 159617 | 0.119 | 1.655 |
| dcache cluster x3, pipeline 1 | MSET (10 keys) | 88692 | 0.303 | 4.191 |
| Redis Cluster x3, pipeline 16 | SET | 796813 | 0.479 | 0.991 |
| Redis Cluster x3, pipeline 16 | GET | 800000 | 0.383 | 1.215 |
| Redis Cluster x3, pipeline 16 | INCR | 796813 | 0.335 | 0.967 |
| Redis Cluster x3, pipeline 16 | MSET (10 keys) | 199402 | 2.807 | 5.311 |
| dcache cluster x3, pipeline 16 | SET | 796813 | 0.439 | 7.511 |
| dcache cluster x3, pipeline 16 | GET | 796813 | 0.399 | 4.703 |
| dcache cluster x3, pipeline 16 | INCR | 800000 | 0.431 | 5.727 |
| dcache cluster x3, pipeline 16 | MSET (10 keys) | 159744 | 2.839 | 20.047 |
