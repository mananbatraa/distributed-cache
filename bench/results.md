Machine: 4 CPUs, Linux 6.18.44-fc-v2771; Redis v=7.0.15; go1.26.0
Requests: 200000 per test, 50 clients, 64-byte values, random keys from 100k

| Target | Test | Requests/s | p50 ms | p99 ms |
|---|---|---:|---:|---:|
| Redis, pipeline 1 | SET | 147493 | 0.167 | 0.367 |
| Redis, pipeline 1 | GET | 159363 | 0.159 | 0.271 |
| Redis, pipeline 1 | INCR | 124766 | 0.207 | 0.415 |
| Redis, pipeline 1 | MSET (10 keys) | 69517 | 0.647 | 1.487 |
| dcache, pipeline 1 | SET | 131666 | 0.207 | 0.575 |
| dcache, pipeline 1 | GET | 118835 | 0.239 | 1.263 |
| dcache, pipeline 1 | INCR | 126103 | 0.215 | 0.551 |
| dcache, pipeline 1 | MSET (10 keys) | 91785 | 0.263 | 4.263 |
| Redis, pipeline 16 | SET | 709220 | 1.047 | 1.615 |
| Redis, pipeline 16 | GET | 809717 | 0.863 | 1.943 |
| Redis, pipeline 16 | INCR | 1005025 | 0.711 | 1.239 |
| Redis, pipeline 16 | MSET (10 keys) | 136799 | 5.951 | 7.455 |
| dcache, pipeline 16 | SET | 975610 | 0.631 | 4.727 |
| dcache, pipeline 16 | GET | 1041667 | 0.519 | 5.207 |
| dcache, pipeline 16 | INCR | 909091 | 0.671 | 5.751 |
| dcache, pipeline 16 | MSET (10 keys) | 215054 | 2.463 | 19.487 |
| Redis Cluster x3, pipeline 1 | SET | 266312 | 0.095 | 0.255 |
| Redis Cluster x3, pipeline 1 | GET | 199203 | 0.135 | 0.503 |
| Redis Cluster x3, pipeline 1 | INCR | 266312 | 0.103 | 0.383 |
| Redis Cluster x3, pipeline 1 | MSET (10 keys) | 133156 | 0.295 | 0.671 |
| dcache cluster x3, pipeline 1 | SET | 159872 | 0.127 | 1.711 |
| dcache cluster x3, pipeline 1 | GET | 199203 | 0.119 | 1.439 |
| dcache cluster x3, pipeline 1 | INCR | 132714 | 0.119 | 3.495 |
| dcache cluster x3, pipeline 1 | MSET (10 keys) | 99701 | 0.263 | 4.303 |
| Redis Cluster x3, pipeline 16 | SET | 793651 | 0.399 | 1.751 |
| Redis Cluster x3, pipeline 16 | GET | 800000 | 0.327 | 0.983 |
| Redis Cluster x3, pipeline 16 | INCR | 793651 | 0.287 | 1.455 |
| Redis Cluster x3, pipeline 16 | MSET (10 keys) | 265604 | 1.999 | 3.655 |
| dcache cluster x3, pipeline 16 | SET | 796813 | 0.519 | 7.887 |
| dcache cluster x3, pipeline 16 | GET | 796813 | 0.415 | 5.791 |
| dcache cluster x3, pipeline 16 | INCR | 800000 | 0.463 | 5.935 |
| dcache cluster x3, pipeline 16 | MSET (10 keys) | 113636 | 4.495 | 34.815 |
