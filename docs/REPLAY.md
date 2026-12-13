# Trace replay results

Trace: `data/01a_trace.csv`. Seed 42. Times in minutes. Simulated end 2025-03-09T19:13:23.026994Z.

## Data problems found and what the replay did

- 494 rows; 15 had non-UTC offsets (converted to UTC).
- 15 rows were earlier than the row before them (sorted).
- 14 duplicate rows (same moment and fields, even if written with another time-zone offset) dropped by the idempotency key.
- 2 rows rejected: line 88 (nlp): gpus must be one of (1, 2, 4, 8); line 393 (nlp): gpus must be one of (1, 2, 4, 8)

## Chosen policy: fair share, idle timeout 10 min

Wait time (minutes from submit to start):

| team | jobs | p50 | p90 | p95 | p99 | max |
|---|---|---|---|---|---|---|
| forecast | 63 | 0.0 | 6.7 | 7.3 | 12.0 | 12.0 |
| nlp | 80 | 4.6 | 6.7 | 7.8 | 21.6 | 21.6 |
| platform | 24 | 0.0 | 7.3 | 11.8 | 12.8 | 12.8 |
| speech | 56 | 5.7 | 7.7 | 23.8 | 37.8 | 37.8 |
| vision | 255 | 19.6 | 69.8 | 74.3 | 87.1 | 88.4 |
| (all) | 478 | 5.8 | 64.4 | 70.1 | 82.0 | 88.4 |
| (priority high) | 79 | 4.4 | 6.7 | 7.8 | 8.0 | 8.0 |
| (priority low) | 87 | 1.1 | 7.6 | 19.6 | 81.3 | 81.3 |
| (priority normal) | 312 | 7.2 | 68.1 | 71.5 | 84.0 | 88.4 |

Cost per team (whole week):

| team | GPU-hours | used | stranded | idle | startup | failed | minimum | total | efficiency |
|---|---|---|---|---|---|---|---|---|---|
| forecast | 166.8 | 180.19 | 212.86 | 12.62 | 6.74 | 1.12 | 0.00 | 413.53 | 0.44 |
| nlp | 365.6 | 390.72 | 210.95 | 45.11 | 25.69 | 2.12 | 0.00 | 674.59 | 0.58 |
| platform | 192.8 | 209.99 | 365.12 | 5.67 | 3.10 | 0.00 | 0.00 | 583.89 | 0.36 |
| speech | 985.6 | 1048.12 | 44.20 | 59.90 | 33.98 | 0.00 | 0.00 | 1186.20 | 0.88 |
| vision | 381.4 | 413.44 | 257.42 | 39.39 | 22.00 | 2.25 | 0.00 | 734.50 | 0.56 |

Provider bill: **3592.71**. Launches 163, never-ready launches 4, CapacityUnavailable errors 11, nodes drained to free a slot 1.

## Comparison

| run | p50 all | p90 all | p99 all | worst team p90 | total cost | idle cost |
|---|---|---|---|---|---|---|
| fair, idle 10 min | 5.8 | 64.4 | 82.0 | vision 69.8 | 3592.71 | 162.69 |
| fifo, idle 10 min | 5.7 | 63.6 | 82.2 | vision 69.3 | 3601.89 | 159.52 |
| priority, idle 10 min | 5.8 | 64.4 | 82.0 | vision 69.8 | 3591.42 | 162.69 |
| fair, idle 2 min | 5.9 | 69.9 | 97.3 | vision 88.0 | 3342.88 | 33.49 |
| fair, idle 30 min | 4.9 | 75.7 | 100.2 | vision 89.3 | 3863.05 | 436.29 |

### Wait time per team, fifo policy

| team | jobs | p50 | p90 | p95 | p99 | max |
|---|---|---|---|---|---|---|
| forecast | 63 | 0.0 | 6.1 | 6.8 | 12.0 | 12.0 |
| nlp | 80 | 4.6 | 7.5 | 7.9 | 33.2 | 33.2 |
| platform | 24 | 0.0 | 12.5 | 13.5 | 19.6 | 19.6 |
| speech | 56 | 5.6 | 7.8 | 7.9 | 49.9 | 49.9 |
| vision | 255 | 9.0 | 69.3 | 73.6 | 87.1 | 87.9 |
| (all) | 478 | 5.7 | 63.6 | 69.5 | 82.2 | 87.9 |
| (priority high) | 79 | 4.4 | 7.3 | 7.9 | 33.2 | 33.2 |
| (priority low) | 87 | 2.7 | 7.8 | 7.9 | 80.2 | 80.2 |
| (priority normal) | 312 | 6.9 | 67.5 | 71.6 | 83.0 | 87.9 |

### Wait time per team, priority policy

| team | jobs | p50 | p90 | p95 | p99 | max |
|---|---|---|---|---|---|---|
| forecast | 63 | 0.0 | 6.7 | 7.3 | 12.0 | 12.0 |
| nlp | 80 | 4.6 | 6.7 | 7.8 | 21.6 | 21.6 |
| platform | 24 | 0.0 | 7.3 | 11.8 | 12.8 | 12.8 |
| speech | 56 | 5.7 | 7.7 | 23.8 | 37.8 | 37.8 |
| vision | 255 | 19.6 | 69.8 | 74.3 | 87.1 | 88.4 |
| (all) | 478 | 5.8 | 64.4 | 70.1 | 82.0 | 88.4 |
| (priority high) | 79 | 4.4 | 6.7 | 7.8 | 8.0 | 8.0 |
| (priority low) | 87 | 1.1 | 7.6 | 19.6 | 81.4 | 81.4 |
| (priority normal) | 312 | 7.2 | 68.1 | 71.5 | 84.0 | 88.4 |
