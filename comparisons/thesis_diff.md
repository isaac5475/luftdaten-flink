# Current chapter vs comparisons/data

Chapter values were copied from the text pasted on 2026-11-17 (`thesis_diff.py` lists every claim checked). *current* = the single phase definition now used everywhere: generator schedule, records assigned by datagenTimestamp, **t = 0 at the run's first generated record**. *old anchor* = the same schedule with t = 0 at production_start_epoch (4-6 s late; used until 2026-11-18). *Kafka* = the Kafka-measured burst windows. **method switch**: matches a reference variant only, must be updated. **rounding**: off by one in the last printed digit. **DIFFERS**: matches none.

66 of 171 checked claims match the current values; the 105 below do not.

## DIFFERS (28)

| section | claim | chapter | current | old anchor | Kafka |
|---|---|---|---|---|---|
| F-Static Q1 | backlog recovery burst 1 / burst 2 (s) | 22 / 5 | 23 / 0 | 18 / 1 | 23 / 5 |
| F-Static Q2 | avg recovery Q2 / Q1 (s) | 3.9 / 13.8 | 3.8 / 11.7 | 1.8 / 9.4 | 3.8 / 13.8 |
| F-Static conclusion | recovery range after a burst, excl. Q3 (s) | 5-12 | 0-23 | 1-18 | 2-23 |
| F-Static conclusion | mean engine CPU range (cores) | 1.32-2.1 | 1.35-2.13 | (same) | (same) |
| F-Static summary table | Q1 backlog recovery b1 / b2 (s) | 22 / 5 | 23 / 0 | 18 / 1 | 23 / 5 |
| F-Static summary table | Q2 backlog recovery b1 / b2 (s) | 6 / 7 | 5 / 2 | 1 / 3 | 6 / 2 |
| F-Static summary table | Q5 backlog recovery b1 / b2 (s) | 8 / 12 | 3 / 1 | 4 / 2 | 3 / 2 |
| F-Auto intro | rescale duration range (s) | 57-104 | 73-104 (during load; 57-104 incl. post-load) | (same) | (same) |
| F-Auto Q1 | no-sink-output duration / end (s) | 71 / 126 | 71 / 131 | (same) | (same) |
| F-Auto Q1 | burst 1 ended at (s) | 85 | 90 | 96 | 91 |
| F-Auto Q3 table | restart / no sink output starting ~54 s | 54-142 / 55-133 | 58-146 / 60-138 | (same) | (same) |
| F-Auto Q3 table | restart / no sink output starting ~234 s | 234-323 / 235-315 | 238-327 / 239-320 | (same) | (same) |
| F-Auto Q3 table | restart / no sink output starting ~385 s | 385-476 / 385-458 | 389-480 / 390-463 | (same) | (same) |
| F-Auto Q3 table | restart / no sink output starting ~568 s | 568-672 / 569-660 | 572-676 / 573-665 | (same) | (same) |
| F-Auto Q3 table | last restart | 765- (open at run end) | 769-829 (end from the REST poller's first RUNNING) | (same) | (same) |
| F-Auto Q4 | baseline input rate / burst vs baseline | 51,000 rec/s / 3x | 21,618 rec/s / 5.4x (51k is the period MEAN 50,442/s; burst 117,697/s = 2.3x mean) | (same) | (same) |
| F-Auto Q5 | burst 1 p50 / change vs F-Static (%) | 1,430 / -26 | 2,881 / -44 | 2,855 / -33 | 1,430 / -21 |
| F-Auto Q5 | backlog b1 peak (k) / recovery (s) | 121 / 12 | 121 / 2 | 121 / 4 | 121 / 1 |
| F-Auto Q5 | F-Static Q5 b1 backlog (k) / recovery (s) | 672 / 8 | 672 / 3 | 672 / 4 | (same) |
| F-Auto Q5 | b2 backlog (M) / recovery (s) / x slower than F-Static b2 | 9.79 / 95 / 8 | 9.79 / 94 / 80 | 9.79 / 91 / 54 | 9.79 / 95 / 61 |
| F-Auto conclusion | outage duration (s) | 65-90 | restart 73-104; no sink output 63-92 | (same) | (same) |
| NES-Single Q2 | memory mean / peak (MiB) (text and table) | 957 / 1,032 | NA: worker started warm (the table caption itself says not attributable) | (same) | (same) |
| NES-Single Q2 | CPU mean vs NES-Single Q1 (%) | +22 | +1 | (same) | (same) |
| NES-Single Q3 | output tuples, 'same as F-Static' | 26,479,787 | 26,508,778 (+28,991, see output_counts.md) | (same) | (same) |
| NES-Single conclusion | F-Static steady p50, stateless queries (ms) | 20-30 | 28-37 | 28-40 | 28-38 |
| NES-Single conclusion | burst p95 / steady p95, Q4-Q5 (x) | 1.2-1.5 | 1.0-1.7 | 1.0-1.3 | 1.0-1.5 |
| NES-Dist Q3 table | NES-Dist burst1 p50 / p95 | 6 / 1,207 | 7 / 1,357 | (same) | (same) |
| NES-Dist Q3 table | NES-Dist burst2 p50 / p95 | 3 / 218 | 3 / 187 | (same) | (same) |

## rounding (12)

| section | claim | chapter | current | old anchor | Kafka |
|---|---|---|---|---|---|
| F-Static summary table | Q4 backlog recovery b1 / b2 (s) | 6 / 9 | 7 / 10 | 2 / 5 | 7 / 9 |
| F-Auto Q4 | no sink output during restart 1 / restart 2 (s) | 66 / 67 | 66 / 66 | (same) | (same) |
| NES-Single table | Q2 overall mean | 52.3 | 52.4 | (same) | (same) |
| NES-Single Q1 | overall mean in the text | 47 | 48 | (same) | (same) |
| NES-Single conclusion | burst p95 / steady p95, Q1-Q2 (x) | 6-9 | 5.6-9.8 | 4.5-10.9 | 3.8-8.9 |
| NES-Dist Q1 table | NES-Dist burst1 p50 / p95 | 2 / 5 | 2 / 6 | (same) | (same) |
| NES-Dist Q2 table | NES-Single mean | 52.3 | 52.4 | (same) | (same) |
| NES-Dist Q2 table | NES-Dist burst2 p50 / p95 | 2 / 4 | 2 / 3 | (same) | (same) |
| NES-Dist Q3 table | NES-Single mean | 404.3 | 404.4 | (same) | (same) |
| NES-Dist Q3 table | NES-Dist baseline p50 / p95 | 6 / 10 | 6 / 9 | (same) | (same) |
| NES-Dist Q4 table | NES-Dist burst2 p50 / p95 | 2 / 5 | 2 / 4 | (same) | (same) |
| NES-Dist Q5 table | NES-Dist burst1 p50 / p95 | 2 / 5 | 2 / 4 | (same) | (same) |

## method switch (65)

| section | claim | chapter | current | old anchor | Kafka |
|---|---|---|---|---|---|
| F-Static Q1 | burst 1 p50 / p95 | 13,942 / 24,967 | 13,726 / 24,941 | 14,181 / 25,021 | 13,942 / 24,967 |
| F-Static Q1 | burst 2 p50 / p95 | 1,265 / 6,558 | 1,257 / 6,558 | 1,248 / 6,566 | 1,265 / 6,558 |
| F-Static Q1 | steady share of output records (%) | 39.1 | 39.26 | 37.62 | 39.09 |
| F-Static Q1 | steady p50 / p95 | 28 / 103 | 28 / 104 | 28 / 100 | 28 / 103 |
| F-Static Q2 | burst 1 p50 / p95 | 380 / 2,382 | 607 / 4,560 | 515 / 4,577 | 380 / 2,382 |
| F-Static Q2 | burst 2 p50 / p95 | 320 / 1,972 | 314 / 1,965 | 292 / 1,987 | 320 / 1,972 |
| F-Static Q2 | steady share of output tuples (%) | 29.7 | 29.21 | 31.01 | 29.72 |
| F-Static Q2 | steady p50 / p95 | 38 / 103 | 37 / 97 | 40 / 303 | 38 / 103 |
| F-Static Q3 | steady p50 / p95 (30 s settle) | 453 / 42,569 | 444 / 42,695 | 467 / 39,238 | 453 / 42,569 |
| F-Static Q3 | burst 1 / burst 2 p50 | 51,532 / 41,947 | 46,652 / 41,742 | 48,472 / 43,706 | 51,532 / 41,947 |
| F-Static Q3 | burst 1 / burst 2 p95 | 71,629 / 64,204 | 71,063 / 64,435 | 71,489 / 64,564 | 71,629 / 64,204 |
| F-Static Q3 | tuples burst 2 / burst 1 (M) | 8.94 / 7.78 | 9.18 / 9.49 | 8.68 / 8.95 | 8.94 / 7.78 |
| F-Static Q3 | backlog recovery burst 1 / burst 2 / avg (s) | 88 / 84 / 86 | 89 / 83 / 86 | 84 / 79 / 81 | 88 / 84 / 86 |
| F-Static Q4/Q5 table | Q4 burst1 p50 / p95 | 606 / 6,166 | 1,284 / 9,202 | 883 / 9,188 | 606 / 6,166 |
| F-Static Q4/Q5 table | Q4 steady p50 / p95 | 391 / 590 | 390 / 589 | 391 / 590 | 391 / 590 |
| F-Static Q4/Q5 table | Q5 burst1 p50 / p95 | 1,806 / 14,066 | 5,176 / 14,055 | 4,253 / 14,035 | 1,806 / 14,066 |
| F-Static Q4/Q5 table | Q5 steady p50 / p95 | 389 / 582 | 389 / 581 | 389 / 594 | 389 / 582 |
| F-Static Q4/Q5 table | Q5/Q4 burst 1 p50 / p95 ratio | 2.98 / 2.28 | 4.03 / 1.53 | 4.82 / 1.53 | 2.98 / 2.28 |
| F-Static Q4/Q5 | recovery Q5 b1 / b2; Q4 b1 / b2 (s) | 3 / 2; 7 / 9 | 3 / 1; 7 / 10 | 4 / 2; 2 / 5 | 3 / 2; 7 / 9 |
| F-Static summary table | Q3 backlog recovery b1 / b2 (s) | 88 / 84 | 89 / 83 | 84 / 79 | 88 / 84 |
| F-Auto Q1 | burst 2 p50 / p95 | 59 / 323 | 59 / 322 | 59 / 299 | 59 / 323 |
| F-Auto Q1 | burst 1 p50 (s) | 86 | 81 | 84 | 86 |
| F-Auto Q2 | burst 1 p95 | 93,400 | 93,200 | (same) | 93,400 |
| F-Auto Q2 | burst 2 p50 / p95 | 117 / 428 | 117 / 422 | 114 / 459 | 117 / 428 |
| F-Auto Q3 | burst 1 p50 / p95 | 124,284 / 127,916 | 122,336 / 127,776 | 122,641 / 127,792 | 124,284 / 127,916 |
| F-Auto Q3 | burst 2 p50 / p95 | 206,097 / 369,656 | 205,279 / 369,621 | 206,758 / 370,875 | 206,097 / 369,656 |
| F-Auto Q4 | burst 1 p50 / p95 | 752 / 91,446 | 2,526 / 91,321 | 1,337 / 91,348 | 752 / 91,446 |
| F-Auto Q4 | restart 2 starts after burst 2 begins (s) | 15 | 17 | 13 | 15 |
| F-Auto Q4 | burst 2 p50 / p95 | 70,883 / 80,600 | 70,850 / 80,595 | 70,830 / 80,594 | 70,883 / 80,600 |
| F-Auto Q5 | restart 1 starts after burst 1 ends (s) | 14 | 15 | 11 | 14 |
| F-Auto Q5 | burst 1 p95 / x vs F-Static | 98,374 / 7 | 98,348 / 7 | 98,325 / 7 | 98,374 / 7 |
| F-Auto Q5 | restart 2 starts after burst 2 begins (s) | 18 | 20 | 16 | 18 |
| F-Auto Q5 | burst 2 p50 (x vs F-Static) / p95 (x) | 89,517 (171) / 95,762 (35) | 89,504 (171) / 95,760 (35) | 89,529 (173) / 95,763 (35) | 89,517 (171) / 95,762 (35) |
| F-Auto Q5 | steady p50 / p95 | 484 / 67,608 | 486 / 69,031 | 470 / 64,881 | 484 / 67,608 |
| NES-Single table | Q1 burst1 p50 / p95 | 15 / 276 | 15 / 498 | 15 / 327 | 15 / 276 |
| NES-Single table | Q1 burst2 p50 / p95 | 14 / 408 | 14 / 403 | 14 / 407 | 14 / 408 |
| NES-Single table | Q2 burst1 p50 / p95 | 15 / 474 | 15 / 568 | 15 / 471 | 15 / 474 |
| NES-Single table | Q2 burst2 p50 / p95 | 15 / 510 | 15 / 505 | 15 / 535 | 15 / 510 |
| NES-Single table | Q2 steady p50 / p95 | 8 / 57 | 8 / 58 | 8 / 49 | 8 / 57 |
| NES-Single table | Q3 burst1 p50 / p95 | 352 / 1,433 | 374 / 1,380 | 353 / 1,421 | 352 / 1,433 |
| NES-Single table | Q3 burst2 p50 / p95 | 303 / 1,215 | 302 / 1,199 | 303 / 1,253 | 303 / 1,215 |
| NES-Single table | Q3 steady p50 / p95 | 224 / 418 | 221 / 419 | 230 / 423 | 224 / 418 |
| NES-Single table | Q4 burst1 p50 / p95 | 206 / 506 | 214 / 686 | 207 / 502 | 206 / 506 |
| NES-Single table | Q4 burst2 p50 / p95 | 208 / 414 | 207 / 411 | 207 / 416 | 208 / 414 |
| NES-Single table | Q4 steady p50 / p95 | 203 / 406 | 203 / 405 | 204 / 409 | 203 / 406 |
| NES-Single table | Q5 burst1 p50 / p95 | 203 / 576 | 202 / 568 | 200 / 530 | 203 / 576 |
| NES-Single table | Q5 steady p50 / p95 | 200 / 390 | 201 / 392 | 200 / 395 | 200 / 390 |
| NES-Single Q1 | burst 1 / burst 2 / steady mean | 51 / 61 / 17 | 74 / 61 / 17 | 56 / 61 / 17 | 51 / 61 / 17 |
| NES-Single Q2 | burst 1 / burst 2 / steady mean | 71 / 66 / 15 | 77 / 65 / 15 | 70 / 68 / 15 | 71 / 66 / 15 |
| NES-Single Q4/Q5 | burst p95 range (ms) | 414-576 | 411-686 | 416-530 | 414-576 |
| NES-Dist Q1 table | NES-Single burst1 p50 / p95 | 15 / 327 | 15 / 498 | 15 / 327 | 15 / 276 |
| NES-Dist Q1 table | NES-Single burst2 p50 / p95 | 14 / 407 | 14 / 403 | 14 / 407 | 14 / 408 |
| NES-Dist Q1 table | NES-Single baseline p50 / p95 | 8 / 70 | 8 / 84 | 8 / 70 | (same) |
| NES-Dist Q2 table | NES-Single burst1 p50 / p95 | 15 / 471 | 15 / 568 | 15 / 471 | 15 / 474 |
| NES-Dist Q2 table | NES-Single burst2 p50 / p95 | 15 / 535 | 15 / 505 | 15 / 535 | 15 / 510 |
| NES-Dist Q2 table | NES-Single baseline p50 / p95 | 8 / 53 | 8 / 59 | 8 / 53 | (same) |
| NES-Dist Q3 table | NES-Single burst1 p50 / p95 | 353 / 1,421 | 374 / 1,380 | 353 / 1,421 | 352 / 1,433 |
| NES-Dist Q3 table | NES-Single burst2 p50 / p95 | 303 / 1,253 | 302 / 1,199 | 303 / 1,253 | 303 / 1,215 |
| NES-Dist Q3 table | NES-Single baseline p50 / p95 | 229 / 422 | 221 / 421 | 229 / 422 | 225 / 442 |
| NES-Dist Q4 table | NES-Single burst1 p50 / p95 | 207 / 502 | 214 / 686 | 207 / 502 | 206 / 506 |
| NES-Dist Q4 table | NES-Single burst2 p50 / p95 | 207 / 416 | 207 / 411 | 207 / 416 | 208 / 414 |
| NES-Dist Q5 table | NES-Single burst1 p50 / p95 | 200 / 530 | 202 / 568 | 200 / 530 | 203 / 576 |
| NES-Dist Q5 table | NES-Single burst2 p50 / p95 | 198 / 428 | 198 / 426 | 198 / 428 | (same) |
| NES-Dist Q5 table | NES-Single baseline p50 / p95 | 199 / 388 | 198 / 386 | 199 / 388 | (same) |
| NES-Dist Q1 | burst 2 p95 improvement (text: 202x, table: 203.5) | 203.5 | 201.5 | 203.5 | 204.0 |

## F-Auto outages per query, two definitions

*Restart* = operator `Suspended` event -> `... to RUNNING` event (when the event is missing, the REST poller's first RUNNING). *No sink output* = consecutive sink receive times more than 2 s apart (the gap rule of coverage()), from the last record before the gap to the first after it. Seconds after t = 0 (the first generated record); sink gaps under 10 s are omitted.

| query | restarts (duration s) | no sink output (duration s) | sink output span |
|---|---|---|---|
| Q1 | 60-145 (85), 662-728 (66) | 60-131 (71) | 1-600 |
| Q2 | 104-178 (74), 513-586 (73), 693-750 (57) | 105-169 (64), 513-576 (63) | 1-600 |
| Q3 | 58-146 (88), 238-327 (89), 389-480 (91), 572-676 (104), 769-829 (59) | 60-138 (78), 239-320 (81), 390-463 (73), 573-665 (92), 679-692 (13) | 1-770 |
| Q4 | 104-179 (75), 317-394 (77), 638-711 (73) | 105-171 (66), 318-384 (66), 600-610 (10) | 2-610 |
| Q5 | 105-183 (78), 320-393 (73), 641-711 (70) | 105-174 (69), 321-389 (68), 600-610 (10) | 3-610 |

## Latency recovery in the chapter

Searched the pasted chapter for every use of "recover" (and return / settle / normal). **No number in the chapter is a latency recovery time** (`latency_recovery_s`, p95 back to 1.5x steady p95). Every recovery value is BACKLOG recovery (`recovery_s`: seconds from the burst end until pendingRecords falls to 10% of the burst's peak). The places, with the claim id used above:

| chapter place | text | metric | checked above as |
|---|---|---|---|
| F-Static Q1, latency paragraph | "steady state, not baseline, since it includes recovery time" | none (definition of steady) | - |
| F-Static Q1, backlog paragraph | "recovers and clears the backlog ... 22 and 5 seconds" | backlog | F-Static Q1 backlog recovery |
| F-Static Q1, closing | "can still recover rapidly (~22 seconds)" | backlog | F-Static Q1 backlog recovery |
| F-Static Q2 | avg recovery 3.9 vs 13.8 s | backlog | F-Static Q2 avg recovery |
| F-Static Q3, steady paragraph | "backlog recovery takes longer: 86 seconds" | backlog | F-Static Q3 backlog recovery |
| F-Static Q3, backlog paragraph | "falls to 10% of its peak ... 88 and 84 seconds" | backlog | F-Static Q3 backlog recovery |
| F-Static Q3, CPU paragraph | "peak during the backlog recovery after the second burst" | none (time reference) | - |
| F-Static Q4/Q5 | "3 and 2 seconds to recover ... Q4 7 and 9" | backlog | F-Static Q4/Q5 recovery |
| F-Static conclusion | "The backlog recovers within seconds" / range 5-12 s | backlog | F-Static conclusion recovery range |
| F-Static conclusion | "latency ... decreases when it recovers" | qualitative, backlog | - |
| F-Static summary table | Burst 1/2 backlog: peak/recovery rows | backlog | F-Static summary table |
| F-Auto Q1 | "After that, the system was draining the backlog" | qualitative, backlog | - |
| F-Auto Q5 | "recovers ... 12 seconds", "recovering in 95 seconds" | backlog | F-Auto Q5 backlog |

NES-Single and NES-Dist sections use no recovery time at all (no backlog metric exists for them). If latency recovery was meant to be removed, there is nothing to remove; if backlog recovery should go, the rows above marked *backlog* are the complete list.
