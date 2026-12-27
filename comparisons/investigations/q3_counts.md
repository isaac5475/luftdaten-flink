# Q3 output count by production time, against NES-Single

venv/bin/python3 comparisons/investigations/q3_counts.py > comparisons/investigations/q3_counts.md  NES-Single Q3 is within 3,470 windows (0.013%) of the dataset ground truth (output_counts.md), so it serves as the reference curve. Each run's output is placed on its OWN production clock: datagenTimestamp minus the run's first datagenTimestamp (run_metadata production_start_epoch is stamped 4-6 s late by run.sh's offset poll, and by a different amount in every run). Both systems emit MAX(datagenTimestamp) of the window.

| run | total | − NES-Single |
|---|---|---|
| NES-Single | 26,508,779 | +0 |
| F-Static | 26,479,787 | -28,992 |
| F-Auto | 25,842,190 | -666,589 |

## Where the difference sits (cumulative output − cumulative NES-Single, every 30 s)

| production time (s) | F-Static | F-Auto |
|---|---|---|
| 30 | -32,148 | +275,617 |
| 60 | -29,104 | +276,729 |
| 90 | -28,479 | +276,682 |
| 120 | -28,474 | +276,684 |
| 150 | -28,478 | +298,328 |
| 180 | -28,478 | +837,482 |
| 210 | -28,479 | +1,381,351 |
| 240 | -28,480 | +1,921,190 |
| 270 | -28,480 | +1,921,192 |
| 300 | -29,504 | +2,372,053 |
| 330 | -28,481 | +3,515,916 |
| 360 | -28,477 | +3,689,137 |
| 390 | -28,478 | +3,085,577 |
| 420 | -28,478 | +2,611,314 |
| 450 | -28,478 | +2,087,950 |
| 480 | -28,478 | +1,605,319 |
| 510 | -28,478 | +1,033,695 |
| 540 | -28,478 | +467,782 |
| 570 | -28,478 | -103,889 |
| 600 | -28,992 | -666,589 |

## F-Static: 5 s bins where it differs from NES-Single by more than 2,000

| bin (s) | NES-Single | F-Static | diff |
|---|---|---|---|
| 0-5 | 719,905 | 691,418 | -28,487 |
| 5-10 | 658,701 | 654,443 | -4,258 |
| 10-15 | 754,318 | 750,298 | -4,020 |
| 20-25 | 716,053 | 721,775 | +5,722 |
| 30-35 | 496,408 | 500,073 | +3,665 |
| 35-40 | 498,518 | 496,181 | -2,337 |
| 40-45 | 426,390 | 428,737 | +2,347 |
| 85-90 | 419,042 | 421,176 | +2,134 |
| 300-305 | 671,039 | 657,083 | -13,956 |
| 305-310 | 652,292 | 662,119 | +9,827 |
| 310-315 | 657,658 | 650,329 | -7,329 |
| 315-320 | 636,193 | 647,679 | +11,486 |
| 365-370 | 439,138 | 434,980 | -4,158 |
| 370-375 | 443,728 | 447,888 | +4,160 |

## F-Auto decomposition

- Last F-Auto output carries production time 465.7 s. NES-Single emitted **2,543,655** windows from records produced after that point: input F-Auto never processed (the backlog still undrained when the run ended).
- F-Auto output − (NES-Single output − never processed) = 25,842,190 − (26,508,779 − 2,543,655) = **+1,877,066** windows emitted more than once (replay from the last checkpoint after each restart), net of any other loss.
- So the net -637,597 vs F-Static is NOT the undrained backlog alone: about -2,543,655 unprocessed + +1,877,066 duplicates.
