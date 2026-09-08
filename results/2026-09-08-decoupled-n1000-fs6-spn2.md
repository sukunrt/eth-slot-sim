# Decoupled + segregated + ePBS, n1000, 6 finality subnets, 2 per node

Run `run-20260908-123926-095-e16c32-n1000-D8` on ethp2p (Shadow), config
`configs/decoupled_n1000_s200_v120k_fs6.yaml`. Classic gossipsub (partial messages off).

| knob | value |
|---|---|
| nodes | 1000 = 200 supernodes + 800 home nodes (topology seed 12), degree 80 |
| validators | 120,205 (tiered: supers log-normal mean 605 on [1, 5000], home 1-3 keys) |
| finality subnets | 6 (~20k validators each), every node subscribed to 2 (sizes 295-386 nodes) |
| rounds | validator segregation, k=8, ~2.5k votes per subnet per AC slot |
| slots | 5 AC slots of 12s |
| timing | vote burst at 1.0s, round aggregates at 8.04s (67%) of the AC slot |
| ePBS | consensus block 2 KiB, payload 128 KiB at +0.5-1.0s, PTC 512 at 9s |
| columns | 128, 6 blobs, custody floor 8 |
| AC vote | 512 per slot |

## Delivery

Zero missing, leaked, or duplicate messages for every kind. Vote coverage at the aggregation
deadline 1.000 for all 5 slots x 6 subnets. Zero failed processes. Analyzer verdict OK.
Shadow wall time ~14 min.

## Per-slot delay CDFs (ms after publish, all nodes): p50 / p90 / p99 / p100

| slot | consensus block | execution payload | columns | AC vote | PTC vote |
|---|---|---|---|---|---|
| 0 | 301 / 385 / 475 / 582 | 960 / 1477 / 2040 / 2776 | 157 / 247 / 383 / 872 | 369 / 837 / 1278 / 2298 | 203 / 335 / 475 / 716 |
| 1 | 316 / 403 / 495 / 760 | 879 / 1385 / 2404 / 3086 | 163 / 239 / 352 / 909 | 396 / 789 / 1311 / 2721 | 200 / 335 / 457 / 952 |
| 2 | 275 / 361 / 435 / 648 | 834 / 1312 / 1981 / 3696 | 158 / 237 / 343 / 1030 | 359 / 824 / 1317 / 2650 | 205 / 324 / 447 / 1046 |
| 3 | 288 / 370 / 432 / 478 | 1178 / 1679 / 2248 / 2657 | 159 / 236 / 344 / 840 | 361 / 862 / 1282 / 1901 | 205 / 320 / 442 / 697 |
| 4 | 337 / 420 / 522 / 548 | 802 / 1403 / 1964 / 2921 | 214 / 284 / 377 / 897 | 400 / 757 / 1225 / 2400 | 203 / 320 / 445 / 722 |

| slot | finality vote (~15k, ~5k receivers each) | finality aggregate (~87) |
|---|---|---|
| 0 | 344 / 954 / 1788 / 3597 | 185 / 274 / 369 / 616 |
| 1 | 311 / 906 / 1722 / 3818 | 184 / 267 / 347 / 638 |
| 2 | 314 / 887 / 1672 / 4005 | 186 / 275 / 364 / 1168 |
| 3 | 317 / 840 / 1740 / 3780 | 185 / 274 / 356 / 476 |
| 4 | 305 / 834 / 1743 / 4151 | 190 / 282 / 367 / 590 |

All-slot: consensus block 305 / 390 / 482 / 760, payload 929 / 1491 / 2105 / 3696, payload lag
after consensus block 1292 / 1825 / 2356 / 3751, columns 170 / 254 / 363 / 1030, AC vote
377 / 817 / 1283 / 2721, PTC 203 / 326 / 454 / 1046, finality vote 318 / 895 / 1743 / 4151,
finality aggregate 186 / 275 / 361 / 1168.

## Versus 1 finality subnet per node (same config, 13 complete slots, run 2b8b77)

| kind | 1 subnet/node | 2 subnets/node |
|---|---|---|
| finality vote | 229 / 524 / 1012 / 2577 | 318 / 895 / 1743 / 4151 |
| AC vote | 294 / 474 / 764 / 1321 | 377 / 817 / 1283 / 2721 |
| consensus block | 236 / 319 / 387 / 497 | 305 / 390 / 482 / 760 |
| execution payload | 723 / 1035 / 1342 / 1770 | 929 / 1491 / 2105 / 3696 |
| columns | 171 / 249 / 328 / 635 | 170 / 254 / 363 / 1030 |
| finality aggregate | 186 / 274 / 354 / 524 | 186 / 275 / 361 / 1168 |

The doubled vote forwarding per node competes with the block-side floods for home-node upload
(25 Mbit). Aggregates still publish at 8.04s, so coverage held at 1.000 in both runs.

## Artifacts

`~/eth-slot-sim/runs.tar.gz` and `runs-parquet.tar.gz` on ethp2p hold this run plus the three
earlier partial runs of the day (1c4014, 8f71bd, 2b8b77).
