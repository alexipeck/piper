# Flow scaling: final measurements

Session `1ca0ea98`. 10-core Apple M4 (4 fast, 6 slow cores), macOS, crossbeam backend, release build.
Harness: `examples/scaler_bench.rs`. Five repetitions per row, order alternating between repetitions.
Each row: median [min-max]. `rate` is outputs per second over the whole run, `worker_s` is worker-seconds,
`active` is the mean worker count per node of the middle run. `x0.2` is a run at a fifth of the items;
`bound 64/256` has links of 64 items between nodes and a 256-item input link.
`fixed:..` rows are the best fixed allocation found by an earlier sweep (the oracle).

```text

all_cheap                anchor               n=5 rate 3440.2k [3312.1k-3752.1k]    wall   2.33s worker_s 27 [26-27]       p99ms 0.00 [0.00-0.00]       ops 24 active 1.69,5.00,2.65,2.33
all_cheap                fixed:3,3,3,3        n=5 rate 4449.3k [4382.0k-4636.4k]    wall   1.80s worker_s 22 [21-22]       p99ms 0.00 [0.00-0.00]       ops 12 active 2.99,2.99,2.99,2.99
all_cheap                flow                 n=5 rate 4484.5k [4409.4k-4507.5k]    wall   1.78s worker_s 22 [22-23]       p99ms 0.00 [0.00-0.00]       ops 13 active 2.47,2.91,2.95,3.44
all_cheap                scalable             n=5 rate 4560.0k [4392.3k-4634.4k]    wall   1.75s worker_s 31 [30-32]       p99ms 0.00 [0.00-0.00]       ops 21 active 6.41,3.63,4.52,3.65

blocking                 fixed:1,120,10,1     n=5 rate 135.5k [132.7k-137.2k]       wall   3.69s worker_s 488 [482-498]    p99ms 0.00 [0.00-0.00]       ops 132 active 1.00,119.78,9.98,1.00
blocking                 flow                 n=5 rate 129.8k [128.0k-132.2k]       wall   3.85s worker_s 372 [353-479]    p99ms 0.00 [0.00-0.00]       ops 164 active 1.00,81.11,9.80,1.00

blocking x0.2            anchor               n=5 rate 1.7k [1.6k-1.7k]             wall  60.58s worker_s 246 [244-246]    p99ms 0.00 [0.00-0.00]       ops 18 active 1.00,1.03,1.04,1.00
blocking x0.2            fixed:1,120,10,1     n=5 rate 134.8k [130.5k-135.7k]       wall   0.74s worker_s 99 [97-101]      p99ms 0.00 [0.00-0.00]       ops 132 active 0.99,119.04,9.92,0.99
blocking x0.2            flow                 n=5 rate 110.6k [109.2k-111.3k]       wall   0.90s worker_s 75 [74-89]       p99ms 0.00 [0.00-0.00]       ops 98 active 1.00,69.39,9.29,1.00
blocking x0.2            scalable             n=5 rate 16.2k [16.2k-16.2k]          wall   6.17s worker_s 80 [79-84]       p99ms 0.00 [0.00-0.00]       ops 10 active 1.00,9.86,1.00,1.00

fanout                   anchor               n=5 rate 274.6k [266.9k-279.0k]       wall   4.37s worker_s 56 [55-58]       p99ms 0.00 [0.00-0.00]       ops 6 active 1.00,1.00,9.82,1.00
fanout                   fixed:1,2,12,1       n=5 rate 276.1k [271.2k-278.4k]       wall   4.35s worker_s 70 [69-71]       p99ms 0.00 [0.00-0.00]       ops 16 active 1.00,2.00,11.98,1.00
fanout                   flow                 n=5 rate 277.8k [274.5k-278.6k]       wall   4.32s worker_s 56 [56-57]       p99ms 0.00 [0.00-0.00]       ops 10 active 1.00,1.00,9.90,1.13
fanout                   scalable             n=5 rate 275.7k [268.9k-276.1k]       wall   4.35s worker_s 56 [56-57]       p99ms 0.00 [0.00-0.00]       ops 10 active 1.00,1.00,9.76,1.00

filter                   anchor               n=5 rate 33.4k [33.1k-33.4k]          wall   4.49s worker_s 75 [75-75]       p99ms 0.00 [0.00-0.00]       ops 35 active 1.00,9.66,5.04,1.00
filter                   fixed:1,8,4,1        n=5 rate 33.3k [33.2k-33.6k]          wall   4.50s worker_s 63 [63-63]       p99ms 0.00 [0.00-0.00]       ops 14 active 1.00,7.99,3.99,1.00
filter                   flow                 n=5 rate 32.9k [32.4k-33.1k]          wall   4.56s worker_s 60 [59-61]       p99ms 0.00 [0.00-0.00]       ops 12 active 1.00,6.91,4.12,1.00
filter                   scalable             n=5 rate 32.6k [32.4k-33.0k]          wall   4.60s worker_s 79 [79-84]       p99ms 0.00 [0.00-0.00]       ops 15 active 1.00,9.54,5.59,1.00

filter bound 64/256      flow                 n=5 rate 31.5k [29.9k-32.1k]          wall   4.76s worker_s 62 [60-65]       p99ms 0.00 [0.00-0.00]       ops 10 active 1.00,6.91,3.99,1.00
filter bound 64/256      scalable             n=5 rate 25.7k [13.7k-27.3k]          wall   5.84s worker_s 61 [59-64]       p99ms 0.00 [0.00-0.00]       ops 10 active 1.00,4.71,2.92,1.00

locked                   anchor               n=5 rate 34.4k [32.7k-34.8k]          wall   4.37s worker_s 56 [55-60]       p99ms 0.00 [0.00-0.00]       ops 10 active 1.00,9.90,1.02,1.00
locked                   fixed:1,1,1,1        n=5 rate 34.8k [32.6k-34.9k]          wall   4.31s worker_s 17 [17-18]       p99ms 0.00 [0.00-0.00]       ops 4 active 1.00,1.00,1.00,1.00
locked                   flow                 n=5 rate 34.5k [33.2k-34.8k]          wall   4.34s worker_s 56 [53-88]       p99ms 0.00 [0.00-0.00]       ops 19 active 1.00,12.91,4.88,1.43
locked                   scalable             n=5 rate 34.3k [32.8k-34.7k]          wall   4.37s worker_s 60 [60-63]       p99ms 0.00 [0.00-0.00]       ops 11 active 1.00,9.74,2.00,1.00

moving                   anchor               n=5 rate 25.7k [24.5k-27.8k]          wall  15.59s worker_s 104 [101-108]    p99ms 0.00 [0.00-0.00]       ops 33 active 1.00,3.14,1.42,1.00
moving                   fixed:1,10,10,1      n=5 rate 87.5k [85.9k-88.0k]          wall   4.57s worker_s 101 [100-103]    p99ms 0.00 [0.00-0.00]       ops 22 active 1.00,9.98,9.98,1.00
moving                   flow                 n=5 rate 86.4k [85.5k-87.7k]          wall   4.63s worker_s 64 [64-65]       p99ms 0.00 [0.00-0.00]       ops 26 active 1.00,5.93,5.89,1.00
moving                   scalable             n=5 rate 84.4k [83.3k-85.0k]          wall   4.74s worker_s 77 [75-78]       p99ms 0.00 [0.00-0.00]       ops 23 active 1.00,8.99,5.21,1.00

one_heavy                anchor               n=5 rate 118.1k [118.1k-118.5k]       wall   4.23s worker_s 55 [54-55]       p99ms 0.00 [0.00-0.00]       ops 7 active 1.02,1.00,9.85,1.00
one_heavy                fixed:1,1,12,1       n=5 rate 118.5k [118.2k-119.4k]       wall   4.22s worker_s 63 [63-64]       p99ms 0.00 [0.00-0.00]       ops 15 active 1.00,1.00,11.98,1.00
one_heavy                flow                 n=5 rate 116.9k [116.9k-119.6k]       wall   4.28s worker_s 55 [54-56]       p99ms 0.00 [0.00-0.00]       ops 9 active 1.00,1.00,9.93,1.00
one_heavy                scalable             n=5 rate 115.3k [114.9k-116.7k]       wall   4.34s worker_s 56 [55-56]       p99ms 0.00 [0.00-0.00]       ops 11 active 1.15,1.00,9.73,1.00

one_heavy bound 64/256   anchor               n=5 rate 101.7k [91.4k-108.2k]        wall   4.92s worker_s 58 [57-59]       p99ms 0.00 [0.00-0.00]       ops 5 active 1.00,1.00,8.91,1.00
one_heavy bound 64/256   flow                 n=5 rate 113.1k [109.0k-114.2k]       wall   4.42s worker_s 57 [56-59]       p99ms 0.00 [0.00-0.00]       ops 10 active 1.00,1.00,9.88,1.00
one_heavy bound 64/256   scalable             n=5 rate 29.5k [28.4k-34.1k]          wall  16.97s worker_s 86 [79-88]       p99ms 0.00 [0.00-0.00]       ops 2 active 1.00,1.00,2.00,1.00

paced                    anchor               n=5 rate 50.0k [50.0k-50.0k]          wall   6.00s worker_s 48 [48-48]       p99ms 0.30 [0.30-0.31]       ops 1 active 1.00,1.00,5.00,1.00
paced                    fixed:1,1,10,1       n=5 rate 50.0k [50.0k-50.0k]          wall   6.00s worker_s 78 [78-78]       p99ms 0.24 [0.23-0.42]       ops 13 active 1.00,1.00,9.99,1.00
paced                    flow                 n=5 rate 50.0k [50.0k-50.0k]          wall   6.00s worker_s 54 [54-55]       p99ms 0.31 [0.30-0.70]       ops 5 active 1.00,1.00,6.10,1.00
paced                    scalable             n=5 rate 50.0k [50.0k-50.0k]          wall   6.00s worker_s 42 [42-42]       p99ms 17.75 [14.15-22.92]    ops 3 active 1.00,1.00,3.99,1.00

step                     anchor               n=5 rate 33.3k [33.3k-33.3k]          wall  12.00s worker_s 89 [89-89]       p99ms 1.71 [1.61-2.92]       ops 3 active 1.00,1.00,4.42,1.00
step                     fixed:1,1,10,1       n=5 rate 33.3k [33.3k-33.3k]          wall  12.00s worker_s 156 [156-156]    p99ms 0.27 [0.26-0.29]       ops 13 active 1.00,1.00,9.99,1.00
step                     flow                 n=5 rate 33.3k [33.3k-33.3k]          wall  12.00s worker_s 90 [88-91]       p99ms 1.05 [0.36-14.29]      ops 17 active 1.00,1.00,4.60,1.00
step                     scalable             n=5 rate 33.3k [33.3k-33.3k]          wall  12.00s worker_s 80 [80-80]       p99ms 13.20 [9.17-15.20]     ops 5 active 1.00,1.00,3.69,1.00

two_heavy                anchor               n=5 rate 24.8k [24.7k-26.6k]          wall  10.07s worker_s 120 [112-121]    p99ms 0.00 [0.00-0.00]       ops 9 active 1.00,1.04,8.95,1.00
two_heavy                fixed:1,3,9,1        n=5 rate 50.3k [49.8k-50.6k]          wall   4.97s worker_s 70 [69-70]       p99ms 0.00 [0.00-0.00]       ops 14 active 1.00,3.00,8.99,1.00
two_heavy                flow                 n=5 rate 49.7k [49.4k-50.3k]          wall   5.03s worker_s 66 [65-66]       p99ms 0.00 [0.00-0.00]       ops 12 active 1.00,2.79,8.25,1.00
two_heavy                scalable             n=5 rate 49.7k [49.0k-49.9k]          wall   5.04s worker_s 83 [82-84]       p99ms 0.00 [0.00-0.00]       ops 17 active 1.00,4.63,9.70,1.00

two_heavy bound 64/256   anchor               n=5 rate 48.1k [43.2k-49.0k]          wall   5.20s worker_s 66 [64-73]       p99ms 0.00 [0.00-0.00]       ops 6 active 1.00,2.90,7.62,1.00
two_heavy bound 64/256   flow                 n=5 rate 48.1k [41.3k-50.1k]          wall   5.20s worker_s 67 [65-79]       p99ms 0.00 [0.00-0.00]       ops 10 active 1.00,2.99,7.96,1.00
two_heavy bound 64/256   scalable             n=5 rate 22.7k [16.3k-36.3k]          wall  11.02s worker_s 77 [64-86]       p99ms 0.00 [0.00-0.00]       ops 9 active 1.00,2.65,7.75,1.00
```

## Existing scaler on the code before this work (3 repetitions)

```text

all_cheap                anchor               n=3 rate 3411.2k [3358.4k-3603.0k]    wall   2.35s worker_s 26 [25-28]       p99ms 0.00 [0.00-0.00]       ops 25 active 1.40,5.00,2.05,2.15
all_cheap                default              n=3 rate 4007.1k [3948.1k-4059.2k]    wall   2.00s worker_s 20 [19-20]       p99ms 0.00 [0.00-0.00]       ops 34 active 1.77,2.38,2.86,3.01
all_cheap                scalable             n=3 rate 4325.5k [4297.0k-4544.6k]    wall   1.85s worker_s 32 [32-34]       p99ms 0.00 [0.00-0.00]       ops 20 active 8.83,3.73,2.86,2.63

blocking                 anchor               n=3 rate 1.7k [1.7k-1.7k]             wall  60.39s worker_s 245 [244-246]    p99ms 0.00 [0.00-0.00]       ops 19 active 1.00,1.03,1.04,1.00
blocking                 scalable             n=3 rate 16.2k [16.2k-16.2k]          wall   6.17s worker_s 80 [80-82]       p99ms 0.00 [0.00-0.00]       ops 11 active 1.00,9.86,1.11,1.00

fanout                   anchor               n=3 rate 269.8k [257.5k-272.9k]       wall   4.45s worker_s 57 [56-59]       p99ms 0.00 [0.00-0.00]       ops 5 active 1.00,1.00,9.82,1.00
fanout                   scalable             n=3 rate 262.6k [254.3k-264.5k]       wall   4.57s worker_s 58 [57-59]       p99ms 0.00 [0.00-0.00]       ops 10 active 1.00,1.00,9.75,1.00

filter                   anchor               n=3 rate 33.0k [32.7k-33.3k]          wall   4.54s worker_s 76 [74-76]       p99ms 0.00 [0.00-0.00]       ops 30 active 1.00,9.82,4.92,1.00
filter                   scalable             n=3 rate 32.8k [32.6k-32.8k]          wall   4.58s worker_s 79 [78-80]       p99ms 0.00 [0.00-0.00]       ops 15 active 1.00,9.45,5.60,1.00

moving                   anchor               n=3 rate 26.4k [25.7k-28.1k]          wall  15.16s worker_s 180 [158-196]    p99ms 0.00 [0.00-0.00]       ops 26 active 1.00,7.55,1.62,1.00
moving                   scalable             n=3 rate 83.1k [81.4k-83.7k]          wall   4.81s worker_s 80 [80-81]       p99ms 0.00 [0.00-0.00]       ops 19 active 1.00,9.48,5.44,1.00

one_heavy                anchor               n=3 rate 116.1k [112.0k-118.9k]       wall   4.30s worker_s 56 [54-57]       p99ms 0.00 [0.00-0.00]       ops 6 active 1.00,1.00,9.89,1.00
one_heavy                default              n=3 rate 15.7k [15.2k-15.8k]          wall  31.85s worker_s 130 [129-134]    p99ms 0.00 [0.00-0.00]       ops 19 active 1.00,1.00,1.07,1.00
one_heavy                scalable             n=3 rate 112.3k [111.0k-115.1k]       wall   4.45s worker_s 57 [56-58]       p99ms 0.00 [0.00-0.00]       ops 12 active 1.15,1.00,9.69,1.00

paced                    anchor               n=3 rate 50.0k [50.0k-50.0k]          wall   6.00s worker_s 48 [48-48]       p99ms 3.70 [0.30-5.34]       ops 1 active 1.00,1.00,5.00,1.00
paced                    scalable             n=3 rate 50.0k [49.9k-50.0k]          wall   6.00s worker_s 42 [42-42]       p99ms 18.08 [17.82-19.70]    ops 4 active 1.00,1.00,3.98,1.00

step                     anchor               n=3 rate 33.3k [33.3k-33.3k]          wall  12.00s worker_s 89 [86-96]       p99ms 3.32 [1.18-34.65]      ops 5 active 1.00,1.00,4.15,1.00
step                     scalable             n=3 rate 33.3k [33.3k-33.3k]          wall  12.00s worker_s 80 [80-80]       p99ms 12.34 [11.37-15.74]    ops 5 active 1.00,1.00,3.69,1.00

two_heavy                anchor               n=3 rate 25.5k [24.8k-26.6k]          wall   9.81s worker_s 118 [107-121]    p99ms 0.00 [0.00-0.00]       ops 11 active 1.00,1.08,8.94,1.00
two_heavy                scalable             n=3 rate 49.2k [44.4k-49.8k]          wall   5.08s worker_s 83 [82-92]       p99ms 0.00 [0.00-0.00]       ops 15 active 1.00,4.69,9.69,1.00
```

## Timing fix on bounded links: existing scalers, code before against after

64-item links between nodes, 256-item input link, 5 alternating repetitions. `est` is the scaler's estimate of
the time per item for the two cheap nodes at the head of the chain (true cost about 0.3-0.6 µs).

```text
one_heavy  anchor    old rate   46.6k [44.3-58.3]   worker_s 199  est node a 286.63 [205.26-302.15]  node b 123.20 us  active 10.15,3.64,3.60,1.00
one_heavy  anchor    new rate  103.5k [101.3-106.8] worker_s  57  est node a   0.64 [0.54-0.73]      node b   0.68 us  active 1.00,1.00,8.50,1.00
one_heavy  scalable  old rate   28.2k [28.1-37.1]   worker_s 107  est node a  71.01 [70.82-104.73]   node b  35.54 us  active 2.00,1.00,2.00,1.00
one_heavy  scalable  new rate   28.5k [28.4-35.4]   worker_s  88  est node a   1.48 [1.43-1.58]      node b   1.21 us  active 1.00,1.00,2.00,1.00
two_heavy  anchor    old rate   22.6k [19.9-24.9]   worker_s 209  est node a 532.91 [460.99-601.15]  node b 289.81 us  active 11.30,2.96,3.51,1.00
two_heavy  anchor    new rate   48.1k [48.0-49.2]   worker_s  65  est node a   0.57 [0.56-0.64]      node b  51.10 us  active 1.00,2.92,7.65,1.00
two_heavy  scalable  old rate   16.3k [16.3-18.0]   worker_s  92  est node a 122.18 [115.59-138.15]  node b  61.19 us  active 2.00,1.00,2.00,1.00
two_heavy  scalable  new rate   16.3k [16.3-20.3]   worker_s  77  est node a   2.05 [1.94-2.11]      node b  42.04 us  active 1.00,1.00,2.00,1.00
```

## Per-hop cost, code before against after

`examples/channel_bench.rs` piper rows (fixed mode, one forwarding stage), 12 paired runs, ns per item.

```text
1x1: before 41.5  after 41.5  difference +0.06 +- 0.53 (standard error)
4x1: before 44.6  after 42.9  difference -1.78 +- 0.71
1x4: before 53.6  after 49.7  difference -3.96 +- 1.10
4x4: before 52.4  after 49.6  difference -2.76 +- 0.74
```
