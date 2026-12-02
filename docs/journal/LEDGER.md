# Conversation Ledger

Date-ordered record of what was claimed, disputed, decided, built and tested.
Append-only: newest date last, and existing entries are never rewritten. A past
entry stands even when it turned out to be wrong — correct it with a new entry
that references it.

Format and conventions: the `journal` skill.

---

## 2026-11-27

### Unlogged session `4921509d`
`session 4921509d` · [transcript](transcripts/2026-11-27--4921509d.jsonl)

- **note** — Session closed with no entries logged; 2 user turns archived.
  - first prompt: *"You have one very specific directive. One of the primary components common in every instance of..."*

## 2026-11-28

### 00:13 · Making unbatched channel traffic faster: where the per-item time goes
`session 1ca0ea98` · `epoch-ticks` @ `55492a5` · [transcript](transcripts/2026-11-27--1ca0ea98.jsonl)

- **note** — The earlier channel experiments still exist: the `feeder` crate (`~/projects/feeder`, same rev `acbb95a` that `Cargo.lock` pins, with `benches/contention.rs`, `benches/decompose.rs`, `docs/perf.md`, `docs/throughput-plan.md`), the kanal/crossbeam compile-time switcher from `a69ad9b`, and the "Measurement baselines" in `src/main.rs`.
- **claim** — The queue itself was never the main per-item cost. On an unbatched link the backend queue cost about 8 ns per item, while a real Piper hop cost about 105 ns.
  - evidence: new `examples/channel_bench.rs` (layered: raw queue, wrapper, boxed payload, timed receive, link counters, worker loop, real one-stage Piper), M4, 2M items, 5 runs. Baseline medians, ns per item, 1x1: raw 9.2, wrapper 7.0, boxed 104, stats 81, worker 104, piper 228.
- **test** — Three sources of the gap, measured one at a time: a heap allocation per message freed on another thread; the link's `arrivals` and `drains` counters sharing a cache line (and each shared by every endpoint on its side); four clock reads per item in the worker loop.
  - evidence: probe with the same crossbeam queue, 4x4, ns per item: box 70, box + shared counters 111, inline payload 37, inline + shared counters 86. A profile of the worker thread after the first two fixes showed 67% of its samples in `mach_absolute_time`.
- **decision** — Fixed those in the link and worker path instead of starting with a new queue: `src/message.rs` (`Message`, a type-erased payload stored inline up to 56 bytes, boxed beyond that), per-endpoint counter cells on their own cache lines (`LinkCounters`), and `WorkTiming` (one clock read per run of up to 16 already-queued items, exact reads around every blocking wait).
- **deviation** — `WorkTiming` changes what `process_nanos` means: it is now the wall time of a run of consecutively available items, so it includes the receive and the loop overhead, and it is published per run (up to 16 fast items) instead of per item. Runs shrink to one item once items take 8 µs or more.
- **test** — Result on the benchmarks.
  - evidence: `channel_bench` piper row, ns per item, before → after: 1x1 228 → 40, 4x1 241 → 43, 1x4 217 → 50, 4x4 211 → 51; ping-pong p50 417 → 209 ns. Existing `epoch_bench` (3 stages) against a worktree of `55492a5`: 1 worker untagged sampling 3.60M → 12.2M items/s, fixed 3.67M → 20.2M; 8 workers untagged sampling 3.10M → 11.1M; tagged 8 workers 2.87M → 6.58M; untagged round trip p50 9.4 → 1.5 µs.
  - evidence: `cargo test` passes under default (crossbeam), `--features feeder`, and `--no-default-features --features channel-kanal`.
- **claim** — After these fixes the queue is the largest remaining cost: about two thirds of the worker thread's samples are crossbeam send/receive, and about 45% of the producer's are crossbeam allocating and zeroing its 31-slot blocks.
- **test** — The autoscaler behaves the same with run-based timing. A run now also ends at the first item finished after the supervisor collects a worker's stats (`WorkerStats::collections`), so a collection never lags by more than one item, as before.
  - evidence: `examples/scaling_pipeline` on `55492a5` vs working tree: wall time 66.2 s vs 67.0 s, mean active workers 12.991 vs 12.992, node2 desired workers mean 9.924 vs 9.923. Fast-node service-time estimates moved (node0 0.015 → 0.022 ms) because the receive is now counted as processing.
- **claim** — A native queue is not obviously worth building yet. The 45% allocation share above was on the producer, whose backlog was growing without bound; on the worker, which is the bottleneck, block allocation is about 6% of samples and the rest of its queue time is compare-and-swap and cache-line transfer that any multi-producer multi-consumer queue also pays. Corrects the last claim in this block.
- **note** — Not done: `run_weighted_branch_assignment` still reads the clock per item; `src/message.rs` (unsafe) has unit tests but has not been run under Miri (not installed). Nothing committed.
- **verdict → unresolved** — Corrects the scaler test above: its explanation for node0 (receive counted as processing) cannot account for a 7 µs shift. Two more runs of the working tree gave node0 service time 0.003–0.004 ms (first run 0.022, baseline 0.015) and peak desired workers 4 (first run 51, baseline 27), so that estimate is unstable run to run and dominated by the startup burst. What holds across all runs: total active workers 12.991–12.992 and node2 desired workers 9.922–9.925. Every scalable node in that example takes microseconds or more per item, so the autoscaler on sub-microsecond nodes is not verified.
- **test** — `epoch_bench` on the final tree, three runs, items/s: 1 worker 9.6M–20M, 8 workers untagged 11.1M–13.9M, 8 workers tagged 6.1M–7.0M, against 2.9M–3.8M for single runs of `55492a5`. The untagged 1-worker round-trip p50 came out at 1.4, 1.5 and 6.5 µs across runs (9.4 before), so it flips between regimes and is not a reliable gain.
- **test** — Shrinking the inline message slot from 7 words to 4 (64 → 40 byte `Message`) was inconclusive: `channel_bench` piper rows unchanged within noise (39–53 vs 42–54 ns), `epoch_bench` one run 6.9M–16.6M. Left at 7 words.

### 00:53 · Native queue prototype: built, measured, not adopted
`session 1ca0ea98` · `epoch-ticks` @ `55492a5` · [transcript](transcripts/2026-11-27--1ca0ea98.jsonl)

Continuation of the 00:13 entry above.

- **decision** — User chose "Prototype it": build a native queue standalone and keep it only if it beats crossbeam by at least 20% on the bottleneck side with no ping-pong regression.
- **note** — Built a linked-block lock-free multi-producer multi-consumer queue (same shape as crossbeam's unbounded flavour) with 63-slot blocks, optional block reuse, no memory barrier on the receive fast path, and park/unpark sleeping where a wake-up removes the receiver from the sleeper count at once. Wired it as an opt-in `channel-native` backend to run Piper on it. Source kept, outside the build: [queue](detail/2026-11-28--1ca0ea98-native-queue.rs), [backend wrapper](detail/2026-11-28--1ca0ea98-native-backend.rs).
- **test** — Standalone it wins; inside a pipeline it does not.
  - evidence: single thread, 64-byte payload, ns per item, crossbeam vs native (reuse on): fill 11.4–15.8 vs 5.6–10.1, drain 6.5–8.8 vs 5.7–6.3, send+receive 13.7–14.2 vs 9.2–9.3.
  - evidence: threads, 64-byte payload, reuse off, 63-slot blocks, median ns per item, crossbeam vs native: 1x1 11.0 vs 9.8, 4x1 12.9 vs 11.5, 1x4 15.8 vs 13.0, 4x4 19.6 vs 14.6.
  - evidence: one-stage pipeline, ns per item, crossbeam vs native (reuse off, 63 slots): 1 worker 43.0 vs 44.8, 4 workers 48.0 vs 59.4; `channel_bench` piper rows 42/44/54/51 vs 45/42/59/63. With producer paced to ~300 ns per item: 305 vs 307 (1 worker), 447 vs 449 (4 workers).
- **test** — Block reuse makes pipelines slower, not faster: 1 worker 55 ns, 4 workers 79–87 ns with reuse, against 45 and 59 without. Limiting reuse to short queues did not help (55 and 79). With crossbeam's 31-slot blocks and no reuse the prototype matches crossbeam within noise standalone, so its standalone lead came from the larger blocks.
- **test** — A first version that slept on one condition variable cost the producer 763–805 ns per item with 4 mostly idle workers (crossbeam 452). Park/unpark with an explicit sleeper list brought that to 445–449.
- **verdict → I was right** — The 00:13 claim that a native queue was not obviously worth building held: the prototype missed the 20% bar in the setting that matters (parity with 1 worker, 15–25% slower with 4). Not adopted; `piper::channel` is back to the kanal/crossbeam switcher only.
- **note** — Kept from this stretch: seven backend-independent stress tests in `src/channel/mod.rs` (many producers and consumers with a checksum, sleep/wake churn, drop counts, order across blocks, wake on last sender drop, wake for an item, bounded send with cancel), passing on crossbeam and kanal; `raw64`/`wrapper64` rows and a 64-byte ping-pong in `examples/channel_bench.rs`.
- **test** — `tests/runtime.rs` `feeder_receiver_timeout_and_try_while_running_and_closed_after_shutdown` fails when run alone ("feeder receiver did not close after shutdown"): 25 of 25 on the working tree, 5 of 6 on a worktree of `55492a5`. It passes inside the full suite (5 of 5 on the working tree, 3 of 3 on `55492a5`), and failed once in a full-suite run tonight. Pre-existing, not caused by this session's changes.
- **note** — Corrects the verdict line above: nobody disputed that claim, so it is a result, not a verdict, and it is narrower than stated. (1) The prototype also missed the 20% bar standalone in three of four shapes (about 11%, 11%, 18%, 25% at 63-slot blocks, reuse off), and that lead vanished at crossbeam's block size. (2) The 4-worker pipeline slowdown is unexplained: at matched block size the prototype is level with crossbeam standalone yet ran about 55 ns against 48 ns in the pipeline; the sleep/wake path is the only structural difference left and was not tested further. (3) The prototype is crossbeam's design retuned, so the finding is that tuning that design reaches parity at best, not that no native queue can win.
- **test** — Asked by the user, "Is there any scenarios where what you built is slower?": looked for regressions in the link changes against a worktree of `55492a5`. One found: cloning a `PiperSender` costs 53 ns instead of 10 ns (clone, send one item, drop: 89 vs 35 ns), because each clone allocates its own counter cells. Nothing else measured came out slower.
  - evidence: one-stage pipeline, ns per item, before → after. 1 worker: 8-byte item 214 → 65, 56-byte 228 → 50, 64-byte (boxed) 222 → 130, 256-byte (boxed) 246 → 80, `Vec<u64>` of 16 241 → 98. 4 workers: 137 → 48, 147 → 67, 176 → 117, 206 → 114, 235 → 59.
  - evidence: items with real work, alternating runs, ns per item, before → after. ~0.7 µs of work: 1 worker 789–792 → 665–709, 4 workers 319–333 → 224–227. ~7 µs: 7196–7413 → 7162–7409 and 1992–2036 → 1922–1929. ~62 µs: 62019–63623 → 61870–63001 and 17818–18475 → 17686–17840. A first single-order run that showed 20-µs items 4% slower did not reproduce.
  - not measured: memory held by a backlog. A queued item now takes a 64-byte slot where it took a 16-byte slot plus its own heap allocation, so a deep backlog of very small items should take roughly twice the memory.

### 01:31 · Cheaper sender clones
`session 1ca0ea98` · `epoch-ticks` @ `6961a79` · [transcript](transcripts/2026-11-27--1ca0ea98.jsonl)

Continuation of the 00:53 entry above.

- **test** — An `Arc<PiperSender>` already avoids the clone cost: `Arc::clone`, send one, drop takes 34 ns (35 before this session's changes). Its price is one shared counter: four threads sending through one `Arc` took about 167 ns per send against about 101 ns with a clone each.
- **decision** — User: "yes, make clone cheap with the lazy counter, if you think that's an appropriate solution." A purely lazy cell would only help clones that never send, so the cells are also shared per thread: a link endpoint picks its counter cells on first count or first clone, and a clone first used on the thread that owns its original's cells shares them; on another thread it gets its own (`LinkCounters`, `EndpointCells`, `thread_key` in `src/lib.rs`).
- **test** — Clone is cheaper but not back to the original cost.
  - evidence: `sender.clone()` + drop 53 → 28 ns (10 before the session); clone, send one, drop 89 → 64 ns (35 before). Four threads with a clone each: 102–118 ns per send (101 before this change). `channel_bench` piper rows 42/44/51/58 ns, unchanged within noise. `cargo test` passes on crossbeam, feeder and kanal, with a new unit test for the sharing rules.
  - not done: the remaining gap is two extra reference-count updates per clone and a one-time cell selection per clone on first send; removing them needs unsafe code or a restructure and was not attempted.

### 01:55 · Ideas for anchor-free scaling and further speed
`session 1ca0ea98` · `epoch-ticks` @ `2416660` · [transcript](transcripts/2026-11-27--1ca0ea98.jsonl)

Continuation of the 01:31 entry above.

- **note** — Pushed `epoch-ticks` at `2416660`. `origin` still names the old repository (`alexipeck/accumulator`); GitHub redirected to `alexipeck/piper`.
- **claim** — Anchors are structural in the scaler for three reasons read in `src/lib.rs`, nothing run: scale-up takes the first eligible node in index order and makes one change per 10 ms tick (`choose_scalable_scale_up`); once the worker cap is reached only anchors give up a worker (`add_or_rebalance_for_node`), which is why a graph without anchors needs a finite cap; and nodes with no thread hints (`ImplicitSupport`) size themselves from their input rate only.
- **claim** — `busy_ratio` and the service time are wall-clock: `WorkTiming` counts everything between two marks as processing, including time blocked sending into a full bounded link and blocking calls inside a stage. So neither measures processor use, and a worker cap counted in threads over-charges nodes that wait. Hypothesis, untested: this is why a cap above the core count ran faster for the user (the default cap is already twice the core count).
- **claim** — Proposed direction, not built: drop anchors by solving worker counts for the whole graph each tick from per-worker true rate and per-node outputs per input (the DS2 model, Kalavri et al., OSDI 2018, read from the paper: useful time excludes waiting on input or output; one pass from the sources; assumes linear scaling; no shared budget). Additions DS2 does not have: scale every node's target by one factor so the total fits the budget, count the budget in measured processor time, and record a node's ceiling when an added worker does not raise its total rate.
  - depends on: stable service-time estimates for nodes under a microsecond, which the 00:13 entry found unstable (0.003–0.022 ms for one node across runs).

### 02:27 · Flow scaler prototype: harness, oracle and pass bar
`session 1ca0ea98` · `epoch-ticks` @ `2416660` · [transcript](transcripts/2026-11-27--1ca0ea98.jsonl)

Continuation of the 01:55 entry above.

- **decision** — User: "Yes, you can prototype it, but you can also fix the timing ... any testing you can prove to be better very much interests me." Building the anchor-free scaler as an opt-in (`PipelineGraphBuilder::flow_scaling()`), with `examples/scaler_bench.rs` as the harness: nine synthetic workloads, each run under hand-placed anchors, no anchors, every node scalable, a fixed allocation, or the new mode.
- **decision** — Pass bar, set before the new mode has run once. On each throughput workload the flow scaler's median rate must be at least 95% of the hand-placed anchor's and at least 90% of the best fixed allocation found by sweep. On the paced workloads its 99th-percentile latency must be no worse than 1.25 times the anchor's and its worker-seconds no more than 1.1 times. At least 5 repetitions with alternating order, ranges reported. The existing modes must not get slower from the timing changes.
- **test** — Best fixed allocation per workload (one run each, 10-core Apple M4 with 4 fast and 6 slow cores; counts are workers per node of a four-node chain): `one_heavy` 1,1,12,1 at 119.7k items/s (1,1,10,1: 116.0k; 1,1,8,1: 101.1k; 1,1,6,1: 78.7k); `two_heavy` 1,3,9,1 at 50.6k; `moving` 1,10,10,1 at 85.1k; `fanout` 1,2,12,1 at 262k outputs/s; `filter` 1,8,4,1 at 33.1k; `blocking` 1,120,10,1 at 131.1k (1,16,3,1: 26.4k); `all_cheap` 2,2,2,2 at 3.88M (1,1,1,1: 3.54M).
- **verdict → you were right** — The user said capping workers at the number of system threads "didn't make it as fast as it could be when we set it higher". Measured: with three cheap nodes holding a worker each, a 10-thread total leaves 7 for the heavy node, and 6–8 heavy workers ran 13–34% slower than 10–12. Going past the core count costs nothing here (16 heavy workers: 119.9k vs 119.7k at 12), and a node that sleeps 400 µs per item ran five times faster with 120 workers than with 16.
- **test** — A harness mistake to remember: scaling stops once shutdown is requested, so a benchmark that calls `shutdown()` right after sending freezes worker counts (the anchor node sat at its initial 5 workers, 67k items/s, against 111k once shutdown was moved to after the last output).

### 04:50 · Flow scaling built and measured; timing fixed
`session 1ca0ea98` · `epoch-ticks` @ `2416660` · [transcript](transcripts/2026-11-27--1ca0ea98.jsonl)

Continuation of the 02:27 entry above. Nothing committed. [Full tables](detail/2026-11-28--1ca0ea98-flow-scaling.md)

- **decision** — Flow scaling is in as an opt-in (`PipelineGraphBuilder::flow_scaling()`, planner in `src/flow.rs`): demand forward from the sources, limits backward from capped nodes, one common cut to fit a budget counted in processor time, a thread cap of 16 per core as a safety limit. An `anchor(..)` marker alone has no effect in this mode.
- **test** — Against the pass bar of the 02:27 entry, 5 repetitions, median [range], items/s. Flow against the hand-placed anchor and against the best fixed allocation:
  - evidence: `one_heavy` 116.9k vs 118.1k vs 118.5k. `two_heavy` 49.7k vs 24.8k vs 50.3k. `moving` 86.4k vs 25.7k vs 87.5k. `fanout` 277.8k vs 274.6k vs 276.1k. `filter` 32.9k vs 33.4k vs 33.3k. `all_cheap` 4.48M vs 3.44M vs 4.45M. `blocking` 129.8k [128.0k-132.2k] vs 1.7k vs 135.5k.
  - evidence: bar met on every throughput workload at full length (lowest: 98.5% of anchor on `filter`, 95.8% of the best fixed on `blocking`).
  - miss: `blocking` at a fifth of the items (a 0.9 s run) reached 110.6k against 134.8k fixed, 82%, under the 90% bar: growing a waiting node step by checked step costs about 0.3 s.
  - miss: `paced` worker-seconds 54 against the anchor's 48, 1.125 times, over the 1.1 limit. The anchor node sat at its initial 5 workers the whole run; flow chose 6 to keep workers at 70% busy. The 99th-percentile latency was the same (0.31 vs 0.30 ms).
  - evidence: `step` 99th percentile 1.05 ms [0.36-14.29] vs 1.71 [1.61-2.92] for the anchor at the same worker-seconds (90 vs 89). One flow run in five had the 14 ms tail.
- **test** — Flow against the existing scaler with every node marked scalable and no anchor, which the 02:27 entry did not expect to be a strong baseline. On burst workloads with unbounded links the two are level on throughput (`two_heavy` 49.7k both, `moving` 86.4k vs 84.4k, `all_cheap` 4.48M vs 4.56M), with flow at 71-100% of its worker-seconds (`all_cheap` 22 vs 31, `two_heavy` 66 vs 83, `one_heavy` 55 vs 56). Flow is far ahead in three places:
  - evidence: a node that waits. `blocking` 129.8k vs 16.2k (8 times): the existing scaler stops at the thread cap, 10 threads on the sleeping node, where flow gives it about 80.
  - evidence: bounded links (64 items between nodes, 256 on the input). `one_heavy` 113.1k vs 29.5k, `two_heavy` 48.1k vs 22.7k [16.3k-36.3k], `filter` 31.5k vs 25.7k [13.7k-27.3k]. With no backlog to see, the existing scaler leaves the heavy node at 2 workers; flow grows on the arrival rate plus headroom.
  - evidence: paced load. `paced` 99th percentile 0.31 ms vs 17.75 ms for 29% more worker-seconds; `step` 1.05 ms vs 13.20 ms for 12% more.
- **verdict → I was wrong** — The 01:55 claim that anchors are structural was too strong. The anchor-free default (no hints at all) is bad (`one_heavy` 15.7k against 116k), but marking every node `scalable_threads(1, cores)` already matches the best fixed allocation on unbounded burst workloads without any anchor. Where the hand-placed anchor itself fails is a second heavy node (`two_heavy`, half the rate) and a bottleneck that moves (`moving`, 30%).
- **test** — The timing fix the user asked for. Service time used to include time a worker was held up sending into a full bounded link.
  - evidence: `one_heavy` with 64-item links, node `a` (true cost about 0.3 µs per item): estimate 16.1 µs under the anchor scaler and 347.8 µs with every node scalable on `2416660`; 0.59 and 0.60 µs now. With the old estimate the all-scalable scaler put 9.86 workers on that node for nothing (122.9 worker-seconds against 62.0 now, same rate).
  - evidence: under oversubscription (51 threads on 10 cores during development) the wall-clock estimate for the same node read 13-52 µs. Flow scaling plans from processor time per item instead, and for nodes that wait from one run per worker per tick measured on both clocks, averaged with the highest quarter left out.
  - not fixed: the default scaler still uses the wall-clock estimate and is still inflated when the machine is oversubscribed.
- **test** — Robustness of flow scaling.
  - evidence: four other processes spinning on the 10 cores: worker counts unchanged (`one_heavy` 9.93 workers, `two_heavy` 2.83 and 8.32); rates within 4% of the all-scalable scaler under the same load (85.5k vs 84.0k, 37.5k vs 38.4k, `filter` 24.5k vs 25.6k).
  - evidence: sample interval 1, 10, 50 ms: `one_heavy` 117.4k, 117.9k, 116.4k; `moving` 86.5k, 87.5k, 84.2k; `blocking` 111.1k, 131.1k, 112.2k.
  - evidence: the user's `scaling_pipeline` rebuilt with the builder (scratch copy, reusable output buffers, 15,000 batches): anchor 63.53, 63.50, 62.95 s; flow with no anchor and no hints 62.84, 63.09, 62.74 s.
  - miss: `locked` (a node whose work is serialised by one lock): 56 worker-seconds [53-88], no better than the anchor's 56 or all-scalable's 60, against 17 for one worker per node. The lock is unfair, the starved workers rarely finish a run, so the per-run measurement does not show them waiting and no ceiling is set. An intermediate version that judged every node reached 27 but was fooled by a crowded machine.
- **test** — Existing modes on the new code against `2416660`. Scaler benchmark: none slower (`one_heavy` anchor 116.1k → 118.1k, all-scalable 112.3k → 115.3k; `two_heavy` all-scalable 49.2k → 49.7k; `moving` 83.1k → 84.4k; `all_cheap` 4.33M → 4.56M). `epoch_bench` sampling rows, 3 alternating runs: 8 workers untagged 10.2M-11.6M → 11.5M-12.2M, tagged 6.4M-6.8M → 6.7M-7.2M.
  - miss: `channel_bench` piper rows (fixed mode, one stage), 5 alternating runs, mean ns per item: 1x1 42.0 → 43.5, 4x1 43.8 → 45.6, 1x4 52.3 → 51.7, 4x4 51.4 → 52.7. About 1.5 ns (3%) slower on three of four rows, inside the run-to-run spread of 2 ns but in the same direction each time. Disabling the processor-clock reads did not remove it. Cause not found.
- **note** — Changes that also reach the default scaler: time held up by a full bounded link is no longer counted as service time (still counted as busy); a node that has had no work for 20 samples after a scale operation stops "settling", so an idle node can shrink (before, a node scaled up just as work ended stayed up); the per-item merge check is a read instead of an atomic swap; `libc` is now a dependency on all unix targets (it was Linux-only).
- **test** — A bug found by looping the new tests, in code that predates this work: a worker's state handed over during a merge scale-down was lost if shutdown arrived mid-handover (`join_merged` returned 4412-4563 of 5000 in 3 of 20 runs). Fixed on both sides: a worker takes in pending merge requests once more before returning its state, and the supervisor keeps a handed-over state with the returned ones once shutdown is under way. 40 of 40 runs clean after.
- **test** — `cargo test --release` passes on crossbeam, kanal and feeder (56 unit tests including 16 for the planner, 8 new integration tests in `tests/flow.rs`, one new epoch-mode test under flow scaling: fork-join sums bit-identical to the single-worker reference over 20 runs).
- **note** — Not tested: Linux or any machine other than this one; graphs with external nodes under flow scaling (unit-tested in the planner only); items longer than a scheduler time slice; more than one pipeline in a process sharing the cores.

### 05:25 · Flow scaling: corrections after review
`session 1ca0ea98` · `epoch-ticks` @ `2416660` · [transcript](transcripts/2026-11-27--1ca0ea98.jsonl)

Continuation of the 04:50 entry above. Nothing committed.

- **test** — Corrects the per-hop miss in the 04:50 entry: the cause was found and removed. Adding a second call site had turned the per-item merge check into a function call; with the flag read inline again the new code is level or faster per hop.
  - evidence: `channel_bench` piper rows, 12 paired runs, ns per item, before → after, difference ± standard error: 1x1 41.5 → 41.5 (+0.06 ± 0.53), 4x1 44.6 → 42.9 (−1.78 ± 0.71), 1x4 53.6 → 49.7 (−3.96 ± 1.10), 4x4 52.4 → 49.6 (−2.76 ± 0.74). Before the fix the same test showed +1.56 ± 0.57 and +1.47 ± 0.34 on the first two rows. Reordering and aligning `WorkerStats` did not help and was reverted.
- **test** — The 04:50 entry compared the existing scalers before and after only on unbounded links, where the timing fix changes nothing. On bounded links (64 between nodes, 256 on the input), 5 alternating repetitions, the fix alone more than doubles the anchor scaler.
  - evidence: `one_heavy` anchor 46.6k [44.3k-58.3k] → 103.5k [101.3k-106.8k] items/s, worker-seconds 199 → 57. `two_heavy` anchor 22.6k → 48.1k, 209 → 65. The old estimate for the first cheap node was 287 µs and 533 µs per item (0.64 and 0.57 now; true cost about half a microsecond), so the scaler gave it 10 and 11 workers and left the anchor with 3.6.
  - evidence: every node scalable, no anchor: rate unchanged (28.2k → 28.5k, 16.3k → 16.3k: it leaves the heavy node at 2 workers either way), worker-seconds 107 → 88 and 92 → 77. These replace the mid-development figures (16.1 and 347.8 µs) quoted in the 04:50 entry.
- **note** — Corrects the heading "verdict → I was wrong" in the 04:50 entry: nobody disputed the 01:55 claim, so it is a correction of my own claim, not a verdict.
- **test** — The shutdown-during-merge fix of the 04:50 entry covered only nodes whose state is returned. Extended: when the merge target is gone or shutdown is under way, a handed-over state is cleaned up by the supervisor if it is not returned. Two new tests shut a pipeline down while a mid-pipeline merge node is shrinking, 20 rounds each, under flow scaling and under the default scaler; both pass. The "merge target worker is not active" abort did not reproduce on `2416660` with the same test (3 runs of 20 rounds), so that path is guarded but was not shown to fail.
- **test** — Added a flow-scaling test with an external node between two managed nodes (all items delivered, the managed node after it scales). `tests/flow.rs` now has 11 tests; `accumulator_scaling` runs (4 workers at peak, 6 merge calls). Final build spot check, 5 runs each: `one_heavy` 118.8k, `two_heavy` 50.3k, `moving` 87.6k, `blocking` 130.1k [126.5k-133.0k], in line with the 04:50 table.

### 05:46 · Shutdown during a merge scale-down: the abort did reproduce
`session 1ca0ea98` · `epoch-ticks` @ `2416660` · [transcript](transcripts/2026-11-27--1ca0ea98.jsonl)

Continuation of the 05:25 entry above. Nothing committed.

- **test** — Corrects the 05:25 entry, which said the abort did not reproduce. The new shutdown-while-shrinking tests then failed on the kanal backend ("merge target request channel closed") and, after a first attempt at a fix, on crossbeam too ("merge target worker is not active"), in 4 or 5 of 8 runs of 40 rounds. Cause, present before this work: a worker asked to retire could instead leave because of the shutdown, having dealt with its own state; the supervisor then tried to forward a state that was never sent. Now, when the target is gone or shutdown is under way, the supervisor takes the state if one was sent and otherwise just closes the operation.
  - evidence: 0 failures in 10 runs of 40 rounds on each of crossbeam, kanal and feeder; full suite twice per backend: 126, 126 and 131 tests pass.
  - not closed: if shutdown is requested in the instant between the supervisor's check and its forward, and the target leaves within that instant, the forward can still fail or the state be lost. Not observed.
- **test** — Delivered build, one run each: `one_heavy` 115.6k, `two_heavy` 50.1k, `moving` 86.9k, `blocking` 129.4k, `paced` 99th percentile 0.30 ms at 54 worker-seconds; `channel_bench` piper rows 39.3, 41.5, 49.8, 49.9 ns per item.

### 02:47 · Requirements for budgets, keyed routing and several machines
`session 66f6d658` (UAV session) · `epoch-ticks` @ `adaabae` · nothing committed

- **change** — Added `docs/requirements-budgets-keys-machines.md`, the requirements Fable designs against:
  - budgets MEM-1–10;
  - keyed routing KEY-1–5;
  - several machines DIST-1–7;
  - durability DUR-1;
  - telemetry OBS-1–4;
  - an acceptance benchmark (`examples/budget_bench.rs`, not written yet).
  The driving workload is OmniFrusta's colourization. The Site 1 run held ~50 MB per photo, ran one tile at a time, and used 1.5 cores of 32 with 51 GB free.
- **claim** (code read) — `with_reusable_output` allocates when its recycle queue is empty (`src/lib.rs` 1789–1797), so it is not a memory bound. Bounded links and flow scaling exist on `epoch-ticks` only, not on `master` or OmniFrusta's pinned `ae1ffb4`.

## 2026-11-29

### 05:09 · Budgets, keyed routing and their telemetry: the "now" requirements built
`session 85c9fe99` · `epoch-ticks` @ `6482c17` · [transcript](transcripts/2026-11-29--85c9fe99.jsonl)

Built against `docs/requirements-budgets-keys-machines.md`: MEM-1 to MEM-8, KEY-1 to KEY-3, OBS-1 to OBS-4 and `examples/budget_bench.rs`. Nothing committed. MEM-9, MEM-10, KEY-4, KEY-5, DIST and DUR were not built. All numbers are from one 10-core, 32 GB macOS machine.

- **decision** — The user's instruction was "Read and execute this plan" for a requirements document that chooses no implementation. Read as: build the items marked "now" and answer design questions 1 to 5 of §10 on the way (reviewer's advice, followed).
- **decision** (§10 q1, how budgets are managed) — One accountant per budget tree (a lock and a waiter queue), and no per-link budget counters. A charge that fits while nobody waits is one compare-and-swap per level and takes no lock. On a weighted link the item travels in an envelope with its weight and its charge; the charge is released when the consuming node's `process` returns, unless the node takes it (`take_input_charge`) or passes it on (`forward_input_charge`). Links without weights, bounds or keys have their own sender and receiver variants and their own copy of the worker loop, so the plain path has none of this.
- **decision** (§10 q2, trusting weights) — Declared only. A weight is read once, at send, and carried with the item, so a function that changes its answer cannot leak budget. A wrong function shows only as the gap between charged bytes and process resident memory (both in the snapshot and the CSV log). Not sampled against the allocator.
- **decision** (§10 q3, fairness) — Arrival order per contended budget: a request does not take room from a budget that an earlier waiter is held up on; requests on other budgets pass. A request larger than a whole budget is admitted when that budget is empty.
- **decision** (§10 q4, keys and epochs) — Independent of the epoch machinery. A partitioned link keeps each producer's order per key. Budgets and keyed links are refused at start in epoch mode and on feeder links.
- **decision** (§10 q5, partitioning) — 1024 buckets, a table from bucket to worker, a queue per worker. Adding the n-th worker moves 1024/n buckets (taken from the fullest workers); removing one spreads only its buckets. Key state moves by markers in the queues, not by `node_with_state_merge`.
- **deviation** — MEM-4 is a new standalone `Pool` (bounded, `acquire` / `try_acquire` / `acquire_timeout`, charged while a buffer exists), not a limit on `with_reusable_output`, whose `acquire_output()` returns a value and so cannot report a cancelled wait. `with_reusable_output` is unchanged and remains the allocate-when-empty mode.
- **deviation** — MEM-6 says the expected charge is "the mean and a high percentile of the weight a worker holds". Built: the largest per-worker holding over the last 16 samples, with what caches would give up counted as room. No mean is used.
- **deviation** — MEM-8's start-up check uses declared sizes (`NodeSpec::requires`, `max_item_bytes`), since nothing has been measured before the start. A node that declares nothing is not checked.
- **deviation** — OBS-2 "bytes per key (mean and maximum)" is `KeyedNode::state_bytes` read when each key ends, not while it is open.
- **deviation** — Under the default scaler a memory-bound node is not grown but is not shrunk either; only flow scaling lowers its worker count.
- **test** — Per-requirement tests (all pass): MEM-1 nested charge visible in both and blocked by either (`budget::tests`, `tests/budgets.rs`); MEM-2 link bytes equal the queued weights (3,000+200+45+70,000 with one item taken); MEM-3 mixed sizes 1 B to 100 MiB against a 64 MiB bound; MEM-4 pool capped at N, 32 waiters released on abort in under 100 ms; MEM-5 a 10 GiB reservation against a stream of 1 MiB charges that keeps about 4 GiB charged on a 12 GiB budget, five grants; MEM-7 cache at 70% gives up 500 of 700 to a burst, hits 8, misses 1; MEM-8 start refused, and the a/b cycle reported with holders and waiters; KEY-1 10,000 keys on 8 workers; KEY-2 one start and one end per key for 2,000 keys, reservations back to zero; KEY-3 below; OBS-4 CSV columns and manifest entries.
  - evidence: `cargo test --release` on crossbeam and kanal 161 tests each, on feeder 166, all passing (76 unit, 11 in `tests/budgets.rs`, 4 in `tests/keyed.rs`, the rest existing).
- **test** — KEY-3: 400 keys of 60 items, a fold that depends on item order, three bursts 1.5 s apart under flow scaling (1 to 8 workers), compared with a fixed 3 workers. Results identical in each of 3 scaled runs per test run, with the node scaling up and down and open keys moving.
  - miss, then fixed: the test failed in about 1 run in 10 ("key state handoff was lost"). Cause: a worker whose wait for input had just timed out checked whether its input had ended, saw that it had (its queue's sender is dropped when the worker is taken out of the table), and left without reading the retire markers queued a moment earlier. The same window exists on plain links in the code before this work (items sent just before the last sender goes away); not observed there. Fixed in both worker loops: a worker that sees its input ended looks at the queue once more before leaving. 0 failures in 40 runs after.
- **test** — Benchmark `budget_bench` (admit → decode 20 ms and a 25 MiB frame → sample 5 ms → keyed reduce; 300 batches of 10 frames unless noted).
  - criterion 1, met: frames 2 GiB, candidates 2 GiB: peaks 2025/2048 and 172/2048 MiB, peak resident memory 2,102 MiB, 0.51 of the budgets' sum (limit 1.15).
  - criterion 2, met on medians, not on every run: generous budgets (8 GiB each, frame cache capped at 512 MiB) against the same graph with no budgets, 10 alternating pairs under flow scaling: medians 465.9 and 469.7 frames/s (−0.8%), but single runs range 400 to 481 in both variants, more than the 5% margin; the slow runs are those where the scaler holds decode below 10 workers. With fixed worker counts, 9 pairs: budgeted 0.3% to 0.4% slower (worst pair −2.8%). With the cache allowed to fill 8 GiB, 5 pairs: median −3.2%, two pairs beyond −5% (that variant touches 8 GiB of fresh memory; the unbounded one reuses about 0.5 GiB).
  - criterion 3, met where the budgets bind: both budgets at 512, 256, 128, 64 MiB (150 batches): 394, 367, 193, 50 frames/s; decode workers 8.0, 7.9, 5.7, 1.0 on average; peak resident memory 591, 313, 200, 77 MiB; no deadlock; the time split names the budget (decode held up on `frames` for 14.3 s at 128 MiB). From 2 GiB down to 512 MiB the budgets do not bind on this machine and throughput does not fall.
  - criterion 4, number met without KEY-4: 80% frame overlap: cache hit rate 0.797 in 5 runs, with one cache shared by all workers and fills made once per key. KEY-4 (affinity with stealing) is not built, so "under KEY-4" is not met as written.
  - criterion 5, met: the deliberate cycle reported 2.15 s after it formed, with a 2 s timeout.
  - criterion 6, met: abort with 100 workers blocked on a budget returned in 12.9 to 14.5 ms (4 runs; limit 200 ms).
- **test** — Per-hop cost on plain links, `channel_bench` piper rows, 12 alternating pairs against `6482c17`, ns per item, difference ± standard error: 1x1 +0.99 ± 0.64, 4x1 −1.18 ± 0.88, 1x4 +0.63 ± 1.22, 4x4 −1.96 ± 0.88.
  - miss, then fixed: the first version was +6.7, +6.2, +10.2 and +12.1 ns. A policy field on the link receiver, tested on every receive, cost about 5 ns; per-item tests in the worker loop cost about 1 ns more. Removed by giving policy links their own receiver variant and compiling the worker loop twice.
- **note** — Corrections made while building, each caught by a test: a first fairness test deadlocked itself (its threads held charges while waiting for more); budget peaks counted attempts that were taken back at an outer level; a deadlock report was overwritten by the errors of the waits it cancelled; the benchmark decoded frames before charging them, so 64 MiB of budget sat beside 314 MiB resident (fixed with `Cache::get_or_make`, which charges first).
- **note** — Not tested: Linux or any other machine; more than 128 nodes; budgets with external nodes or weighted branches (the code paths exist, no test); a node kept from growing by the expected-charge rule alone, separate from being held up (the scaler test fails with the gate off at its memory-bound assertion, before its worker-count one); abort while a key handoff is in progress.

### 05:40 · Budgets and keyed routing: additions after review
`session 85c9fe99` · `epoch-ticks` @ `6482c17` · [transcript](transcripts/2026-11-29--85c9fe99.jsonl)

Continuation of the 05:09 entry above. Nothing committed.

- **deviation** — The benchmark graph is not the one drawn in §9 of the requirements. It has a fourth node, `admit`, ahead of decode; the batch buffer is reserved there, not in reduce; and frames are charged through the frame cache, not through a charged link (the chunk link is the charged link).
  - why the reservation moved: a keyed worker that waits for a reservation in `start_key` stops reading its queue, and that queue holds the chunks of batches already open on the same worker, whose completion is what frees the budget. With enough batches open, every reduce worker waits and nothing can finish. Reserving where the batch enters the graph has no such cycle: the admitting node holds nothing else. The reservation travels with the batch (an `Arc` ticket) and the reducer takes it over on the batch's first chunk. OmniFrusta's colour pass should reserve a batch's candidate buffer at admission for the same reason.
  - why two parts of `candidates`: chunks in flight and batch buffers each have a budget of their own inside `candidates`, so admitted batches can never take the room the chunks need to reach the reducers.
- **note** — KEY-3 is shown for one producing thread only. In the benchmark and in colourization the keyed node is fed by a node with several workers, so the order of a key's items is not defined, and the requirement's remedy (epochs for ordering) is refused on keyed links. A reducer whose result depends on order has to order its items itself until keyed links work in epoch mode. The README says so.
- **note** — Answer to the inherited question "changing a bound while items are queued": a link's item and byte bounds are fixed at start. A budget's capacity can change at any time (`Budget::set_capacity`); charges held stay, a lower capacity holds back new charges until enough is released, and waiters are woken on a raise.
- **change** — A budget or pool kept the abort flag of every pipeline it had been used by, so one aborted run cancelled every later wait on a reused budget. The flags are now held weakly and a pipeline that is gone no longer counts. New test: a budget used by an aborted pipeline, then by a second one (`tests/budgets.rs`, 12 tests now).
- **note** — Limits added to the "not tested" list of the 05:09 entry: the deadlock watch sees only managed workers, so a charge held by an external node or an outside thread that is slower than the timeout, while every worker waits, fails a healthy pipeline with a deadlock report; graceful shutdown while a keyed node is rebalancing is not tested.
- **note** — Public API changes: `LinkSnapshot`, `NodeSnapshot` and `PiperSnapshot` have new fields; `NodeScalingState` has a new variant `MemoryBound`; `PiperError` has a new variant `BudgetDeadlock`; fixed mode now collects each node's processed count and time split (it collected nothing before).
- **test** — Final code, full suite: crossbeam and kanal 162 tests each, feeder 167, all passing. The keyed scaling test looped after the end-of-input fix: 40 runs on crossbeam, 20 on kanal, 20 on feeder, no failures. (A first attempt at the kanal and feeder loops ran nothing, because of a shell quoting slip, and was redone.)

### 12:43 · Budgets and keyed routing: open questions put to the user
`session 85c9fe99` · `epoch-ticks` @ `6482c17` · [transcript](transcripts/2026-11-29--85c9fe99.jsonl)

Continuation of the 05:09 and 05:40 entries above.

- **rebuttal** — I ended the report with the open questions as prose. User: "I think you need to start a questions round for your open questions". I then asked them one by one.
- **decision** — Design questions 6 (one link engine or two for cross-host links), 7 / DUR-1 (where the durable unit ledger lives) and 8 (budgets as built or a lighter profile on 8 GB boards): the user chose "Decide later" for all three. They stay open. My recommendations (separate path; a layer above Piper; measure on a board first) are not adopted.
- **decision** — The user chose "Commit and push": the work of the three entries goes on `epoch-ticks` as one commit and is pushed to `origin`.

## 2026-12-01

### 22:48 · Macro tests leaked their fixture crates into the temp dir
`session 2d60f7b4` · `fix/macro-test-tempdirs` @ `ee3cb58` · [transcript](transcripts/2026-12-01--2d60f7b4.jsonl)

Started from another session that found 220 leaked `piper_macro_test_<pid>_<case>_<n>` dirs (about 10 GB) in the macOS temp dir on 2026-11-29.

- **note** — Cause: `fixture_dir()` in `tests/macro.rs` created a fixture crate under `std::env::temp_dir()` for each of the four macro tests and nothing ever removed it. Each holds its own `cargo check --release` target dir, measured at 47 MB, all of it in `target/`.
- **decision** — `fixture_dir()` now returns a `FixtureDir` guard that removes the dir on drop, including when the test panics. `PIPER_KEEP_TEST_DIRS=1` keeps them for debugging. A hand-written guard, not `tempfile`, so no new dev-dependency. Not covered: a test process that is killed (Ctrl-C during the slow `cargo check`) still leaves its dir.
- **note** — Not changed: a shared `CARGO_TARGET_DIR` for the fixtures would cut the 47 MB and the build time, but the four tests would queue on cargo's build lock. The telemetry CSV tests in `tests/runtime.rs` and `tests/budgets.rs` remove their files on success and leak only on panic; the files are small.
- **test** — `cargo test --test macro`: 4 passed, no `piper*` entries left in `$TMPDIR`. With a forced panic after the `cargo check`, the dir was removed. With `PIPER_KEEP_TEST_DIRS=1` it was kept (then deleted by hand). Full default suite: all passed, 0 `piper*` entries in `$TMPDIR` before and after. No stale dirs were present to delete.

## 2026-12-02

### 03:31 · Status check of the budgets and keyed routing work; fix branch pushed
`session 304372fe` · `fix/macro-test-tempdirs` @ `9522ca9` · [transcript](transcripts/2026-12-02--304372fe.jsonl)

- **note** — Status as read from this ledger and git: the "now" items (MEM-1 to MEM-8, KEY-1 to KEY-3, OBS-1 to OBS-4, `budget_bench`) are in `ee3cb58` on `epoch-ticks`, pushed. Not built: MEM-7b, MEM-9, MEM-10, KEY-4, KEY-5, DIST, DUR. `master` is still `ae1ffb4` and has none of it; `epoch-ticks` has not been merged.
- **decision** — User: "Yes, push it". The uncommitted MEM-7b section of the requirements went in as `9522ca9` on `fix/macro-test-tempdirs`, and the branch (with the macro test cleanup `ed8c134`) was pushed to `origin`. No pull request opened, nothing merged.
