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
