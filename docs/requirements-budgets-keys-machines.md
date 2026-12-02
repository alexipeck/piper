# Piper requirements: resource budgets, keyed routing, multiple machines

Status: requirements, 29 Nov 2026. Each requirement says what is needed, why, and how it is accepted. It does not choose an implementation. Section 10 lists the design questions left open.

Companion document: OmniFrusta `docs/processing-rework/colourization-at-scale-plan.md`, the first workload that needs these features. The OmniFrusta integration contract (`docs/processing-rework/piper-contract.md` §4) deferred byte-weighted links, bounded pools and durable queues. This document brings the first two forward and adds keyed routing and multi-machine execution.

## 1. Why

Piper today scales threads to keep a graph's slowest node fed. Its budget is processor time. That is the right budget when every item is small. It is the wrong one when items are large and memory is what runs out.

The OmniFrusta colourization of a real forest site (Site 1, 282 M LiDAR points, 3,300 fisheye photos) shows the failure that Piper has to prevent. The colouriser's block engine, which ran Site 1, does not use Piper. (Its older staged path, I-04 to I-06, has Piper nodes at the pinned revision `ae1ffb4`.) In the measured run on a 32-thread, 52 GB machine, every tile held all its decoded photos at once (~50 MB per photo, up to 33 GB for a tile). The tile driver therefore ran one tile at a time. The machine averaged 1.5 busy cores with 51 GB free. A scheduler that only counts threads cannot fix this: adding a worker to a node whose items are 25 MB frames adds 25 MB per item in flight, and nothing in the graph knows that.

Three capabilities are needed:

1. **Budgets.** Memory, and later GPU memory and decoder sessions, are bounded, and the graph runs as fast as the budget allows. Holding items in flight is what fills memory, so admission, backpressure, scaling and caches all have to account for the bytes they hold.
2. **Keyed routing.** Work that belongs together must reach the same worker, for example every candidate for a block of points reaching the reducer that owns the block. Work that can reuse a cache should prefer the worker holding it.
3. **Several machines.** One graph has to span hosts. Alexi will run large jobs over several computers, and the drone's own compute will be several networked boards. Units of work must be leased, survive the loss of a worker, and be routed with data locality in mind.

## 2. Workloads these requirements must serve

| Workload | Shape | What dominates |
|---|---|---|
| Colourization, colour pass (OmniFrusta) | For each batch of points: stream the batch's photos (decode → sample → candidates), then reduce per point | Frame memory (25.4 MB per decoded 2944×2880 RGB8 frame); candidate buffers (~16 B × ~38 per point); decode CPU; medoid reduce CPU |
| Colourization, visibility per batch | For each (batch, camera): gather the batch's points and the occluders in reach, project, build per-pixel depth layers, keep the visible pairs as a bit set in memory (nothing written to disk) | Projection CPU (≈100–150 G projections for Site 1); per-worker working set (~10 M rows) |
| Forest-sim tick (forestsim) | Fixed graph per tick, epochs, bit-identical results | Latency per tick; determinism (epoch mode already serves this) |
| Drone compute nodes | Several ARM boards (8–16 GB, ≥2.5 GbE), sensor streams in, shared state | Per-board memory; network bandwidth; a board dropping out |

Scale targets for colourization:

- Site 1 is 282 M points and 3,300 photos.
- A 13-minute flight with one JT128 gave ~850 M points. Two sensors double that, and longer flights with four triggered cameras add photos (the photo spacing in plan is 0.5 m).
- The design point is therefore ~2 B points and ~20,000 photos per job, spread over 2–4 machines.

## 3. What Piper has today (relevant facts)

Read from `src/lib.rs` at `adaabae` (`epoch-ticks` branch). `bounded_link`, epoch mode and flow scaling exist only on `epoch-ticks`. `master` and OmniFrusta's pinned revision `ae1ffb4` have neither bounded links nor flow scaling.

- **Bounded links count items, not bytes.** `bounded_link(link, capacity)` (lib.rs:2805). A 25 MB frame and a 16 B record count the same. Links are unbounded by default.
- **Reusable outputs are not a bound.** `with_reusable_output` takes a recycled value if one is waiting, and otherwise calls the factory again (lib.rs:1789–1797). An empty pool therefore allocates more; it never waits.
- **Flow scaling budgets processor time.** One core's worth per core; a node that mostly waits can get many threads (`global_worker_cap` defaults to 16 per core in that mode). Memory never enters the decision.
- **Forks share work.** Each item goes to exactly one branch. There is no routing by content, no broadcast and no multicast.
- **Single process.** External nodes let user code own a worker loop. Nothing crosses a process boundary.
- **No durability.** That was deliberate (piper-contract §4.3), and it stays a question here (§7).
- **Telemetry** covers link lengths, rates, worker counts, busy ratio, service time and backlog seconds. It records nothing about bytes, and nothing about why a worker is idle beyond queue states.

## 4. Budgets (memory first)

Priority: **now**. MEM-1 to MEM-8 are needed before the colourization colour pass can run on Piper.

**MEM-1 — Named budgets.**
- A pipeline declares one or more named budgets, each with a capacity: for example `frames = 16 GiB`, `candidates = 12 GiB`, `total = 40 GiB`.
- Budgets can nest: `frames` and `candidates` are both inside `total`. A charge counts against the budget it names and against every budget that contains it.
- Accepted when a nested charge is visible in both budgets' telemetry, and when exceeding either one blocks the charge.

**MEM-2 — Weighted items.**
- A link, or the type it carries, can give each item a weight in a named budget, through a weight function or a trait (`fn resident_bytes(&self) -> u64` is the obvious shape).
- An item holds its charge from the moment it is emitted until it is consumed. The consuming node's `process` returning counts as consumed, unless the node re-emits the item or keeps it in its own state (MEM-5).
- Accepted when the bytes in flight on a link equal the sum of the weights of its queued items, as checked by a test.

**MEM-3 — Byte-bounded links.**
- A link can be bounded by weight as well as count. A sender blocks while the link is over its weight bound and gives up on abort.
- An item heavier than the whole bound is admitted only when the link is empty. It is never refused, and it never deadlocks the link.
- Accepted with a test in which items of mixed sizes from 1 B to 100 MB never exceed the bound by more than one item.

**MEM-4 — Bounded pools.**
- A reusable-output pool can be given a maximum outstanding count and/or byte total.
- `acquire` waits when the pool is exhausted, and it is cancellation-aware. `try_acquire` and `acquire_timeout` exist alongside it.
- Pool memory is charged to a named budget for as long as the buffer exists, not only while it is leased.
- The current opportunistic behaviour (allocate when empty) stays available as an explicit mode.
- Accepted when a pool capped at N frames never holds more than N, and when abort releases every waiter within 100 ms.

**MEM-5 — Reservations for multi-part work.**
- A node can reserve a weight before starting an item whose working set is known in advance. A colour-pass batch knows its candidate buffer size from the visibility map before it begins.
- A reservation is all-or-nothing, so no item can hold half its needs while waiting for the rest.
- Reservations are fair: a large request waiting is not starved forever by a stream of small ones. The policy is a design question; an aging rule or a FIFO per budget are both acceptable.
- Node state that grows (a reducer's buffers) is charged through a reservation, or by resizing one.
- Accepted with a test in which one 10 GiB request and a stream of 1 MiB requests against a 12 GiB budget both make progress.

**MEM-6 — Scaling respects budgets.**
- Under any scaler, a node gets another worker only if that worker's expected charge fits the budget's headroom.
- The expected charge is measured (the mean and a high percentile of the weight a worker holds), not declared.
- A node blocked on a budget is reported as memory-bound (OBS-1) and is not grown.
- Flow scaling's planner treats each budget as one more constraint next to processor time: grow what the bottleneck needs, within both.
- Accepted on the benchmark in §8: with the frame budget halved, worker counts drop and throughput falls, but peak bytes stay within budget and nothing deadlocks.

**MEM-7 — Evictable caches.**
- A keyed cache (for example decoded frames by frame key) is a first-class budget consumer.
- Under pressure it is evicted, least recently used first unless told otherwise, before producers are made to wait.
- Entries currently borrowed by a worker are pinned and cannot be evicted. A cache can also be given a floor that it is not shrunk below.
- Hits, misses, evictions and bytes are reported.
- Accepted when a frame cache at 70% of the budget gives up space to a burst of candidate buffers, and when the hit rate is reported correctly.

**MEM-7b — Plan-driven cache** (later; OmniFrusta built its own for now).

The workload knows its future accesses. In colourization these are the per-batch camera lists. An LRU cache wastes that knowledge: on Site 1 it hit 37% where next-use eviction hits 78%. OmniFrusta measured this with its own frame cache, `framecache.rs`, which cut decodes from 20,619 to 11,585 and the run from 2,472 s to 1,731 s.

To host such a cache natively, Piper would need:

- **Next-use eviction** from a schedule the application supplies (key → future uses), with the use list updatable as work completes, and a way to strike off a key's planned use.
- **Refusable inserts:** an insert the cache may refuse when the entry would be evicted before its next use, rather than evicting something more useful.
- **Split claim, make and made**, so one producer job (decoding a GOP) can fill several keys, and other requesters wait for an entry that is being made rather than making it twice.
- **Charges that travel with an entry** that leaves at its last use while a consumer still holds it.
- **Never-waiting inserts for prefetch:** an insert that gives up rather than waits on the budget, so decoding ahead cannot block demand work.
- **Lower-priority jobs inside a node,** so prefetch work yields to demand work.

**MEM-8 — Progress guarantee.**
- The graph refuses to start if any node cannot hold at least one item's worth of every budget it needs.
- At run time, if every worker of every node is blocked on budgets or links for longer than a set time (default 10 s), the pipeline reports a budget deadlock. The report names the budgets, the holders and the waiters. It does not hang.
- Accepted with a test that sets up a known cycle (A holds frames and waits for candidates, while B holds candidates and waits for frames) and gets the diagnosis.

**MEM-9 — Budget from the machine** (later).
- A budget can be set from `MemAvailable` at start, with a floor and a fraction.
- Optionally it is adjusted as other processes on the host start and stop. The Desktop is shared with simulation flights, and those flights once OOM-killed 20 runs.
- Accepted when the budget shrinks as an external process allocates and grows back when it exits.

**MEM-10 — Other resources** (later).
- The same mechanism covers GPU memory, hardware decoder sessions (NVDEC), and any counted resource. The budget kind is generic and memory is one instance.
- Accepted when a GPU-sampling node and a decode node share a VRAM budget correctly.

Hard questions inherited from piper-contract §4.1. The design must answer each one:

- a wrong weight function;
- an item larger than the bound (answered in MEM-3);
- who owns a charge when an item is split, merged or re-emitted;
- `Arc`-shared data counted once, not per reference;
- changing a bound while items are queued;
- cancellation while a charge is held.

## 5. Keyed routing

Priority: **now** for KEY-1 to KEY-3. **Later** for KEY-4 and KEY-5.

**KEY-1 — Partitioned links.**
- A link can route by key: `key(&item) -> K` together with a partition function decides which worker of the consuming node receives the item. Every item with the same key reaches the same worker while the partitioning is unchanged.
- Use: candidates for a point range go to the worker that owns that range's reducer state. Frames for a batch go to the worker sampling that batch.
- Accepted when, in a test with 10,000 keys and 8 workers, every key's items reach exactly one worker.

**KEY-2 — Per-key state.**
- A partitioned node holds state per key. It is told when a key starts and when a key ends (for example, a batch's last camera has been sampled), so it can finish and emit that key's result and free its reservation.
- Accepted when a reducer gets exactly one start and one end per key, and frees all memory at the end.

**KEY-3 — Rebalancing.**
- When a partitioned node scales, keys move between workers. A moved key's state is handed over by the existing merge mechanism (`node_with_state_merge`) or by a per-key handoff. Items for that key wait during the handoff; they are not misdelivered.
- Partitioning that moves few keys when the worker count changes (consistent hashing or ranges) is preferred.
- Accepted when results under scaling are bit-identical to a run at a fixed worker count, with epochs used for ordering where order matters.

**KEY-4 — Affinity with stealing.**
- A softer mode: an item prefers the worker (or, under DIST, the host) that last handled its key or holds its cache entry. An idle worker may steal it after a delay or past a queue length.
- Use: batches whose cameras overlap go to the worker whose frame cache already holds most of those frames.
- Accepted when the cache hit rate rises against plain work-sharing and no worker sits idle while stealable work exists.

**KEY-5 — Broadcast and multicast.**
- A fork can send every item to all of its branches (broadcast), or to the set of keys an item names (multicast). Under MEM-2, one shared item is charged once.
- Use: one decoded frame needed by several batches in flight. The colour-pass plan does not depend on this; it is needed for photo-major variants.
- Accepted when a multicast frame is charged once and freed when its last consumer drops it.

## 6. Several machines

Priority: **later**, but the in-process design must not rule it out. DIST-1 and DIST-2 have to be considered when MEM and KEY are designed.

**DIST-1 — One graph over hosts.**
- Nodes are placed on hosts, by explicit placement or by a placement policy. Links between hosts use a network transport. Links within a host keep today's in-memory path at today's cost.
- Items that cross hosts implement a serialization trait. Large payloads cross by reference (a content hash or path plus a fetch), never by value through the control channel.

**DIST-2 — Work units with leases.**
- Cross-host work is a unit with an id. A worker host takes a lease on a unit and renews it with heartbeats.
- When a lease expires, the unit goes to another host. Results are committed by unit id, so a unit that runs twice (a slow worker that had been presumed dead) commits once. Delivery is at least once and commits are idempotent.
- Accepted when a test kills a worker process mid-unit: every unit completes exactly once in the output, and no partial output is visible.

**DIST-3 — Hosts that differ.**
- Each host declares its budgets (MEM-1, MEM-10), its cores, and its capabilities: GPU, NVDEC, local copy of dataset X.
- A node declares what it needs. Placement only uses hosts that qualify.
- The current fleet is a 32-thread x86 machine with an RTX 4080 SUPER, a laptop with an RTX 3080 Ti, a 10-core Mac, and later several ARM boards.

**DIST-4 — Locality.**
- Routing (KEY-4) works across hosts: a unit goes preferably to a host that already holds its inputs or cache.
- The cost of moving data (bytes over link bandwidth) is weighed against waiting for the preferred host.

**DIST-5 — Joining and leaving.**
- Hosts can join a running job and leave it. A clean leave hands back its leases; a host that dies loses them by expiry.

**DIST-6 — One view.**
- Telemetry from every host merges into one snapshot and one CSV log, identified by host.
- Abort and shutdown reach every host.

**DIST-7 — Transport and security.**
- The transport runs over the tailnet the machines already share.
- Authentication is at least a shared job token. The design names what it assumes.

## 7. Durability and restart

Priority: **decide now, build later.** The colourization plan needs restart safety: a Windows reboot once killed a run and stranded inputs. Restart safety needs four things:

- units with stable ids;
- results committed atomically (temporary file, then rename, then receipt);
- a record of which units are done;
- on restart, skipping done units and redoing the rest.

OmniFrusta can do all four outside Piper, around finite graph runs, as piper-contract §4.3 planned. With DIST-2, Piper will in any case need unit ids, leases and idempotent commits.

**DUR-1 (question for the design):** where should the durable unit ledger live: in Piper, in a layer above Piper that both OmniFrusta and the drone use, or per application? The requirement is the behaviour, not the location:

- after a crash or reboot, a job resumes with no completed unit redone (beyond a bounded number in flight);
- no input is ever moved or deleted;
- a unit counts as done only when its result and its receipt both exist.

## 8. Telemetry and diagnosis

Priority: **now**. Every MEM and KEY feature ships with its counters.

**OBS-1 — Why idle.**
- For each node, time is split into computing, waiting for input, blocked on output, blocked on a budget (named), blocked on a pool (named), and waiting for a key handoff.
- This is the number that would have shown the Site 1 run at one tile and 1.5 cores within its first minute.

**OBS-2 — Bytes.**
- For each budget: capacity, charged, reserved, peak, and wait time.
- For each link: bytes queued.
- For each cache: bytes, hits, misses, evictions.
- For each partitioned node: keys open, and bytes per key (mean and maximum).

**OBS-3 — Host totals.**
- Process RSS is sampled next to charged bytes, so an uncounted allocation shows up as the gap between them.

**OBS-4 — Same outputs as today.**
- The new counters appear in `get_telemetry()` and in the CSV log with the existing manifest.

## 9. Acceptance benchmark

`examples/budget_bench.rs` (new) is a synthetic, colourization-shaped graph:

```text
batches ──► decode (scalable, 20 ms CPU, emits 25 MB frame, frames budget)
        ──► sample (scalable, 5 ms per frame-batch pair, emits candidate chunks)
        ──► reduce (partitioned by batch key, reserves batch buffer, emits result at key end)
```

The benchmark is accepted when:

1. **Bounded.** With `frames = 2 GiB` and `candidates = 2 GiB`, peak charged bytes never exceed the budgets, and peak RSS stays within budgets + 15%.
2. **Fast when memory is plentiful.** With generous budgets, throughput is within 5% of the same graph built with unbounded links.
3. **Degrades without stopping.** Halving each budget reduces throughput, but nothing deadlocks and the OBS-1 split shows where the time went.
4. **Cache.** Batches with 80% frame overlap reach a frame-cache hit rate of at least 70% under KEY-4.
5. **Deadlock.** The deliberate cycle (MEM-8) is diagnosed within the timeout.
6. **Abort.** Abort while 100 workers are blocked on budgets returns within 200 ms.

## 10. Questions for the design

1. How budgets are managed: a central accountant, per-link counters, or both; how charges travel with items through `emit`; and the cost of each per item (today's per-hop cost is ~40–50 ns, and the item-count path must not get slower).
2. How weight functions are trusted: declared, sampled against allocator statistics, or both. What happens when a weight is wrong (OBS-3 shows the gap).
3. The fairness rule for reservations (MEM-5).
4. Whether keyed routing reuses the epoch machinery for ordering, or is independent of it.
5. Partitioning scheme and rebalancing cost (KEY-3).
6. Whether one engine covers in-process and cross-host links (DIST-1) or the two have separate paths; the in-process hot path must keep its speed.
7. Where the durable unit ledger lives (DUR-1).
8. Whether budgets and leases extend to the drone's compute nodes as they are, or need a lighter profile on 8 GB boards.

## 11. Not in scope

- Scientific rules of any application (OmniFrusta keeps its candidate, layer and reduce rules).
- Scheduling across unrelated pipelines on one host, beyond MEM-9's view of free memory.
- A general distributed database or message broker.
