# garnet-jobs

Garnet's threading and garbage-collection runtime primitives. It depends on
nothing else in Garnet, so lower-level shards (content, physics, audio) can
use it without the ECS. `require "garnet-ecs"` also loads it.

- `Garnet::Jobs`: the shared, bounded worker pool (`parallel_for`,
  `dispatch`/`Batch`, `submit`/`Future`, `try_submit` (never runs inline;
  returns `nil` when there are no workers or the queue is full),
  `Future#join` (waits without running the job here), `worker_index`,
  `idle?`). `Jobs::Task` plus `dispatch(task, count, chunk_size:)` is the
  reusable, allocation-free form of `dispatch` for hot native task systems
  (Box2D). With `profiling = true`, workers time what they run and
  `stats` returns the cumulative `completed` count and `busy` time, which
  profiling builds sample per frame.
- `Garnet::Pipeline(T)`: hands one value per frame to a consumer on its own
  owner thread, with back-pressure.
- `Garnet::CommandQueue(T)`: a bounded, lock-free, allocation-free
  single-producer single-consumer ring.
- `Garnet::MpscQueue(T)`: an unbounded, wait-free multi-producer / lock-free
  single-consumer FIFO queue (Vyukov MPSC), designed for parallel ECS command
  buffers and network packet handoff.
- `Garnet::WorkStealingDeque(T)`: a lock-free, dynamically growing Chase-Lev
  work-stealing deque (owner LIFO, concurrent thief FIFO).
- `Garnet::SnapshotCell(T)`: wait-free single-writer / multi-reader atomic
  snapshot publication (single atomic acquire load, zero locks on reads).
- `Garnet::OwnerThread`: dedicated OS thread backed by Crystal's
  `Fiber::ExecutionContext::Isolated` (for render loops, audio mixing, asset
  decoding, and editor background jobs) that automatically retires its
  `Garnet::ReleaseQueue` on exit. Requires `-Dpreview_mt -Dexecution_context`
  on native targets.
- `Garnet::FiberRWLock`: fiber-aware reader-writer lock wrapping Crystal's
  `Sync::RWLock` (lock-free uncontended reader fast path; yields fibers on
  contention across `Parallel`, `Concurrent`, and `Isolated` execution
  contexts).
- `Garnet::Jobs#run_dag`, `Garnet::Jobs#run_all`, and `Garnet::FiberGroup`:
  lock-free dependency DAG execution on the worker pool and scoped multi-fiber
  fan-out (reusing a shared `Fiber::ExecutionContext::Parallel` under
  `-Dpreview_mt -Dexecution_context`).
- `Garnet::ReleaseQueue`: native releases deferred from GC finalizers to the
  resource's owner thread. An owner thread calls `Garnet::ReleaseQueue.retire`
  as it exits: leftover releases run, its registry entry goes away, and later
  releases for it run wherever they are finalized. With
  `-Dexecution_context`, `Pipeline` consumers and isolated `Jobs` workers
  retire their threads on exit. On runtimes with `Parallel#scale_up` the
  workers share one parallel context and drain the queues before parking
  and on exit, leaving pooled threads available for reuse.
- `Garnet::GCRuntime`: bdwgc scheduling switches (automatic collection on
  and off, explicit and unmapping collections, parallel marker start-up,
  `GC_do_blocking`), native-memory pressure accounting and a non-allocating
  pause probe.

See `docs/threading.md` and `docs/gc.md` for the design and measurements.

Parallelism needs `-Dpreview_mt -Dexecution_context`; without those flags
every job runs inline on the caller with the same results.

```crystal
require "garnet-jobs"

jobs = Garnet::Jobs.shared
jobs.parallel_for(items.size, chunk_size: 256) do |range, _chunk|
  range.each { |index| results[index] = decode(items[index]) }
end
```
