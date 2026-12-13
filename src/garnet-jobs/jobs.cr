require "wait_group"
require "./legacy_mt"
require "./work_stealing_deque"

# Base class for errors raised by Garnet's engine-level APIs.
class Garnet::Error < Exception
end

module Garnet
  # A shared, bounded pool of worker threads for short CPU jobs.
  #
  # Engine subsystems (parallel queries, physics tasks, asset decoding,
  # culling) share one pool instead of starting their own threads, so the
  # process never runs more busy threads than the machine has cores.
  #
  # ```
  # jobs = world.jobs # the World's pool, or `Jobs.shared`
  #
  # # A parallel for over index chunks. The caller works too and returns
  # # after every chunk has finished.
  # jobs.parallel_for(items.size, chunk_size: 256) do |range, _chunk|
  #   range.each { |index| results[index] = decode(items[index]) }
  # end
  #
  # # A background job with a result.
  # future = jobs.submit { File.read(path) }
  # bytes = future.wait
  # ```
  #
  # Parallelism needs the compiler flags `-Dpreview_mt -Dexecution_context`
  # (see `docs/threading.md`). Without them every job runs inline on the
  # calling thread, in submission order, with the same results and errors,
  # so code never needs a separate single-threaded path.
  #
  # Jobs must not touch the `World` (except inside `World#par_query`, which
  # enforces its own rules) and must not block on locks held by the thread
  # that waits for them. Waiting is deadlock free: a thread that waits for
  # unfinished work runs that work itself.
  class Jobs
    # Reports misuse of a job pool.
    class Error < Garnet::Error
    end

    # Raised when work is submitted to a closed pool.
    class ClosedError < Error
    end

    # True when the program was compiled with Crystal multithreading
    # (`-Dpreview_mt`), so a pool can run jobs on worker threads.
    PARALLEL = {{ flag?(:preview_mt) }}

    # True when the program also uses execution contexts
    # (`-Dexecution_context`), the recommended threading mode.
    EXECUTION_CONTEXTS = {{ flag?(:execution_context) }}

    # A shared parallel scheduler needs explicit burst wakeups to fan out
    # work within a single frame. Older runtimes use isolated workers.
    {% if flag?(:execution_context) && Fiber::ExecutionContext::Parallel.has_method?(:scale_up) %}
      SCALABLE_CONTEXT = true
    {% else %}
      SCALABLE_CONTEXT = false
    {% end %}

    # Default number of items below which `World#par_query` runs on the
    # calling thread. See `docs/threading.md` for the measurements.
    DEFAULT_SEQUENTIAL_THRESHOLD = 8192

    # Default `#spin`: how long an idle worker polls before parking. Keeps
    # back-to-back dispatches (such as Box2D's per-step tasks) allocation-free
    # and wake-free under `-Dexecution_context`, where each worker can
    # run on its own thread. Zero under legacy `-Dpreview_mt`,
    # where workers may share threads with other fibers.
    DEFAULT_SPIN = {{ flag?(:execution_context) ? "50.microseconds".id : "Time::Span.zero".id }}

    # Default smallest chunk handed to one worker by `World#par_query`.
    DEFAULT_MIN_CHUNK_SIZE = 512

    @@shared : Jobs?

    # Returns the process-wide pool, creating it on first use with
    # `default_worker_count` workers. Call it from the main thread first.
    def self.shared : Jobs
      @@shared ||= new
    end

    # Returns the process-wide pool if something already created it, without
    # creating it.
    def self.shared? : Jobs?
      @@shared
    end

    # Reports whether this build can run jobs in parallel.
    def self.parallel_available? : Bool
      PARALLEL
    end

    # Returns the worker count a new pool uses by default: one less than the
    # available CPUs (the calling thread also runs jobs), at least one and at
    # most 15. Honours `CRYSTAL_WORKERS`. Returns 0 without `-Dpreview_mt`,
    # or when legacy `-Dpreview_mt` runs with a single thread.
    def self.default_worker_count : Int32
      {% if flag?(:execution_context) %}
        (Fiber::ExecutionContext.default_workers_count - 1).clamp(1, 15)
      {% elsif flag?(:preview_mt) %}
        # Legacy MT runs CRYSTAL_WORKERS scheduler threads, one of which is
        # the main thread; workers go on the others (see `LegacyMT`).
        (LegacyMT.thread_count - 1).clamp(0, 15)
      {% else %}
        0
      {% end %}
    end

    # Number of worker threads. Zero means every job runs inline.
    getter worker_count : Int32
    # Item count below which `World#par_query` runs on the calling thread.
    property sequential_threshold : Int32 = DEFAULT_SEQUENTIAL_THRESHOLD
    # Smallest chunk `World#par_query` hands to a worker when no
    # `chunk_size:` is given.
    property min_chunk_size : Int32 = DEFAULT_MIN_CHUNK_SIZE
    # Returns the pool's name, used for its execution context.
    getter name : String

    # How long an idle worker keeps polling for work before it parks. A
    # parallel call that arrives within this window finds its helpers awake
    # instead of paying a wake-up. `Time::Span.zero` parks at once.
    property spin : Time::Span = DEFAULT_SPIN

    # Cumulative worker activity, read with `#stats`.
    #
    # *completed* counts work items workers finished and *busy* is the time
    # they spent running them, summed over workers. Work the calling thread
    # runs itself is not included: it shows up in the caller's own timing.
    record Stats, completed : Int64, busy : Time::Span

    # Whether workers time the work they run, for `#stats`. Off by default;
    # when on, each work item a worker takes costs two clock reads and two
    # atomic adds. Profiling builds turn it on.
    property? profiling = false

    # Bounded global injection FIFO for submissions from non-worker threads,
    # guarded by `@guard`. Worker threads push/pop lock-free on their own
    # `WorkStealingDeque(Work)` and steal FIFO from peers.
    @ring : Array(Work?)
    @deques : Array(WorkStealingDeque(Work))
    @head = 0
    @capacity : Int32
    # Entries in `@ring` (global injection queue).
    @global_pending = Atomic(Int32).new(0)
    # Total queued entries across `@ring` and all worker `@deques`.
    @pending = Atomic(Int32).new(0)
    # Spin lock for `@ring`, `@head` and `@sleepers`. Critical sections are
    # a few instructions; a pthread mutex under contention from spinning
    # workers made each `#submit` cost microseconds.
    @guard = Atomic(Int32).new(0)
    @closed = Atomic(Bool).new(false)
    # Work items handed to workers and not yet finished by them.
    @busy = Atomic(Int32).new(0)
    # Idle workers that are polling for work instead of parking.
    @spinners = Atomic(Int32).new(0)
    # Parked workers by index, guarded by `@guard`, and each worker's bell.
    @sleepers : Array(Int32)
    @sleepers_count = Atomic(Int32).new(0)
    @bells : Array(Channel(Nil))
    @exited : WaitGroup
    @worker_fibers = [] of Fiber?
    {% if flag?(:execution_context) %}
      # The shared `Parallel` execution context backing this pool's workers,
      # or `nil` for isolated workers or when `@worker_count == 0`.
      getter execution_context : Fiber::ExecutionContext::Parallel? = nil
    {% end %}
    @completed = Atomic(Int64).new(0)
    @busy_nanoseconds = Atomic(Int64).new(0)

    # Creates a pool with *workers* threads and room for *capacity* queued
    # jobs. Builds without `-Dpreview_mt` ignore *workers* and run inline.
    #
    # Prefer `Jobs.shared` or the World's pool (`World#jobs`); a second pool
    # competes with the first for the same cores.
    def initialize(workers : Int32 = Jobs.default_worker_count, *, capacity : Int32 = 256, @name : String = "garnet.jobs")
      raise ArgumentError.new("Jobs needs zero or more workers, got #{workers}") if workers < 0
      raise ArgumentError.new("Jobs needs a positive queue capacity, got #{capacity}") if capacity < 1
      @worker_count = PARALLEL ? workers : 0
      @capacity = capacity
      @ring = Array(Work?).new(capacity, nil)
      @deques = Array(WorkStealingDeque(Work)).new(@worker_count) { WorkStealingDeque(Work).new }
      @sleepers = Array(Int32).new(@worker_count)
      # Capacity 1, and only rung by whoever removed the worker from
      # `@sleepers`, so ringing never blocks.
      @bells = Array(Channel(Nil)).new(@worker_count) { Channel(Nil).new(1) }
      @exited = WaitGroup.new(@worker_count)
      start_workers
    end

    # Reports whether jobs can run on worker threads.
    def parallel? : Bool
      @worker_count > 0 && !closed?
    end

    # Reports whether `#close` has run.
    def closed? : Bool
      @closed.get(:acquire)
    end

    # Returns the number of queued or running work items handed to workers
    # (futures and dispatched batches the caller hasn't finished itself).
    def busy : Int32
      ::Math.max(@busy.get(:acquire), 0)
    end

    # Work items finished by workers and their summed run time since the pool
    # started, while `#profiling?` was on. Subtract two snapshots for a
    # frame's share.
    def stats : Stats
      Stats.new(@completed.get(:relaxed), @busy_nanoseconds.get(:relaxed).nanoseconds)
    end

    # Reports whether no worker has queued or running work. `GCPolicy`
    # collects only when the pool is idle, so a collection never suspends a
    # worker mid-job.
    def idle? : Bool
      busy == 0
    end

    # Runs the block over `0...count` split into chunks of *chunk_size*
    # items, yielding each chunk's index range and chunk number. Chunks run on
    # workers and on the calling thread; the call returns after all chunks
    # have finished.
    #
    # If a chunk raises, chunks that have not started are skipped and the
    # first exception is re-raised here once running chunks finish.
    #
    # ```
    # sums = Array.new(Jobs.chunk_count(values.size, 1024), 0.0)
    # jobs.parallel_for(values.size, chunk_size: 1024) do |range, chunk|
    #   range.each { |index| sums[chunk] += values[index] }
    # end
    # total = sums.sum # deterministic: per-chunk sums combine in order
    # ```
    def parallel_for(count : Int32, *, chunk_size : Int32, &block : Range(Int32, Int32), Int32 -> Nil) : Nil
      raise ArgumentError.new("parallel_for needs a positive chunk_size, got #{chunk_size}") if chunk_size < 1
      return if count <= 0
      chunks = Jobs.chunk_count(count, chunk_size)
      if chunks == 1 || !parallel?
        check_open
        chunks.times do |chunk|
          start = chunk * chunk_size
          block.call(start...::Math.min(start + chunk_size, count), chunk)
        end
        return
      end
      batch = Batch.new(count, chunk_size, chunks, block)
      start(batch, ::Math.min(@worker_count, chunks - 1))
      batch.wait
    end

    # Starts running the block over `0...count` in chunks of *chunk_size* on
    # worker threads and returns a `Batch` without waiting. Call `Batch#wait`
    # to help finish the remaining chunks and wait for the rest.
    #
    # Use it to overlap work, or to back a native task system such as
    # Box2D's `enqueueTask`/`finishTask` callbacks. Without workers the block
    # runs to completion before `#dispatch` returns. Prefer `#parallel_for`
    # when the caller would wait right away.
    def dispatch(count : Int32, *, chunk_size : Int32, &block : Range(Int32, Int32), Int32 -> Nil) : Batch
      raise ArgumentError.new("dispatch needs a positive chunk_size, got #{chunk_size}") if chunk_size < 1
      check_open
      batch = Batch.new(::Math.max(count, 0), chunk_size, Jobs.chunk_count(count, chunk_size), block)
      if parallel?
        start(batch, ::Math.min(@worker_count, batch.chunks))
      else
        batch.work
      end
      batch
    end

    # Starts *task* over `0...count` in chunks of *chunk_size* and returns it
    # without waiting, like the block form of `#dispatch` but without
    # allocating: the work is `Task#run`, and the task object is reused.
    #
    # Call `Task#wait` (or `Task#help`) to finish it. Raises `Error` if *task*
    # is not `Task#idle?`, `ClosedError` after `#close`. Without workers the
    # task runs to completion before this returns.
    #
    # ```
    # class Scale < Garnet::Jobs::Task
    #   property values = [] of Float32
    #   property factor = 1_f32
    #
    #   def run(range : Range(Int32, Int32), chunk : Int32) : Nil
    #     range.each { |index| @values[index] *= @factor }
    #   end
    # end
    #
    # task = Scale.new # once
    # task.values = data
    # jobs.dispatch(task, data.size, chunk_size: 1024) # every frame
    # task.wait
    # ```
    def dispatch(task : Task, count : Int32, *, chunk_size : Int32) : Task
      raise ArgumentError.new("dispatch needs a positive chunk_size, got #{chunk_size}") if chunk_size < 1
      check_open
      raise Error.new("Jobs::Task dispatched again before it finished; wait for it or use another task") unless task.idle?
      task.arm(::Math.max(count, 0), chunk_size)
      if parallel?
        start(task, ::Math.min(@worker_count, task.chunks))
      else
        task.work
      end
      task
    end

    # Returns the current fiber's worker number: `0...worker_count` inside a
    # pool worker, otherwise `worker_count`.
    #
    # Two jobs running at the same time never share a number as long as only
    # one non-worker thread (normally the World thread) uses the pool at
    # once. Native task systems use it to pick per-worker scratch space, for
    # example Box2D's `workerIndex` with `workerCount = worker_count + 1`.
    def worker_index : Int32
      current = Fiber.current
      @worker_fibers.each_with_index { |fiber, index| return index if current.same?(fiber) }
      @worker_count
    end

    # Returns how many chunks `#parallel_for` makes for *count* items.
    def self.chunk_count(count : Int32, chunk_size : Int32) : Int32
      return 0 if count <= 0
      (count + chunk_size - 1) // chunk_size
    end

    # Runs the block on a worker and returns a `Future` for its result.
    #
    # Without workers, or when the queue is full, the block runs now on the
    # calling thread, so submission never blocks and the queue stays bounded.
    # Raises `ClosedError` after `#close`.
    def submit(&block : -> T) : Future(T) forall T
      check_open
      future = Future(T).new(block)
      future.work unless parallel? && offer(future)
      future
    end

    # Queues the block for a worker and returns its `Future`, or returns
    # `nil` when the pool has no workers or its queue is full.
    #
    # Unlike `#submit` it never runs the block on the calling thread, so a
    # caller that must stay responsive (the World thread starting asset
    # decodes, for example) can fall back to other work or try again later.
    # Waiting on the returned future still runs the job on the waiting thread
    # if no worker has started it. Raises `ClosedError` after `#close`.
    #
    # ```
    # if future = jobs.try_submit { decode(bytes) }
    #   pending << future
    # else
    #   retry_next_frame << bytes
    # end
    # ```
    def try_submit(&block : -> T) : Future(T)? forall T
      check_open
      return nil unless parallel?
      future = Future(T).new(block)
      future if offer(future)
    end

    # Stops the workers after they finish their current job. Queued futures
    # still complete: waiting on one runs it on the waiting thread.
    #
    # Repeated calls have no effect. `Jobs.shared` should stay open for the
    # life of the process.
    def close : Nil
      _, swapped = @closed.compare_and_set(false, true, :acquire_release, :acquire)
      return unless swapped
      parked = locked do
        list = @sleepers.dup
        @sleepers.clear
        @sleepers_count.set(0, :release)
        list
      end
      parked.each { |index| @bells[index].send(nil) }
      {% if SCALABLE_CONTEXT %}
        @execution_context.try(&.scale_up) unless parked.empty?
      {% end %}
      @exited.wait
      {% if SCALABLE_CONTEXT %}
        @execution_context.try(&.resize(1))
      {% end %}
    end

    private def check_open : Nil
      raise ClosedError.new("Jobs pool #{@name.inspect} is closed. Install a new pool (World#jobs = Garnet::Jobs.new) or keep using Garnet::Jobs.shared") if closed?
    end

    # Helpers the submitting thread wakes itself; each woken worker wakes up
    # to `RECRUIT_FAN_OUT` more. See `#start`.
    CALLER_FAN_OUT = 1
    # :ditto:
    RECRUIT_FAN_OUT = 2

    # Wants *helpers* workers on the chunked *work*, waking them as a tree.
    #
    # Waking a parked worker costs its waker a few microseconds (a channel
    # send plus a condition-variable signal), and the worker starts about
    # 10 µs later. Waking 15 workers one after the other kept the caller
    # from its own chunks for 35-60 µs, so a `par_query` over 20k entities
    # was slower than `query`. Now the caller wakes `CALLER_FAN_OUT`
    # workers and starts on its chunks, and each worker that picks the work
    # up wakes up to `RECRUIT_FAN_OUT` more while chunks remain unclaimed.
    private def start(work : Chunked, helpers : Int32) : Nil
      work.want_helpers(helpers)
      recruit(work, CALLER_FAN_OUT)
    end

    private def recruit(work : Chunked, fan_out : Int32) : Nil
      fan_out.times do
        break unless work.take_helper
        break unless offer(work)
      end
    end

    # Reserves one slot in the bounded total queue (`@pending <= @capacity`).
    # Returns the new total pending count (`>= 1`), or `0` if closed or full.
    private def reserve_pending_slot : Int32
      current = @pending.get(:acquire)
      loop do
        return 0 if closed? || current >= @capacity
        current, won = @pending.compare_and_set(current, current + 1, :sequentially_consistent, :acquire)
        return current + 1 if won
      end
    end

    # Queues *work* without blocking or allocating. Returns false when the
    # queue is full or closed.
    #
    # Worker threads push lock-free onto their own `WorkStealingDeque`;
    # non-worker threads (e.g. the World thread) inject into the bounded
    # global ring. Wakes a parked worker only when no idle worker is spinning.
    private def offer(work : Work) : Bool
      @busy.add(1, :acquire_release)
      work.enqueued
      index = worker_index
      queued = if index < @worker_count
                 slot = reserve_pending_slot
                 @deques[index].push_bottom(work) if slot > 0
                 slot
               else
                 offer_global(work)
               end
      if queued == 0
        work.dequeued
        @busy.sub(1, :acquire_release)
        return false
      end
      wake if @spinners.get(:sequentially_consistent) < queued
      true
    end

    private def offer_global(work : Work) : Int32
      locked do
        slot = reserve_pending_slot
        next 0 if slot == 0
        global_count = @global_pending.get(:relaxed)
        @ring[(@head + global_count) % @capacity] = work
        @global_pending.set(global_count + 1, :release)
        slot
      end
    end

    # Rings one parked worker's bell, if any worker is parked.
    private def wake : Nil
      return if @sleepers_count.get(:sequentially_consistent) == 0
      index = locked do
        if popped = @sleepers.pop?
          @sleepers_count.sub(1, :relaxed)
          popped
        end
      end
      return unless index
      @bells[index].send(nil)
      {% if SCALABLE_CONTEXT %}
        if ctx = @execution_context
          active_workers = @worker_count - @sleepers_count.get(:relaxed)
          # Pass `active_workers + 1` (clamped internally to `capacity` by
          # `Parallel#wake_scheduler`) to compensate for Crystal 1.22's
          # `scale_up` + `wake_scheduler` double-subtracting `@spinning`.
          ctx.scale_up(to: active_workers + 1) if active_workers > 1
        end
      {% end %}
    end

    private def locked(&)
      until @guard.swap(1, :acquire) == 0
        while @guard.get(:relaxed) != 0
          Intrinsics.pause
        end
      end
      begin
        yield
      ensure
        @guard.set(0, :release)
      end
    end

    # Takes work for worker *index*: local LIFO deque first (lock-free), then
    # the global injection queue, then lock-free FIFO stealing from peers.
    private def take?(index : Int32) : Work?
      if work = @deques[index].pop_bottom?
        @pending.sub(1, :acquire_release)
        return work
      end
      if @global_pending.get(:acquire) > 0
        work = locked do
          global_count = @global_pending.get(:relaxed)
          next nil if global_count == 0
          item = @ring[@head]
          @ring[@head] = nil
          @head = (@head + 1) % @capacity
          @global_pending.set(global_count - 1, :release)
          @pending.sub(1, :acquire_release)
          item
        end
        return work if work
      end
      return nil if @worker_count <= 1 || @pending.get(:relaxed) == 0
      1.upto(@worker_count - 1) do |offset|
        victim = (index + offset) % @worker_count
        if work = @deques[victim].steal?
          @pending.sub(1, :acquire_release)
          return work
        end
      end
      nil
    end

    private def start_workers : Nil
      return if @worker_count == 0
      @worker_fibers = Array(Fiber?).new(@worker_count, nil)
      {% if SCALABLE_CONTEXT %}
        # Single `Parallel` execution context for all workers of this pool.
        # Bursts fan out immediately via `Parallel#scale_up` in `#wake`,
        # avoiding Crystal's 100 ms `SYSMON` slow-parallelism ramp.
        context = Fiber::ExecutionContext::Parallel.new(@name, @worker_count)
        @execution_context = context
        @worker_count.times do |index|
          @worker_fibers[index] = context.spawn(name: "#{@name}.#{index}") do
            worker_loop(index)
          end
        end
      {% elsif flag?(:execution_context) %}
        @worker_count.times do |index|
          Fiber::ExecutionContext::Isolated.new("#{@name}.#{index}") do
            @worker_fibers[index] = Fiber.current
            worker_loop(index)
          end
        end
      {% elsif flag?(:preview_mt) %}
        # Workers go round-robin on the scheduler threads other than this
        # one, never on the thread that waits for them while another sits
        # idle. A plain `spawn` could do both; see `LegacyMT`.
        @worker_count.times do |index|
          LegacyMT.spawn("#{@name}.#{index}", index) do
            @worker_fibers[index] = Fiber.current
            worker_loop(index)
          end
        end
      {% end %}
    end

    private def worker_loop(index : Int32) : Nil
      loop do
        if work = take?(index)
          recruit(work, RECRUIT_FAN_OUT) if work.is_a?(Chunked)
          if profiling?
            started = Time.instant
            work.work
            @busy_nanoseconds.add((Time.instant - started).total_nanoseconds.to_i64, :relaxed)
            @completed.add(1, :relaxed)
          else
            work.work
          end
          work.dequeued
          @busy.sub(1, :acquire_release)
        elsif closed?
          # Queued work (including an in-flight push_bottom) drains before exit.
          break if @pending.get(:acquire) == 0
          Intrinsics.pause
        else
          park(index)
        end
      end
    ensure
      {% if flag?(:execution_context) %}
        begin
          {% if SCALABLE_CONTEXT %}
            # The shared thread may be reused by a different pool.
            Garnet::ReleaseQueue.drain_current
          {% else %}
            Garnet::ReleaseQueue.retire
          {% end %}
        rescue ex
          # A failed release must not keep `#close` from joining the worker.
          ex.inspect_with_backtrace(STDERR)
        end
      {% end %}
      @exited.done
    end

    # Polls for `#spin`, then parks this worker until `#offer` or `#close`
    # rings its bell, unless work arrived in between.
    private def park(index : Int32) : Nil
      if @spin > Time::Span.zero
        @spinners.add(1, :sequentially_consistent)
        found = Jobs.spin_until(@spin) { @pending.get(:relaxed) > 0 || closed? }
        @spinners.sub(1, :sequentially_consistent)
        return if found
      end
      parked = locked do
        @sleepers << index
        @sleepers_count.add(1, :sequentially_consistent)
        if @pending.get(:sequentially_consistent) > 0 || closed?
          @sleepers.pop
          @sleepers_count.sub(1, :relaxed)
          false
        else
          true
        end
      end
      if parked
        {% if flag?(:execution_context) %}
          # Drain before suspending on the channel so thread-affine releases
          # run on the same OS thread before a Parallel scheduler can migrate
          # this fiber elsewhere.
          Garnet::ReleaseQueue.drain_current
        {% end %}
        @bells[index].receive
      end
    end

    # :nodoc:
    abstract class Work
      # Runs this work's available part on the current thread. Never raises.
      abstract def work : Nil

      # :nodoc:
      # Called before this work is put on the queue.
      def enqueued : Nil
      end

      # :nodoc:
      # Called after a worker has run this work's queue entry (or when a send
      # failed).
      def dequeued : Nil
      end
    end

    # :nodoc:
    # Work split into chunks that several threads claim. Tracks how many
    # more workers `Jobs#start` still wants to wake for it.
    module Chunked
      @helpers = Atomic(Int32).new(0)

      abstract def unclaimed? : Bool

      def want_helpers(count : Int32) : Nil
        @helpers.set(count, :release)
      end

      # Claims one helper wake-up, while chunks remain unclaimed.
      def take_helper : Bool
        wanted = @helpers.get(:acquire)
        while wanted > 0 && unclaimed?
          wanted, taken = @helpers.compare_and_set(wanted, wanted - 1, :acquire_release, :acquire)
          return true if taken
        end
        false
      end
    end

    # A reusable parallel-for for hot paths that must not allocate, such as
    # native task systems (Box2D's `enqueueTask`) called many times per frame.
    #
    # Subclass it, implement `#run`, create it once and start it with
    # `Jobs#dispatch(task, count, chunk_size:)` as often as needed. Starting,
    # helping and waiting allocate nothing. Store per-dispatch inputs in the
    # subclass's own fields before dispatching.
    #
    # A task can be dispatched again once it is `#idle?`: finished, waited
    # for, and no longer referenced by the pool's queue. Chunks may run on
    # pool workers and on whichever thread calls `#help` or `#wait`.
    #
    # Unlike `Batch#wait`, `#wait` spins (then yields the fiber) instead of
    # parking, because tasks are expected to be short.
    abstract class Task < Work
      include Chunked
      @count = 0
      @chunk_size = 1
      @chunks = 0
      @next = Atomic(Int32).new(0)
      @remaining = Atomic(Int32).new(0)
      # Queue entries referencing this task that no worker has finished.
      @references = Atomic(Int32).new(0)
      @failed = Atomic(Bool).new(false)
      @error : Exception? = nil

      # Runs the chunk numbered *chunk* covering *range*. Called on pool
      # workers and on threads that help or wait.
      abstract def run(range : Range(Int32, Int32), chunk : Int32) : Nil

      # Returns the number of chunks of the current (or last) dispatch.
      def chunks : Int32
        @chunks
      end

      # Reports whether every chunk of the current dispatch has finished.
      def done? : Bool
        @remaining.get(:acquire) == 0
      end

      # Reports whether the task can be dispatched again: it has finished
      # and no queue entry still refers to it.
      def idle? : Bool
        done? && @references.get(:acquire) == 0
      end

      # Reports whether some chunk has not been claimed by any thread yet.
      def unclaimed? : Bool
        @next.get(:relaxed) < @chunks
      end

      # Runs chunks nobody has claimed on this thread and returns without
      # waiting for chunks running elsewhere. Never raises.
      def help : Nil
        work
      end

      # Runs unclaimed chunks on this thread, waits for the rest, then
      # re-raises the first chunk failure, if any.
      def wait : Nil
        work
        spins = 0
        until done?
          if spins < 256
            Intrinsics.pause
            spins += 1
          else
            Fiber.yield
          end
        end
        if @failed.get(:acquire)
          raise @error.not_nil!
        end
      end

      # :nodoc:
      def arm(count : Int32, chunk_size : Int32) : Nil
        @count = count
        @chunk_size = chunk_size
        @chunks = Jobs.chunk_count(count, chunk_size)
        @failed.set(false, :relaxed)
        @error = nil
        @next.set(0, :relaxed)
        # Publishes the fields above to the threads that claim chunks.
        @remaining.set(@chunks, :release)
      end

      # :nodoc:
      def work : Nil
        while (chunk = @next.add(1, :acquire_release)) < @chunks
          unless @failed.get(:relaxed)
            start = chunk * @chunk_size
            begin
              run(start...::Math.min(start + @chunk_size, @count), chunk)
            rescue ex
              _, first = @failed.compare_and_set(false, true, :acquire_release, :relaxed)
              @error = ex if first
            end
          end
          @remaining.sub(1, :acquire_release)
        end
      end

      # :nodoc:
      def enqueued : Nil
        @references.add(1, :acquire_release)
      end

      # :nodoc:
      def dequeued : Nil
        @references.sub(1, :acquire_release)
      end
    end

    # Chunks started by `Jobs#dispatch` or `Jobs#parallel_for`.
    class Batch < Work
      include Chunked

      # Returns the number of chunks.
      getter chunks : Int32

      @next = Atomic(Int32).new(0)
      @remaining : Atomic(Int32)
      @failed = Atomic(Bool).new(false)
      @error : Exception? = nil
      @done = WaitGroup.new(1)

      # :nodoc:
      def initialize(@count : Int32, @chunk_size : Int32, @chunks : Int32, @block : Proc(Range(Int32, Int32), Int32, Nil))
        @remaining = Atomic(Int32).new(@chunks)
        @done.done if @chunks == 0
      end

      # :nodoc:
      def work : Nil
        while (chunk = @next.add(1, :relaxed)) < @chunks
          unless @failed.get(:relaxed)
            start = chunk * @chunk_size
            begin
              @block.call(start...::Math.min(start + @chunk_size, @count), chunk)
            rescue ex
              _, first = @failed.compare_and_set(false, true, :acquire_release, :relaxed)
              @error = ex if first
            end
          end
          @done.done if @remaining.sub(1, :acquire_release) == 1
        end
      end

      # Reports whether every chunk has finished.
      def done? : Bool
        @remaining.get(:acquire) == 0
      end

      # :nodoc:
      def unclaimed? : Bool
        @next.get(:relaxed) < @chunks
      end

      # Runs chunks no worker has started yet on this thread, waits for the
      # others, then re-raises the first chunk failure, if any.
      #
      # Chunks are short, so it first spins for up to `SPIN_WAIT` before
      # parking: waking a parked World thread from a worker takes tens of
      # microseconds, longer than most remaining chunks.
      def wait : Nil
        work
        Jobs.spin_until(SPIN_WAIT) { done? }
        @done.wait
        if @failed.get(:acquire)
          raise @error.not_nil!
        end
      end
    end

    # How long `Future#wait` spins for a running job before parking.
    FUTURE_SPIN_WAIT = 20.microseconds

    # How long `Batch#wait` spins for running chunks before parking.
    SPIN_WAIT = 200.microseconds

    # Spins (with a CPU pause hint) until the block returns true or *limit*
    # passes. Returns the block's last result.
    protected def self.spin_until(limit : Time::Span, &) : Bool
      return true if yield
      deadline = Time.instant + limit
      loop do
        64.times do
          Intrinsics.pause
          return true if yield
        end
        return false if Time.instant >= deadline
      end
    end

    # The result of a job started with `Jobs#submit`.
    class Future(T) < Work
      private PENDING = 0
      private RUNNING = 1
      private DONE    = 2

      @state = Atomic(Int32).new(PENDING)
      @value : T? = nil
      @error : Exception? = nil
      @done = WaitGroup.new(1)

      # :nodoc:
      def initialize(@block : Proc(T))
      end

      # :nodoc:
      def work : Nil
        _, claimed = @state.compare_and_set(PENDING, RUNNING, :acquire, :relaxed)
        return unless claimed
        begin
          @value = @block.call
        rescue ex
          @error = ex
        ensure
          @state.set(DONE, :release)
          @done.done
        end
      end

      # Reports whether the job has finished, successfully or not.
      def done? : Bool
        @state.get(:acquire) == DONE
      end

      # Returns the job's result, waiting for it to finish. Runs the job on
      # this thread if no worker has started it yet. Re-raises the job's
      # exception.
      def wait : T
        work
        Jobs.spin_until(FUTURE_SPIN_WAIT) { done? }
        @done.wait
        if error = @error
          raise error
        end
        @value.as(T)
      end

      # Waits for a worker to finish the job and returns its result, without
      # ever running the job on this thread. Re-raises the job's exception.
      #
      # Use it when the job must not run on the waiting thread, for example
      # because it takes a lock this thread holds. Every future returned by
      # `Jobs#submit` or `Jobs#try_submit` finishes without help (workers
      # drain the queue even after `Jobs#close`), so this never waits forever
      # on a job nobody will run.
      def join : T
        @done.wait
        if error = @error
          raise error
        end
        @value.as(T)
      end

      # Returns the result if the job has finished, otherwise `nil`.
      # Re-raises the job's exception.
      def value? : T?
        wait if done?
      end
    end
  end
end
