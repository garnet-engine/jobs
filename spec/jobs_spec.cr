require "spec"
require "../src/garnet-jobs"

# The math shard defines Garnet::Math; ecs code inside `module Garnet` must
# write `::Math` to reach the standard library.
module Garnet::Math
end

describe Garnet::Jobs do
  it "reports parallelism only for multithreaded builds" do
    jobs = Garnet::Jobs.new(3)
    jobs.parallel?.should eq(Garnet::Jobs::PARALLEL)
    jobs.worker_count.should eq(Garnet::Jobs::PARALLEL ? 3 : 0)
    jobs.close
    jobs.parallel?.should be_false
  end

  it "visits every index exactly once across chunks" do
    jobs = Garnet::Jobs.new(4)
    # Each index belongs to one chunk, so plain writes don't race.
    hits = Array(Int32).new(10_000, 0)
    chunks = Array(Int32).new(Garnet::Jobs.chunk_count(10_000, 333), 0)
    jobs.parallel_for(10_000, chunk_size: 333) do |range, chunk|
      chunks[chunk] += 1
      range.each { |index| hits[index] += 1 }
    end
    hits.all?(1).should be_true
    chunks.all?(1).should be_true
  ensure
    jobs.try &.close
  end

  it "runs chunks in order on the caller without workers" do
    jobs = Garnet::Jobs.new(0)
    order = [] of Int32
    jobs.parallel_for(10, chunk_size: 3) { |range, chunk| order << chunk; range.size.should be <= 3 }
    order.should eq([0, 1, 2, 3])
    jobs.parallel?.should be_false
  end

  it "re-raises the first chunk failure after running chunks finish" do
    jobs = Garnet::Jobs.new(2)
    expect_raises(ArgumentError, "chunk 3") do
      jobs.parallel_for(100, chunk_size: 10) do |_range, chunk|
        raise ArgumentError.new("chunk 3") if chunk == 3
      end
    end
    # The pool keeps working after a failure.
    total = Atomic(Int32).new(0)
    jobs.parallel_for(100, chunk_size: 10) { |range, _| total.add(range.size) }
    total.get.should eq(100)
  ensure
    jobs.try &.close
  end

  it "nests parallel_for and futures without deadlocking a single worker" do
    jobs = Garnet::Jobs.new(1)
    total = Atomic(Int32).new(0)
    jobs.parallel_for(8, chunk_size: 1) do |_range, _chunk|
      jobs.parallel_for(8, chunk_size: 1) { total.add(1) }
      inner = jobs.submit { 2 }
      total.add(inner.wait)
    end
    total.get.should eq(8 * 8 + 8 * 2)
  ensure
    jobs.try &.close
  end

  it "returns future results and re-raises their failures" do
    jobs = Garnet::Jobs.new(2)
    futures = (1..20).map { |value| jobs.submit { value * value } }
    futures.sum(&.wait).should eq((1..20).sum { |value| value * value })
    futures.all?(&.done?).should be_true
    failing = jobs.submit { raise KeyError.new("missing"); 1 }
    expect_raises(KeyError, "missing") { failing.wait }
    jobs.submit { nil.as(String?) }.wait.should be_nil
  ensure
    jobs.try &.close
  end

  it "runs submissions inline once the queue is full instead of blocking" do
    jobs = Garnet::Jobs.new(1, capacity: 1)
    futures = Array.new(50) { |index| jobs.submit { index } }
    futures.map(&.wait).should eq((0...50).to_a)
  ensure
    jobs.try &.close
  end

  it "try_submit never runs the job on the caller and reports a full queue" do
    jobs = Garnet::Jobs.new(1, capacity: 1)
    caller = Fiber.current
    unless jobs.parallel?
      ran = false
      jobs.try_submit { ran = true }.should be_nil
      ran.should be_false
      next
    end
    # Fiber-aware waits throughout: with CRYSTAL_WORKERS=1, legacy
    # -Dpreview_mt runs the worker on this thread, so it only gets to run
    # while this fiber yields.
    gate = Mutex.new
    started = Atomic(Bool).new(false)
    running, queued = gate.synchronize do
      # The single worker takes the first job and blocks on the gate; the
      # second fills the queue; the third has nowhere to go.
      first = jobs.try_submit { started.set(true); gate.synchronize { Fiber.current.same?(caller) } }
      first.should_not be_nil
      until started.get
        Fiber.yield
      end
      second = jobs.try_submit { Fiber.current.same?(caller) }
      second.should_not be_nil
      jobs.try_submit { 3 }.should be_nil
      first.not_nil!.done?.should be_false
      second.not_nil!.done?.should be_false
      {first.not_nil!, second.not_nil!}
    end
    # `join` never runs a still-queued job on the caller, unlike `wait`.
    running.join.should be_false
    queued.join.should be_false
  ensure
    jobs.try &.close
  end

  it "try_submit and join re-raise failures, and try_submit rejects work after close" do
    jobs = Garnet::Jobs.new(2)
    if future = jobs.try_submit { raise KeyError.new("missing"); 1 }
      expect_raises(KeyError, "missing") { future.wait }
    else
      jobs.parallel?.should be_false
    end
    jobs.submit { 6 }.join.should eq(6)
    expect_raises(KeyError, "joined") { jobs.submit { raise KeyError.new("joined"); 1 }.join }
    jobs.close
    expect_raises(Garnet::Jobs::ClosedError) { jobs.try_submit { 1 } }
  end

  it "dispatches without waiting and finishes on wait" do
    jobs = Garnet::Jobs.new(2)
    hits = Array(Int32).new(1000, 0)
    batch = jobs.dispatch(1000, chunk_size: 10) { |range, _| range.each { |index| hits[index] += 1 } }
    batch.chunks.should eq(100)
    batch.done?.should be_true unless jobs.parallel? # inline runs inside dispatch
    batch.wait
    batch.done?.should be_true
    hits.all?(1).should be_true
    jobs.dispatch(0, chunk_size: 4) { raise "never" }.wait
    failing = jobs.dispatch(4, chunk_size: 1) { |_, chunk| raise "chunk #{chunk}" if chunk == 2 }
    expect_raises(Exception, "chunk 2") { failing.wait }
  ensure
    jobs.try &.close
  end

  it "gives concurrently running jobs distinct worker indices" do
    jobs = Garnet::Jobs.new(3)
    busy = Array(Atomic(Int32)).new(jobs.worker_count + 1) { Atomic(Int32).new(0) }
    clashes = Atomic(Int32).new(0)
    seen = Atomic(Int32).new(0)
    jobs.parallel_for(400, chunk_size: 1) do
      index = jobs.worker_index
      seen.add(1) unless 0 <= index <= jobs.worker_count
      cell = busy.to_unsafe + index
      clashes.add(1) if cell.value.add(1) != 0
      100.times { Thread.yield }
      cell.value.sub(1)
    end
    clashes.get.should eq(0)
    seen.get.should eq(0)
    jobs.worker_index.should eq(jobs.worker_count)
  ensure
    jobs.try &.close
  end

  it "times worker activity only while profiling" do
    jobs = Garnet::Jobs.new(2)
    jobs.stats.should eq(Garnet::Jobs::Stats.new(0_i64, Time::Span.zero))
    jobs.submit { 1 }.wait
    jobs.stats.completed.should eq(0)
    jobs.profiling = true
    futures = Array.new(8) { jobs.submit { sleep 1.millisecond; 1 } }
    futures.sum(&.wait).should eq(8)
    stats = jobs.stats
    if Garnet::Jobs::PARALLEL
      # Workers ran at least one of them; the rest ran on the caller.
      stats.completed.should be > 0
      stats.busy.should be >= 1.millisecond
    else
      stats.completed.should eq(0)
      stats.busy.should eq(Time::Span.zero)
    end
  ensure
    jobs.try &.close
  end

  it "rejects work after close" do
    jobs = Garnet::Jobs.new(2)
    jobs.close
    jobs.close
    jobs.closed?.should be_true
    expect_raises(Garnet::Jobs::ClosedError, /is closed/) { jobs.submit { 1 } }
    expect_raises(Garnet::Jobs::ClosedError) { jobs.parallel_for(10, chunk_size: 2) { } }
  end

  it "validates its arguments" do
    expect_raises(ArgumentError) { Garnet::Jobs.new(-1) }
    jobs = Garnet::Jobs.new(0)
    expect_raises(ArgumentError, /chunk_size/) { jobs.parallel_for(10, chunk_size: 0) { } }
    Garnet::Jobs.chunk_count(0, 4).should eq(0)
    Garnet::Jobs.chunk_count(9, 4).should eq(3)
  end

  {% if flag?(:preview_mt) && !flag?(:execution_context) %}
    it "keeps legacy -Dpreview_mt workers off the caller's thread and apart" do
      total_threads = Garnet::LegacyMT.thread_count
      others = total_threads - 1
      # A plain `spawn` picks its thread from how many fibers this thread
      # started before, so sweep every phase modulo thread_count.
      total_threads.times do |earlier|
        earlier.times { spawn { } }
        Fiber.yield
        jobs = Garnet::Jobs.new(3)
        seen = [] of Thread
        lock = Mutex.new
        arrived = Atomic(Int32).new(0)
        futures = Array.new(jobs.worker_count) do
          jobs.try_submit do
            lock.synchronize { seen << Thread.current }
            arrived.add(1)
            # Hold this worker until every worker has a job, so each runs one.
            until arrived.get == jobs.worker_count
              Fiber.yield
            end
          end.not_nil!
        end
        futures.each(&.join)
        jobs.close
        seen.size.should eq(3)
        if others > 0
          seen.none?(&.same?(Thread.current)).should be_true
          seen.uniq.size.should eq(::Math.min(3, others))
        end
      end
    end

    it "never pins a 1-worker legacy -Dpreview_mt pool onto the caller's thread" do
      total_threads = Garnet::LegacyMT.thread_count
      next if total_threads < 2
      caller = Thread.current
      # Regression for CI hangs: sweeping every prior spawn phase ensures a
      # blocking OS mutex on the caller never deadlocks a 1-worker pool.
      total_threads.times do |earlier|
        earlier.times { spawn { } }
        Fiber.yield
        jobs = Garnet::Jobs.new(1, capacity: 1)
        gate = Thread::Mutex.new
        started = Atomic(Bool).new(false)
        future = gate.synchronize do
          submitted = jobs.try_submit { started.set(true); gate.synchronize { Thread.current.same?(caller) } }
          submitted.should_not be_nil
          until started.get
            Thread.yield
          end
          submitted.not_nil!
        end
        future.join.should be_false
        jobs.close
      end
    end
  {% end %}

  # Legacy -Dpreview_mt may run with CRYSTAL_WORKERS=1, so only execution
  # contexts guarantee extra threads.
  {% if flag?(:execution_context) %}
    it "uses a shared Parallel context when burst wakeups are available and isolated workers otherwise" do
      jobs = Garnet::Jobs.new(4, name: "spec.parallel.pool")
      begin
        seen_contexts = Set(Fiber::ExecutionContext).new
        lock = Thread::Mutex.new
        futures = Array.new(16) do
          jobs.submit do
            lock.synchronize { seen_contexts << Fiber.current.execution_context }
          end
        end
        futures.each(&.join)
        seen_contexts.should_not be_empty
        {% if Fiber::ExecutionContext::Parallel.has_method?(:scale_up) %}
          ctx = jobs.execution_context.should_not be_nil
          ctx.name.should eq("spec.parallel.pool")
          ctx.capacity.should eq(4)
          seen_contexts.to_a.should eq([ctx])
        {% else %}
          jobs.execution_context.should be_nil
          seen_contexts.each { |ctx| ctx.should be_a(Fiber::ExecutionContext::Isolated) }
        {% end %}
      ensure
        jobs.close
      end
    end

    it "fans out CPU bursts across multiple OS threads immediately after workers park" do
      jobs = Garnet::Jobs.new(4, name: "spec.burst.fanout")
      begin
        # Warm up and let all workers park between frames.
        jobs.submit { 1 }.join
        sleep 20.milliseconds

        threads = Set(UInt64).new
        lock = Thread::Mutex.new
        jobs.parallel_for(32, chunk_size: 1) do |_range, _chunk|
          deadline = Time.instant + 3.milliseconds
          x = 0_u64
          while Time.instant < deadline
            x &+= 1
          end
          lock.synchronize { threads << Thread.current.object_id }
        end
        # Caller + multiple worker threads (not collapsed onto 1 worker thread).
        threads.size.should be >= 3
      ensure
        jobs.close
      end
    end

    it "drains worker release queues and only retires dedicated threads on close" do
      released = Atomic(Int32).new(0)
      owners = [] of Thread
      lock = Thread::Mutex.new
      jobs = Garnet::Jobs.new(2)
      futures = Array.new(8) do
        jobs.submit do
          lock.synchronize { owners << Thread.current }
          Garnet::ReleaseQueue.current.enqueue { released.add(1); nil }
          nil
        end
      end
      futures.each(&.join)
      workers = owners.reject(&.same?(Thread.current)).uniq!
      workers.should_not be_empty
      workers.each { |thread| Garnet::ReleaseQueue.for(thread).retired?.should be_false }
      jobs.close
      # Futures the queue couldn't take ran on this thread.
      Garnet::ReleaseQueue.drain_current
      released.get.should eq(8)
      workers.each do |thread|
        Garnet::ReleaseQueue.for(thread).retired?.should eq(!Garnet::Jobs::SCALABLE_CONTEXT)
      end
    end

    it "spreads heavy chunks over more than one thread" do
      jobs = Garnet::Jobs.new(3)
      threads = Set(UInt64).new
      lock = Mutex.new
      sink = Atomic(Int64).new(0)
      5.times do
        jobs.parallel_for(64, chunk_size: 1) do |_range, _chunk|
          value = 0.0
          200_000.times { |step| value = Math.sin(value + step) }
          sink.add(value.to_i64)
          lock.synchronize { threads << Thread.current.object_id }
        end
        break if threads.size > 1
      end
      threads.size.should be > 1
    ensure
      jobs.try &.close
    end
  {% end %}
end

describe "Garnet::Jobs wake-up" do
  it "reaches more workers than the caller wakes directly" do
    jobs = Garnet::Jobs.new(6)
    jobs.spin = Time::Span.zero # every worker starts parked
    owners = Array(Int32).new(64, -1)
    jobs.parallel_for(64, chunk_size: 1) do |_range, chunk|
      owners[chunk] = jobs.worker_index
      # Long enough that recruited workers arrive before the caller is done.
      # Yielding lets workers that share a thread with this chunk's runner
      # (legacy -Dpreview_mt with fewer threads than workers) take chunks too.
      deadline = Time.instant + 2.milliseconds
      while Time.instant < deadline
        Fiber.yield
      end
    end
    owners.all?(&.>=(0)).should be_true
    helpers = owners.uniq.count(&.<(jobs.worker_count))
    if Garnet::Jobs::PARALLEL
      # The caller wakes one worker; the rest are recruited by workers.
      helpers.should be > Garnet::Jobs::CALLER_FAN_OUT
    else
      helpers.should eq(0)
    end
  ensure
    jobs.try &.close
  end

  it "runs work with spinning workers and with spinning disabled" do
    {Time::Span.zero, 5.milliseconds}.each do |spin|
      jobs = Garnet::Jobs.new(3)
      jobs.spin = spin
      20.times do |round|
        total = Atomic(Int32).new(0)
        jobs.parallel_for(400, chunk_size: 10) { |range, _| total.add(range.size) }
        total.get.should eq(400)
        jobs.submit { round * 2 }.wait.should eq(round * 2)
        sleep 1.millisecond if round.even? # let workers park or keep spinning
      end
      # A recruit entry whose chunks were all claimed stays queued until
      # a worker drains it; the busy count must still return to zero.
      deadline = Time.instant + 1.second
      until jobs.idle? || Time.instant > deadline
        sleep 100.microseconds
      end
      jobs.idle?.should be_true
      jobs.close
    end
  end

  it "finishes queued futures and joins parked and spinning workers on close" do
    jobs = Garnet::Jobs.new(4)
    jobs.spin = 1.millisecond
    futures = Array.new(32) { |index| jobs.submit { index + 1 } }
    sleep 5.milliseconds # some workers park, others still spin
    jobs.close
    futures.sum(&.wait).should eq((1..32).sum)
    jobs.closed?.should be_true
  end

  it "steals nested worker-submitted futures across peers without losing work" do
    jobs = Garnet::Jobs.new(4, capacity: 256)
    stolen = Atomic(Int32).new(0)
    parent = jobs.submit do
      parent_worker = jobs.worker_index
      children = Array.new(64) do |i|
        jobs.submit do
          stolen.add(1) if jobs.worker_index != parent_worker && jobs.worker_index < jobs.worker_count
          sleep 200.microseconds if Garnet::Jobs::PARALLEL
          i + 1
        end
      end
      children.sum(&.wait)
    end
    parent.wait.should eq((1..64).sum)
    stolen.get.should be > 0 if Garnet::Jobs::EXECUTION_CONTEXTS
    deadline = Time.instant + 1.second
    until jobs.idle? || Time.instant > deadline
      sleep 100.microseconds
    end
    jobs.idle?.should be_true
  ensure
    jobs.try &.close
  end
end
