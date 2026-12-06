require "spec"
require "../src/garnet-jobs"

private class SpecAtomicInt
  def initialize(initial : Int32 = 0)
    @value = Atomic(Int32).new(initial)
  end

  def add(delta : Int32) : Int32
    @value.add(delta, :relaxed)
  end

  def get : Int32
    @value.get(:acquire)
  end

  def set(val : Int32) : Nil
    @value.set(val, :release)
  end
end

private class SpecAtomicBool
  def initialize(initial : Bool = false)
    @value = Atomic(Bool).new(initial)
  end

  def get : Bool
    @value.get(:acquire)
  end

  def set(val : Bool) : Nil
    @value.set(val, :release)
  end
end

describe Garnet::FiberRWLock do
  it "allows concurrent readers and excludes writers" do
    lock = Garnet::FiberRWLock.new
    active = Atomic(Int32).new(0)
    peak = Atomic(Int32).new(0)
    in_write = Atomic(Bool).new(false)
    overlap_error = Atomic(Bool).new(false)

    Garnet::FiberGroup.run do |group|
      6.times do
        group.spawn do
          50.times do
            lock.read do
              overlap_error.set(true) if in_write.get(:acquire)
              cur = active.add(1, :acquire_release) + 1
              loop do
                prev = peak.get(:relaxed)
                break if cur <= prev
                _, ok = peak.compare_and_set(prev, cur, :relaxed, :relaxed)
                break if ok
              end
              Fiber.yield
              active.sub(1, :acquire_release)
            end
          end
        end
      end

      2.times do
        group.spawn do
          25.times do
            lock.write do
              overlap_error.set(true) if active.get(:acquire) > 0
              in_write.set(true, :release)
              Fiber.yield
              in_write.set(false, :release)
            end
          end
        end
      end
    end

    overlap_error.get.should be_false
    lock.active_readers.should eq(0)
    lock.writing?.should be_false
  end

  it "supports try_lock_read?, try_lock_write?, and reentrant writes" do
    lock = Garnet::FiberRWLock.new(reentrant: true)
    lock.try_lock_read?.should be_true
    lock.active_readers.should eq(1)
    lock.try_lock_write?.should be_false
    lock.unlock_read

    lock.try_lock_write?.should be_true
    lock.writing?.should be_true
    lock.try_lock_read?.should be_false
    lock.write do
      lock.writing?.should be_true
    end
    lock.unlock_write
    lock.writing?.should be_false
  end
end

describe Garnet::MpscQueue do
  it "preserves FIFO order for a single producer" do
    queue = Garnet::MpscQueue(Int32).new
    queue.empty?.should be_true
    queue.pop?.should be_nil

    100.times { |i| queue.push(i) }
    queue.empty?.should be_false
    queue.size_approx.should eq(100)

    drained = queue.drain_all
    drained.should eq((0...100).to_a)
    queue.empty?.should be_true
  end

  it "delivers every item pushed concurrently by multiple workers without loss" do
    queue = Garnet::MpscQueue(Int32).new
    producers = 8
    per_producer = 500
    jobs = Garnet::Jobs.new(4)

    begin
      jobs.parallel_for(producers, chunk_size: 1) do |range, _|
        range.each do |producer|
          base = producer * per_producer
          per_producer.times { |i| queue.push(base + i) }
        end
      end
    ensure
      jobs.close
    end

    seen = Array(Bool).new(producers * per_producer, false)
    count = 0
    queue.drain do |val|
      seen[val].should be_false
      seen[val] = true
      count += 1
    end

    count.should eq(producers * per_producer)
    seen.all?.should be_true
  end
end

describe Garnet::WorkStealingDeque do
  it "pops LIFO on owner end, steals FIFO on thief end, and grows dynamically" do
    deque = Garnet::WorkStealingDeque(Int32).new(8)
    deque.empty?.should be_true
    deque.pop_bottom?.should be_nil
    deque.steal?.should be_nil

    32.times { |i| deque.push_bottom(i) }
    deque.size.should eq(32)
    deque.steal?.should eq(0)
    deque.steal?.should eq(1)
    deque.pop_bottom?.should eq(31)
    deque.pop_bottom?.should eq(30)
    deque.size.should eq(28)
  end

  it "distributes items exactly once across owner and concurrent thieves" do
    total = 2000
    deque = Garnet::WorkStealingDeque(Int32).new(16)
    total.times { |i| deque.push_bottom(i) }

    counts = Array(SpecAtomicInt).new(total) { SpecAtomicInt.new(0) }
    jobs = Garnet::Jobs.new(4)

    begin
      futures = Array.new(4) do
        jobs.submit do
          while item = deque.steal?
            counts[item].add(1)
          end
        end
      end

      while item = deque.pop_bottom?
        counts[item].add(1)
      end

      futures.each(&.wait)
    ensure
      jobs.close
    end

    deque.empty?.should be_true
    counts.each(&.get.should(eq(1)))
  end
end

describe Garnet::SnapshotCell do
  it "publishes versioned snapshots wait-free across concurrent readers" do
    cell = Garnet::SnapshotCell(Int32).new(0)
    cell.load.should eq(0)
    cell.version.should eq(0_u64)

    cell.publish(42).should eq(1_u64)
    cell.load_versioned.should eq({42, 1_u64})

    cell.compare_and_publish(0_u64, 99).should be_false
    cell.compare_and_publish(1_u64, 99).should be_true
    cell.load.should eq(99)

    cell.update { |v| v + 1 }.should eq(3_u64)
    cell.load.should eq(100)

    monotone_ok = Atomic(Bool).new(true)
    done = Atomic(Bool).new(false)
    Garnet::FiberGroup.run do |group|
      3.times do
        group.spawn do
          last_ver = 0_u64
          until done.get(:acquire)
            val, ver = cell.load_versioned
            if ver < last_ver || val < 100
              monotone_ok.set(false)
            end
            last_ver = ver
            Fiber.yield
          end
        end
      end

      group.spawn do
        200.times do |i|
          cell.publish(100 + i)
          Fiber.yield
        end
        done.set(true, :release)
      end
    end

    monotone_ok.get.should be_true
    cell.load.should eq(299)
  end
end

describe "Garnet::Jobs DAG & FiberGroup" do
  it "executes a dependency DAG respecting all predecessor edges" do
    # Graph:
    #   0 -> 2, 3
    #   1 -> 3, 4
    #   2 -> 5
    #   3 -> 5
    #   4 -> 5
    successors = [
      [2, 3],
      [3, 4],
      [5],
      [5],
      [5],
      [] of Int32,
    ]
    in_degrees = [0, 0, 1, 2, 1, 3]
    predecessors = [
      [] of Int32,
      [] of Int32,
      [0],
      [0, 1],
      [1],
      [2, 3, 4],
    ]

    completed = Array(SpecAtomicBool).new(6) { SpecAtomicBool.new(false) }
    violation = Atomic(Bool).new(false)
    runs = Array(SpecAtomicInt).new(6) { SpecAtomicInt.new(0) }

    jobs = Garnet::Jobs.new(4)
    begin
      20.times do
        completed.each(&.set(false))
        runs.each(&.set(0))

        jobs.run_dag(6, successors, in_degrees) do |id|
          predecessors[id].each do |pred|
            violation.set(true) unless completed[pred].get
          end
          runs[id].add(1)
          completed[id].set(true)
        end

        runs.each(&.get.should(eq(1)))
      end
    ensure
      jobs.close
    end

    violation.get.should be_false
  end

  it "propagates exceptions in run_dag without hanging" do
    successors = [[1, 2], [3], [3], [] of Int32]
    in_degrees = [0, 1, 1, 2]
    jobs = Garnet::Jobs.new(2)
    begin
      expect_raises(Exception, "dag boom") do
        jobs.run_dag(4, successors, in_degrees) do |id|
          raise "dag boom" if id == 0
        end
      end
    ensure
      jobs.close
    end
  end

  it "detects cycles in run_dag" do
    successors = [[1], [0]]
    in_degrees = [1, 1]
    jobs = Garnet::Jobs.new(2)
    begin
      expect_raises(Garnet::Jobs::Error, /Cycle/) do
        jobs.run_dag(2, successors, in_degrees) { |_| }
      end
    ensure
      jobs.close
    end
  end

  it "runs tasks concurrently via run_all and FiberGroup" do
    sum = Atomic(Int32).new(0)
    jobs = Garnet::Jobs.new(2)
    begin
      tasks = Array(Proc(Nil)).new(10) { |i| -> { sum.add(i + 1, :relaxed); nil } }
      jobs.run_all(tasks)
    ensure
      jobs.close
    end
    sum.get.should eq(55)

    expect_raises(ArgumentError, "fiber fail") do
      Garnet::FiberGroup.run do |group|
        group.spawn { sum.add(1, :relaxed) }
        group.spawn { raise ArgumentError.new("fiber fail") }
      end
    end
  end

  {% if flag?(:preview_mt) && flag?(:execution_context) %}
    it "runs Garnet::OwnerThread on an Isolated execution context with FiberRWLock interop" do
      lock = Garnet::FiberRWLock.new
      caller_thread = Thread.current
      worker_thread : Thread? = nil
      channel = Channel(Int32).new(1)

      owner = Garnet::OwnerThread.new("spec-owner") do
        worker_thread = Thread.current
        lock.write do
          channel.send(42)
        end
      end

      channel.receive.should eq(42)
      owner.join
      owner.running?.should be_false
      worker_thread.should_not be_nil
      worker_thread.same?(caller_thread).should be_false
    end
  {% end %}
end
