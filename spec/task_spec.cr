require "spec"
require "../src/garnet-jobs"

module Garnet::Math
end

# Adds `factor` to each index's slot; chunk failures are opt-in.
private class AddTask < Garnet::Jobs::Task
  property hits : Slice(Int32) = Slice(Int32).empty
  property factor = 1
  property fail_chunk = -1

  def run(range : Range(Int32, Int32), chunk : Int32) : Nil
    raise "chunk #{chunk} failed" if chunk == @fail_chunk
    range.each { |index| @hits[index] += @factor }
  end
end

# Records which worker index ran each chunk, holding chunks briefly so they
# overlap.
private class IndexTask < Garnet::Jobs::Task
  property! jobs : Garnet::Jobs
  property indices : Slice(Int32) = Slice(Int32).empty

  def run(range : Range(Int32, Int32), chunk : Int32) : Nil
    @indices[chunk] = jobs.worker_index
    value = 0.0
    20_000.times { |step| value += step }
    @indices[chunk] = -1 if value < 0
  end
end

describe Garnet::Jobs::Task do
  it "visits every index exactly once and can be dispatched again" do
    jobs = Garnet::Jobs.new(4)
    task = AddTask.new
    task.idle?.should be_true
    hits = Slice(Int32).new(10_000, 0)
    task.hits = hits
    10.times do |round|
      jobs.dispatch(task, hits.size, chunk_size: 97).should be(task)
      task.wait
      task.done?.should be_true
      hits.all?(round + 1).should be_true
      # Idle once every queue entry is gone; workers drop them promptly.
      until task.idle?
        Fiber.yield
      end
    end
    task.chunks.should eq(Garnet::Jobs.chunk_count(10_000, 97))
  ensure
    jobs.try &.close
  end

  it "runs to completion inside dispatch without workers" do
    jobs = Garnet::Jobs.new(0)
    task = AddTask.new
    task.hits = Slice(Int32).new(10, 0)
    jobs.dispatch(task, 10, chunk_size: 3)
    task.done?.should be_true
    task.idle?.should be_true
    task.hits.all?(1).should be_true
    task.wait
  end

  it "treats an empty range as already done" do
    jobs = Garnet::Jobs.new(2)
    task = AddTask.new
    jobs.dispatch(task, 0, chunk_size: 8)
    task.done?.should be_true
    task.chunks.should eq(0)
    task.wait
  ensure
    jobs.try &.close
  end

  it "help runs unclaimed chunks without waiting for running ones" do
    jobs = Garnet::Jobs.new(0)
    task = AddTask.new
    task.hits = Slice(Int32).new(4, 0)
    task.arm(4, 1)
    task.unclaimed?.should be_true
    task.help
    task.unclaimed?.should be_false
    task.done?.should be_true
    task.hits.all?(1).should be_true
  end

  it "re-raises the first chunk failure from wait and resets on the next dispatch" do
    jobs = Garnet::Jobs.new(2)
    task = AddTask.new
    task.hits = Slice(Int32).new(100, 0)
    task.fail_chunk = 3
    jobs.dispatch(task, 100, chunk_size: 10)
    expect_raises(Exception, "chunk 3 failed") { task.wait }
    until task.idle?
      Fiber.yield
    end
    task.fail_chunk = -1
    jobs.dispatch(task, 100, chunk_size: 10)
    task.wait
  ensure
    jobs.try &.close
  end

  it "refuses a task that is still running and a closed pool" do
    jobs = Garnet::Jobs.new(0)
    task = AddTask.new
    task.hits = Slice(Int32).new(4, 0)
    task.arm(4, 1) # armed, not finished
    expect_raises(Garnet::Jobs::Error, /before it finished/) { jobs.dispatch(task, 4, chunk_size: 1) }
    task.help
    expect_raises(ArgumentError, /chunk_size/) { jobs.dispatch(task, 4, chunk_size: 0) }
    jobs.close
    expect_raises(Garnet::Jobs::ClosedError) { jobs.dispatch(task, 4, chunk_size: 1) }
  end

  it "gives overlapping chunks distinct worker indices" do
    jobs = Garnet::Jobs.new(3)
    task = IndexTask.new
    task.jobs = jobs
    task.indices = Slice(Int32).new(64, -2)
    jobs.dispatch(task, 64, chunk_size: 1)
    task.wait
    task.indices.all? { |index| 0 <= index <= jobs.worker_count }.should be_true
    task.indices.count(jobs.worker_count).should be > 0 unless Garnet::Jobs::PARALLEL
  ensure
    jobs.try &.close
  end

  it "dispatches, helps and waits without allocating once warmed up" do
    jobs = Garnet::Jobs.new(3)
    tasks = Array.new(4) { AddTask.new }
    hits = Slice(Int32).new(4096, 0)
    tasks.each &.hits = hits
    round = ->(count : Int32) do
      count.times do
        tasks.each do |task|
          until task.idle?
            Fiber.yield
          end
          jobs.dispatch(task, hits.size, chunk_size: 256)
        end
        tasks.each &.wait
      end
      nil
    end
    round.call(200) # warm up lazily-initialized runtime state
    GC.collect
    before = GC.stats.total_bytes
    round.call(2000)
    allocated = GC.stats.total_bytes - before
    # 8000 dispatches: even 8 bytes each would show up as 64 KB.
    allocated.should be < 4096
  ensure
    jobs.try &.close
  end
end
