require "spec"
require "../src/garnet-jobs/rw_lock"

describe Garnet::RWLock do
  it "allows multiple OS reader threads to hold the read lock concurrently" do
    lock = Garnet::RWLock.new
    active = Atomic(Int32).new(0)
    peak = Atomic(Int32).new(0)
    entered = Atomic(Int32).new(0)
    threads = Array(Thread).new(4) do
      Thread.new do
        lock.read do
          cur = active.add(1) + 1
          entered.add(1)
          loop do
            seen = peak.get
            break if cur <= seen
            _, ok = peak.compare_and_set(seen, cur)
            break if ok
          end
          deadline = Time.instant + 1.second
          # A raw `Thread` has no execution context, so it can't use the
          # fiber `sleep`; sleep the OS thread instead.
          while entered.get < 4 && Time.instant < deadline
            Thread.sleep(1.millisecond)
          end
          active.sub(1)
        end
      end
    end
    threads.each &.join
    peak.get.should eq(4)
  end

  it "enforces writer exclusivity against concurrent readers and writers" do
    lock = Garnet::RWLock.new
    value = 0_i64
    writer_active = Atomic(Int32).new(0)
    reader_active = Atomic(Int32).new(0)
    violations = Atomic(Int32).new(0)

    writers = Array(Thread).new(2) do
      Thread.new do
        200.times do
          lock.write do
            violations.add(1) if reader_active.get > 0
            w = writer_active.add(1) + 1
            violations.add(1) if w != 1
            value += 1
            writer_active.sub(1)
          end
        end
      end
    end

    readers = Array(Thread).new(4) do
      Thread.new do
        400.times do
          lock.read do
            reader_active.add(1)
            violations.add(1) if writer_active.get > 0
            _ = value
            reader_active.sub(1)
          end
        end
      end
    end

    writers.each &.join
    readers.each &.join
    violations.get.should eq(0)
    value.should eq(400_i64)
  end
end
