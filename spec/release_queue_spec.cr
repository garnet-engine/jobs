require "spec"
require "../src/garnet-jobs"

# Owns a fake native handle released through the owner's ReleaseQueue.
private class FakeNative
  @@released = Atomic(Int32).new(0)
  class_getter release_threads = [] of UInt64
  class_getter lock = Thread::Mutex.new

  @owner : Thread
  @handle : Int32

  def self.released : Int32
    @@released.get
  end

  def self.count_release : Nil
    @@released.add(1)
  end

  def initialize(@handle : Int32)
    @owner = Thread.current
  end

  def finalize
    handle = @handle
    Garnet::ReleaseQueue.for(@owner).enqueue do
      FakeNative.lock.synchronize { FakeNative.release_threads << Thread.current.object_id }
      FakeNative.count_release
      handle
      nil
    end
  end
end

describe Garnet::ReleaseQueue do
  it "runs releases enqueued from another thread only when the owner drains" do
    owner = Thread.current
    queue = Garnet::ReleaseQueue.for(owner)
    queue.drain
    ran_on = [] of UInt64
    Thread.new("release-producer") do
      Garnet::ReleaseQueue.for(owner).enqueue { ran_on << Thread.current.object_id; nil }
    end.join
    ran_on.should be_empty
    queue.size.should eq(1)
    Garnet::ReleaseQueue.drain_current.should eq(1)
    ran_on.should eq([owner.object_id])
    queue.empty?.should be_true
  end

  it "refuses to drain from a thread that isn't the owner" do
    queue = Garnet::ReleaseQueue.current
    error = nil
    Thread.new("release-intruder") do
      begin
        queue.drain
      rescue ex
        error = ex
      end
    end.join
    error.should be_a(Garnet::Error)
  end

  it "counts failing releases without stopping the drain" do
    queue = Garnet::ReleaseQueue.current
    queue.drain
    ran = 0
    queue.enqueue { raise "boom" }
    queue.enqueue { ran += 1; nil }
    queue.drain.should eq(2)
    ran.should eq(1)
    queue.failures.should be >= 1
    queue.last_error.try(&.message).should eq("boom")
  end

  it "defers finalizer-triggered releases from a collection on another thread to the owner" do
    owner = Thread.current.object_id
    Garnet::ReleaseQueue.drain_current
    before = FakeNative.released
    # Allocate in a helper so no stack slot keeps the objects alive.
    make = -> { 2000.times { |index| FakeNative.new(index) }; nil }
    make.call
    # Collect (and therefore run finalizers) on a different thread.
    Thread.new("collector") { 3.times { GC.collect } }.join
    FakeNative.released.should eq(before)
    drained = Garnet::ReleaseQueue.drain_current
    drained.should be > 0
    FakeNative.released.should eq(before + drained)
    FakeNative.lock.synchronize { FakeNative.release_threads.uniq }.should eq([owner])
  end

  it "retires an exiting owner thread: drains, unregisters, then runs releases at once" do
    ran = [] of String
    queue = nil.as(Garnet::ReleaseQueue?)
    retired_count = 0
    registered_inside = 0
    owner = Thread.new("release-owner") do
      own = Garnet::ReleaseQueue.current
      queue = own
      own.enqueue { ran << "queued"; nil }
      registered_inside = Garnet::ReleaseQueue.registered
      retired_count = Garnet::ReleaseQueue.retire
    end
    owner.join
    retired_count.should eq(1)
    ran.should eq(["queued"])
    Garnet::ReleaseQueue.registered.should eq(registered_inside - 1)

    old = queue
    fail("the owner thread never reported its queue") unless old
    old.retired?.should be_true
    # A finalizer still holding the old queue runs its release immediately.
    old.enqueue { ran << "late"; nil }
    ran.should eq(["queued", "late"])
    old.empty?.should be_true

    # Looking the thread up again doesn't re-register it.
    again = Garnet::ReleaseQueue.for(owner)
    again.same?(old).should be_false
    again.retired?.should be_true
    again.enqueue { ran << "after"; nil }
    ran.should eq(["queued", "late", "after"])
    Garnet::ReleaseQueue.registered.should eq(registered_inside - 1)
  end

  it "lets the joining thread retire an exited owner and run its leftovers" do
    ran_on = [] of UInt64
    owner = Thread.new("release-exited") { Garnet::ReleaseQueue.current }
    owner.join
    before = Garnet::ReleaseQueue.registered
    2.times { Garnet::ReleaseQueue.for(owner).enqueue { ran_on << Thread.current.object_id; nil } }
    Garnet::ReleaseQueue.retire(owner).should eq(2)
    ran_on.should eq([Thread.current.object_id] * 2)
    Garnet::ReleaseQueue.registered.should eq(before - 1)
    Garnet::ReleaseQueue.retire(owner).should eq(0)
  end

  it "retires a thread that never had a queue" do
    owner = Thread.new("release-unused") { }
    owner.join
    before = Garnet::ReleaseQueue.registered
    Garnet::ReleaseQueue.retire(owner).should eq(0)
    Garnet::ReleaseQueue.for(owner).retired?.should be_true
    Garnet::ReleaseQueue.registered.should eq(before)
  end

  it "keeps many short-lived owner threads from growing the registry" do
    before = Garnet::ReleaseQueue.registered
    released = Atomic(Int32).new(0)
    Array.new(8) do |index|
      Thread.new("release-worker-#{index}") do
        Garnet::ReleaseQueue.current.enqueue { released.add(1); nil }
        Garnet::ReleaseQueue.retire
      end
    end.each(&.join)
    released.get.should eq(8)
    Garnet::ReleaseQueue.registered.should eq(before)
  end
end
