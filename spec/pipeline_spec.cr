require "spec"
require "../src/garnet-jobs"

private record Frame, number : Int32

private class Recorder
  getter values = [] of Int32
  getter threads = [] of UInt64
  getter events = [] of String
  @lock = Thread::Mutex.new

  def record(event : String, value : Int32? = nil) : Nil
    @lock.synchronize do
      @events << event
      @values << value if value
      @threads << Thread.current.object_id
    end
  end
end

private def modes
  {% if flag?(:preview_mt) %}[true, false]{% else %}[false]{% end %}
end

describe Garnet::Pipeline do
  modes.each do |threaded|
    context(threaded ? "threaded" : "inline") do
      it "consumes values in order with setup and teardown on the consumer thread" do
        recorder = Recorder.new
        pipeline = Garnet::Pipeline(Frame).new("spec.render", threaded: threaded,
          setup: -> { recorder.record("setup") },
          teardown: -> { recorder.record("teardown") }) do |frame|
          recorder.record("frame", frame.number)
        end
        pipeline.threaded?.should eq(threaded)
        10.times { |number| pipeline.push(Frame.new(number)) }
        pipeline.flush
        pipeline.consumed.should eq(10)
        pipeline.close
        pipeline.close
        recorder.values.should eq((0...10).to_a)
        recorder.events.first.should eq("setup")
        recorder.events.last.should eq("teardown")
        recorder.threads.uniq.size.should eq(1)
        if !threaded
          recorder.threads.first.should eq(Thread.current.object_id)
        elsif Garnet::Jobs::EXECUTION_CONTEXTS
          recorder.threads.first.should_not eq(Thread.current.object_id)
        else
          {% if flag?(:preview_mt) && !flag?(:execution_context) %}
            # Legacy -Dpreview_mt places the consumer off the caller thread
            # whenever another scheduler thread exists.
            if Garnet::LegacyMT.thread_count > 1
              recorder.threads.first.should_not eq(Thread.current.object_id)
            end
          {% end %}
        end
      end

      it "bounds the values in flight by depth" do
        [1, 2].each do |depth|
          in_flight = Atomic(Int32).new(0)
          peak = Atomic(Int32).new(0)
          pipeline = Garnet::Pipeline(Int32).new("spec.depth", depth: depth, threaded: threaded) do |_value|
            sleep 1.millisecond
            in_flight.sub(1)
          end
          20.times do |value|
            current = in_flight.add(1) + 1
            peak.max(current)
            pipeline.push(value)
          end
          pipeline.close
          peak.get.should be <= depth + 1 # +1: the value being pushed
          pipeline.consumed.should eq(20)
        end
      end

      it "reports a consumer failure to the World thread once, with its cause" do
        pipeline = Garnet::Pipeline(Int32).new("spec.fail", threaded: threaded) do |value|
          raise IndexError.new("bad frame #{value}") if value == 3
        end
        error = expect_raises(Garnet::Pipeline::Error, /spec.fail.*bad frame 3/) do
          10.times { |value| pipeline.push(value); pipeline.flush }
        end
        error.cause.should be_a(IndexError)
        pipeline.failed?.should be_true
        expect_raises(Garnet::Pipeline::Error) { pipeline.push(11) }
        pipeline.close # already reported
        expect_raises(Garnet::Pipeline::ClosedError) { pipeline.push(12) }
      end

      it "reports an unreported failure from close" do
        pipeline = Garnet::Pipeline(Int32).new("spec.close", threaded: threaded) { |value| raise "late #{value}" }
        begin
          pipeline.push(1)
        rescue Garnet::Pipeline::Error
          next # inline pipelines report from the failing push itself
        end
        expect_raises(Garnet::Pipeline::Error, /late 1/) { pipeline.close }
        pipeline.close
      end

      it "fails like a consumer error when setup raises" do
        pipeline = Garnet::Pipeline(Int32).new("spec.setup", threaded: threaded, setup: -> { raise "no context"; nil }) { }
        expect_raises(Garnet::Pipeline::Error, /no context/) do
          pipeline.push(1)
          pipeline.flush
        end
        pipeline.close
      end

      it "try_push reports whether the value was accepted" do
        gate = Channel(Nil).new
        pipeline = Garnet::Pipeline(Int32).new("spec.try", threaded: threaded) { |value| gate.receive if threaded && value == 0 }
        pipeline.flush # the consumer thread is running and idle
        pipeline.try_push(0).should be_true
        if threaded
          sleep 5.milliseconds
          pipeline.try_push(1).should be_false # consumer is busy with 0, depth 1
          gate.send(nil)
        end
        pipeline.close
      end
    end
  end

  {% if flag?(:execution_context) %}
    it "retires the consumer thread's release queue after teardown" do
      before = Garnet::ReleaseQueue.registered
      ran_on = Atomic(UInt64).new(0)
      consumer = Atomic(UInt64).new(0)
      pipeline = Garnet::Pipeline(Int32).new("spec.retire",
        teardown: -> { consumer.set(Thread.current.object_id); nil }) do |_value|
        # A resource owned by the consumer thread, released by a finalizer
        # after the consumer's last drain.
        Garnet::ReleaseQueue.current.enqueue { ran_on.set(Thread.current.object_id); nil }
      end
      pipeline.push(1)
      pipeline.close
      ran_on.get.should eq(consumer.get)
      ran_on.get.should_not eq(Thread.current.object_id)
      Garnet::ReleaseQueue.registered.should eq(before)
    end
  {% end %}

  it "validates depth" do
    expect_raises(ArgumentError, /depth/) { Garnet::Pipeline(Int32).new("bad", depth: 0) { } }
  end
end

describe Garnet::CommandQueue do
  it "delivers commands first in first out and rounds capacity up" do
    queue = Garnet::CommandQueue(Int32).new(5)
    queue.capacity.should eq(8)
    queue.empty?.should be_true
    8.times { |value| queue.push(value) }
    queue.try_push(8).should be_false
    expect_raises(Garnet::CommandQueue::FullError, /larger capacity/) { queue.push(8) }
    queue.size.should eq(8)
    queue.pop?.should eq(0)
    drained = [] of Int32
    queue.drain(3) { |value| drained << value }.should eq(3)
    drained.should eq([1, 2, 3])
    queue.drain { |value| drained << value }.should eq(4)
    drained.should eq([1, 2, 3, 4, 5, 6, 7])
    queue.pop?.should be_nil
  end

  it "rejects a second producer thread" do
    queue = Garnet::CommandQueue(Int32).new(4)
    queue.push(1)
    error = nil
    Thread.new do
      queue.push(2)
    rescue ex
      error = ex
    end.join
    error.should be_a(Garnet::CommandQueue::Error)
    error.not_nil!.message.not_nil!.should contain("its own queue")
  end

  it "hands commands to a consumer thread without loss" do
    queue = Garnet::CommandQueue(Int64).new(64)
    total = 200_000
    received = [] of Int64
    consumer = Thread.new do
      while received.size < total
        queue.drain { |value| received << value }
        Thread.yield
      end
    end
    total.times do |value|
      until queue.try_push(value.to_i64)
        Thread.yield
      end
    end
    consumer.join
    received.should eq((0_i64...total.to_i64).to_a)
  end
end
