require "spec"
require "../src/garnet-jobs"

describe Garnet::GCRuntime do
  it "starts parallel markers" do
    Garnet::GCRuntime.start_markers.should be >= 1
    Garnet::GCRuntime.markers.should eq(Garnet::GCRuntime.start_markers)
  end

  it "still collects explicitly while automatic collection is off" do
    Garnet::GCRuntime.automatic?.should be_true
    Garnet::GCRuntime.automatic = false
    begin
      Garnet::GCRuntime.automatic?.should be_false
      before = Garnet::GCRuntime.collections
      Garnet::GCRuntime.collect
      Garnet::GCRuntime.collect(unmap: true)
      Garnet::GCRuntime.collections.should be >= before + 2
    ensure
      Garnet::GCRuntime.automatic = true
    end
  end

  it "records pauses without allocating in the callback" do
    Garnet::GCRuntime::Pauses.install
    start = Garnet::GCRuntime::Pauses.count
    3.times { GC.collect }
    seen = [] of Garnet::GCRuntime::Pauses::Pause
    latest = Garnet::GCRuntime::Pauses.each_since(start) { |pause| seen << pause }
    latest.should be >= start + 3
    seen.size.should be >= 3
    seen.each do |pause|
      pause.duration.should be >= pause.stop_the_world
      pause.stop_the_world.should be > Time::Span.zero
    end
    snapshot = Garnet::GCRuntime::Pauses.snapshot
    snapshot.collections.should be >= 3
    snapshot.histogram.sum.should eq(snapshot.collections)
    snapshot.stop_the_world_max.should be >= snapshot.stop_the_world_mean
  end

  it "runs a native wait outside the collector's view" do
    value = 0
    Garnet::GCRuntime.blocking { value = 42 }
    value.should eq(42)
  end

  it "accumulates native pressure until taken" do
    Garnet::GCRuntime.take_native_pressure
    Garnet::GCRuntime.note_native(1024)
    Garnet::GCRuntime.note_native(2048)
    Garnet::GCRuntime.native_pressure.should eq(3072)
    Garnet::GCRuntime.take_native_pressure.should eq(3072)
    Garnet::GCRuntime.native_pressure.should eq(0)
  end
end
