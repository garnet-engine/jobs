require "./jobs"

{% unless flag?(:gc_none) || flag?(:wasm32) %}
  # bdwgc functions that Crystal 1.19.1's `lib LibGC` (src/gc/boehm.cr) does
  # not declare. The library is already linked by the standard library.
  lib LibGC
    fun get_parallel = GC_get_parallel : Int
    fun set_disable_automatic_collection = GC_set_disable_automatic_collection(Int)
    fun get_disable_automatic_collection = GC_get_disable_automatic_collection : Int
    fun get_bytes_since_gc = GC_get_bytes_since_gc : SizeT
    fun get_heap_size = GC_get_heap_size : SizeT
    fun set_free_space_divisor = GC_set_free_space_divisor(Word)
    fun get_free_space_divisor = GC_get_free_space_divisor : Word
    fun gcollect_and_unmap = GC_gcollect_and_unmap
    fun try_to_collect = GC_try_to_collect(stop : -> Int) : Int
    fun do_blocking = GC_do_blocking(fn : Void* -> Void*, data : Void*) : Void*
    fun get_gc_no = GC_get_gc_no : Word
  end
{% end %}

module Garnet
  # Low-level control of Crystal's Boehm collector (bdwgc), shared by
  # `Garnet::GCPolicy` and the render and audio owner threads.
  #
  # This module never replaces or reconfigures the collector's algorithm. It
  # only exposes bdwgc's scheduling switches (see `docs/gc.md`):
  #
  # - `.start_markers` starts the parallel marker threads, which bdwgc
  #   otherwise starts only when the first Crystal `Thread` is created;
  # - `.automatic=` turns automatic collection off and on with
  #   `GC_set_disable_automatic_collection`, which, unlike `GC.disable`, still
  #   allows explicit collections;
  # - `.collect` runs a full collection, optionally returning empty pages to
  #   the OS (`GC_gcollect_and_unmap`);
  # - `.blocking` runs a native wait outside the collector's view
  #   (`GC_do_blocking`), so a collection on another thread does not have to
  #   suspend this one;
  # - `Pauses` records collection and stop-the-world times from a
  #   non-allocating `GC_set_on_collection_event` callback.
  #
  # Never enable incremental mode, time limits or `GC.disable` for
  # scheduling: all were measured as losses in `docs/gc.md`.
  #
  # Builds without bdwgc (`-Dgc_none`) get no-op implementations.
  module GCRuntime
    # True when the program uses the Boehm collector.
    AVAILABLE = {{ !flag?(:gc_none) && !flag?(:wasm32) }}

    @@native_pressure = Atomic(Int64).new(0_i64)

    # Records *bytes* of native memory (GPU buffers, Box2D, audio, Spine)
    # that were released or orphaned on the GC heap's behalf. The collector
    # can't see native bytes, so `GCPolicy` counts them toward its collection
    # threshold: wrappers that only a collection can clear (`WeakRef`s,
    # finalizers) then don't keep native memory resident for long.
    #
    # Thread-safe and allocation-free.
    def self.note_native(bytes : Int) : Nil
      @@native_pressure.add(bytes.to_i64, :relaxed) if bytes > 0
    end

    # Returns the native bytes noted since the last `.take_native_pressure`.
    def self.native_pressure : Int64
      @@native_pressure.get(:relaxed)
    end

    # Returns and clears the native bytes noted so far.
    def self.take_native_pressure : Int64
      @@native_pressure.swap(0_i64, :acquire_release)
    end

    # Starts the parallel marker threads if they aren't running yet and
    # returns the number of markers (including the collecting thread).
    #
    # bdwgc starts its markers on the first `GC_pthread_create`, so this
    # creates and joins one short-lived thread. The marker *count* is fixed
    # when the collector initializes, before any Crystal code runs: cap it
    # with the `GC_MARKERS` environment variable (the iOS host sets it before
    # Crystal's `main`; see `engine/README.md`).
    def self.start_markers : Int32
      {% if !flag?(:gc_none) && !flag?(:wasm32) %}
        if LibGC.get_parallel == 0
          Thread.new("garnet.gc-markers") { }.join
        end
      {% end %}
      markers
    end

    # Returns the number of marker threads, including the collecting thread.
    # 1 means marking is serial.
    def self.markers : Int32
      {% if !flag?(:gc_none) && !flag?(:wasm32) %}
        LibGC.get_parallel + 1
      {% else %}
        1
      {% end %}
    end

    # Reports whether bdwgc collects on its own when allocation crosses its
    # threshold (the default).
    def self.automatic? : Bool
      {% if !flag?(:gc_none) && !flag?(:wasm32) %}
        LibGC.get_disable_automatic_collection == 0
      {% else %}
        false
      {% end %}
    end

    # Turns automatic collection on or off. Explicit `.collect` calls work
    # either way.
    def self.automatic=(enabled : Bool) : Bool
      {% if !flag?(:gc_none) && !flag?(:wasm32) %}
        LibGC.set_disable_automatic_collection(enabled ? 0 : 1)
      {% end %}
      enabled
    end

    # Returns the bytes allocated on the GC heap since the last collection.
    def self.bytes_since_gc : Int64
      {% if !flag?(:gc_none) && !flag?(:wasm32) %}
        LibGC.get_bytes_since_gc.to_i64
      {% else %}
        0_i64
      {% end %}
    end

    # Returns the GC heap size in bytes, including free and unmapped space.
    def self.heap_size : Int64
      {% if !flag?(:gc_none) && !flag?(:wasm32) %}
        LibGC.get_heap_size.to_i64
      {% else %}
        0_i64
      {% end %}
    end

    # Returns the GC heap's free bytes (from `GC.stats`).
    def self.free_bytes : Int64
      {% if !flag?(:gc_none) && !flag?(:wasm32) %}
        GC.stats.free_bytes.to_i64
      {% else %}
        0_i64
      {% end %}
    end

    # Returns the number of collections so far.
    def self.collections : UInt64
      {% if !flag?(:gc_none) && !flag?(:wasm32) %}
        LibGC.get_gc_no.to_u64
      {% else %}
        0_u64
      {% end %}
    end

    # Sets bdwgc's free-space divisor (default 3). Smaller values grow the
    # heap more before collecting, so collections are rarer and the heap is
    # larger.
    def self.free_space_divisor=(value : Int32) : Int32
      raise ArgumentError.new("free_space_divisor must be positive, got #{value}") unless value > 0
      {% if !flag?(:gc_none) && !flag?(:wasm32) %}
        LibGC.set_free_space_divisor(value.to_u64)
      {% end %}
      value
    end

    # Returns bdwgc's free-space divisor.
    def self.free_space_divisor : Int32
      {% if !flag?(:gc_none) && !flag?(:wasm32) %}
        LibGC.get_free_space_divisor.to_i32
      {% else %}
        3
      {% end %}
    end

    # Runs a full, stop-the-world collection now. With *unmap*, also returns
    # empty heap pages to the OS (`GC_gcollect_and_unmap`), which is what
    # releases memory on iOS after a scene unload.
    #
    # Uses `GC_gcollect`, which marks in parallel. `GC_try_to_collect` with
    # our own never-stop function was measured to mark serially (bdwgc only
    # uses the parallel markers with its default stop function).
    def self.collect(unmap : Bool = false) : Nil
      {% if !flag?(:gc_none) && !flag?(:wasm32) %}
        if unmap
          LibGC.gcollect_and_unmap
        else
          LibGC.collect
        end
      {% end %}
    end

    # Runs *block* with the calling thread marked inactive for the collector
    # (`GC_do_blocking`): a collection on another thread neither waits for
    # nor suspends it, and only scans its stack up to this call.
    #
    # Use it only around native waits (fence waits, presentation, device
    # blocking calls). Inside the block the thread must not allocate on the
    # GC heap, store GC pointers, raise, or switch fibers; objects it reads
    # must be kept alive by references outside the block. The block's return
    # value is discarded.
    def self.blocking(&block : -> Nil) : Nil
      run_blocking(block)
    end

    private def self.run_blocking(work : Proc(Nil)) : Nil
      {% if !flag?(:gc_none) && !flag?(:wasm32) && !flag?(:interpreted) %}
        LibGC.do_blocking(->(data : Void*) {
          data.as(Pointer(Proc(Nil))).value.call
          Pointer(Void).null
        }, pointerof(work).as(Void*))
      {% else %}
        work.call
      {% end %}
    end

    # Collection and stop-the-world timings recorded by a non-allocating
    # `GC_set_on_collection_event` callback.
    #
    # The callback runs with the collector's lock held and other threads
    # suspended, so it writes only into memory from `LibC.malloc`: a ring of
    # the last `CAPACITY` collections plus cumulative totals and a
    # stop-the-world histogram. Reading (`.snapshot`, `.each_since`) happens
    # on an ordinary thread and may allocate.
    module Pauses
      # Number of recent collections kept.
      CAPACITY = 1024

      # Upper bounds, in microseconds, of the stop-the-world histogram buckets.
      # The last bucket holds everything longer.
      BUCKETS = StaticArray[250, 500, 1_000, 2_000, 4_000, 8_000, 16_000, 33_000]

      # One recorded collection.
      record Pause, number : UInt64, start : Time::Span, stop_the_world : Time::Span, duration : Time::Span

      # Cumulative totals since `.install` (or `.reset`).
      record Snapshot, collections : UInt64, stop_the_world_total : Time::Span,
        stop_the_world_max : Time::Span, duration_total : Time::Span, histogram : Array(UInt64) do
        # Returns the mean stop-the-world time per collection.
        def stop_the_world_mean : Time::Span
          collections == 0 ? Time::Span.zero : stop_the_world_total / collections
        end
      end

      @[Extern]
      private struct Record
        property number : UInt64 = 0
        property start : Int64 = 0
        property stop_the_world : Int64 = 0
        property duration : Int64 = 0

        def initialize
        end
      end

      @@ring = Pointer(Record).null
      @@buckets = Pointer(UInt64).null
      @@written = Atomic(UInt64).new(0_u64)
      @@collection_start = 0_i64
      @@stw_start = 0_i64
      @@stw_accumulated = 0_i64
      @@stw_total = 0_i64
      @@stw_max = 0_i64
      @@duration_total = 0_i64
      @@installed = false
      @@previous : LibGC::OnCollectionEventProc? = nil

      # Installs the callback. Repeated calls have no effect. Call it on the
      # main thread at startup (`GCPolicy` does).
      def self.install : Nil
        {% if !flag?(:gc_none) && !flag?(:wasm32) %}
          return if @@installed
          @@ring = LibC.malloc(sizeof(Record) * CAPACITY).as(Pointer(Record))
          @@ring.clear(CAPACITY)
          @@buckets = LibC.malloc(sizeof(UInt64) * (BUCKETS.size + 1)).as(Pointer(UInt64))
          @@buckets.clear(BUCKETS.size + 1)
          previous = LibGC.get_on_collection_event
          @@previous = previous.pointer.null? ? nil : previous
          @@installed = true
          LibGC.set_on_collection_event(->(event : LibGC::EventType) { Pauses.event(event) })
        {% end %}
      end

      # Reports whether `.install` has run.
      def self.installed? : Bool
        @@installed
      end

      # :nodoc:
      # Runs inside the collector. Must not allocate or raise.
      def self.event(event : LibGC::EventType) : Nil
        {% if !flag?(:gc_none) && !flag?(:wasm32) %}
          now = Crystal::System::Time.ticks.to_i64!
          case event
          when .start?
            @@collection_start = now
            @@stw_accumulated = 0_i64
          when .pre_stop_world?
            @@stw_start = now
          when .post_start_world?
            if @@stw_start != 0
              @@stw_accumulated += now - @@stw_start
              @@stw_start = 0_i64
            end
          when .end?
            finish(now) if @@collection_start != 0
          end
          @@previous.try &.call(event)
        {% end %}
      end

      private def self.finish(now : Int64) : Nil
        duration = now - @@collection_start
        stw = @@stw_accumulated
        index = @@written.get(:relaxed)
        slot = @@ring + (index % CAPACITY)
        slot.value.number = index &+ 1
        slot.value.start = @@collection_start
        slot.value.stop_the_world = stw
        slot.value.duration = duration
        @@stw_total += stw
        @@stw_max = stw if stw > @@stw_max
        @@duration_total += duration
        micros = stw // 1000
        bucket = BUCKETS.size
        BUCKETS.each_with_index do |limit, position|
          if micros < limit
            bucket = position
            break
          end
        end
        @@buckets[bucket] += 1
        @@collection_start = 0_i64
        @@written.set(index &+ 1, :release)
      end

      # Returns the number of collections recorded since `.install`.
      def self.count : UInt64
        @@written.get(:acquire)
      end

      # Returns cumulative totals and the stop-the-world histogram.
      def self.snapshot : Snapshot
        histogram = Array(UInt64).new(BUCKETS.size + 1) { |index| @@buckets.null? ? 0_u64 : @@buckets[index] }
        Snapshot.new(count, @@stw_total.nanoseconds, @@stw_max.nanoseconds, @@duration_total.nanoseconds, histogram)
      end

      # Yields collections recorded after *count* (a previous `.count`),
      # oldest first, and returns the new count. Collections that fell out of
      # the ring are skipped.
      def self.each_since(count : UInt64, & : Pause ->) : UInt64
        latest = self.count
        first = ::Math.max(count, latest > CAPACITY ? latest - CAPACITY : 0_u64)
        (first...latest).each do |index|
          slot = (@@ring + (index % CAPACITY)).value
          yield Pause.new(slot.number, slot.start.nanoseconds, slot.stop_the_world.nanoseconds, slot.duration.nanoseconds)
        end
        latest
      end

      # Clears the totals and histogram (not the ring).
      def self.reset : Nil
        @@stw_total = 0_i64
        @@stw_max = 0_i64
        @@duration_total = 0_i64
        @@buckets.clear(BUCKETS.size + 1) unless @@buckets.null?
      end
    end
  end
end
