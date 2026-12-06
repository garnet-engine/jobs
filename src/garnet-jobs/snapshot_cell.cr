module Garnet
  # Wait-free single-writer / multi-reader atomic snapshot publication cell.
  #
  # A producer publishes immutable snapshots (transform tables, BVH / spatial
  # index builds, render extraction state, audio mixer state, or replicated
  # world views) via `#publish`. Any number of reader threads or fibers read
  # the latest snapshot via `#load` with a single atomic acquire load and
  # **zero locks**.
  #
  # Readers never block writers and writers never block readers; Crystal's GC
  # keeps previously loaded snapshots alive until all readers finish with them.
  class SnapshotCell(T)
    private class Envelope(U)
      getter value : U
      getter version : UInt64

      def initialize(@value : U, @version : UInt64)
      end
    end

    @current : Atomic(Envelope(T))

    def initialize(initial : T)
      @current = Atomic(Envelope(T)).new(Envelope(T).new(initial, 0_u64))
    end

    # Returns the most recently published snapshot. Wait-free (1 atomic load).
    def load : T
      @current.get(:acquire).value
    end

    # Returns `{snapshot, version}` atomically so readers can skip work when
    # the version has not advanced. Wait-free.
    def load_versioned : {T, UInt64}
      env = @current.get(:acquire)
      {env.value, env.version}
    end

    # Returns the monotonic version of the current snapshot.
    def version : UInt64
      @current.get(:acquire).version
    end

    # Publishes *value* as the new snapshot and returns its incremented version.
    # Safe for a single writer; for concurrent writers use `#compare_and_publish`
    # or `#update`.
    def publish(value : T) : UInt64
      next_version = @current.get(:acquire).version &+ 1_u64
      @current.set(Envelope(T).new(value, next_version), :release)
      next_version
    end

    # Atomically publishes *value* only if the current version equals
    # *expected_version*. Returns `true` on success.
    def compare_and_publish(expected_version : UInt64, value : T) : Bool
      current = @current.get(:acquire)
      return false unless current.version == expected_version
      envelope = Envelope(T).new(value, expected_version &+ 1_u64)
      _, swapped = @current.compare_and_set(current, envelope, :acquire_release, :acquire)
      swapped
    end

    # Lock-free read-modify-write loop for multi-writer publication. Yields the
    # current value and publishes the block's return value, retrying on
    # concurrent updates. Returns the new version.
    def update(& : T -> T) : UInt64
      loop do
        current = @current.get(:acquire)
        next_value = yield current.value
        next_version = current.version &+ 1_u64
        _, swapped = @current.compare_and_set(
          current,
          Envelope(T).new(next_value, next_version),
          :acquire_release,
          :acquire
        )
        return next_version if swapped
      end
    end
  end
end
