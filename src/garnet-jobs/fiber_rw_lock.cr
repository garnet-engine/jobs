require "sync/rw_lock"

module Garnet
  # Fiber-aware reader-writer lock backed by Crystal's `Sync::RWLock`
  # (nsync-based atomic lock-free fast path + fiber-yielding slow path).
  #
  # Unlike `Garnet::RWLock` (which blocks OS threads on a `Thread::Mutex` and
  # is designed for raw OS threads such as audio mixing callbacks),
  # `FiberRWLock` suspends the calling fiber when contended so schedulers in
  # `Fiber::ExecutionContext::Parallel` or `Concurrent` keep running other
  # fibers without stalling or deadlocking.
  #
  # Uncontended reads acquire via a single atomic CAS with zero mutexes or
  # syscalls, enabling many read-only systems or fibers (rendering extraction,
  # physics queries, audio reads, AI, network snapshots) to run in parallel.
  class FiberRWLock
    @lock : Sync::RWLock
    @reentrant : Bool
    @active_readers = Atomic(Int32).new(0)
    @writer_fiber = Atomic(Fiber?).new(nil)
    @write_depth = 0

    # Creates a new fiber-aware reader-writer lock.
    #
    # When *reentrant* is `true`, the fiber holding the exclusive write lock
    # may re-enter `#lock_write` / `#write` / `#try_lock_write?` without
    # deadlocking. Shared read locks are always reentrant.
    def initialize(*, @reentrant : Bool = false)
      # Use Unchecked on the inner Sync::RWLock and track fiber ownership here
      # so `try_lock_write?` integrates properly with reentrant `#write` and
      # `#unlock_write`.
      @lock = Sync::RWLock.new(Sync::Type::Unchecked)
    end

    # Acquires the shared read lock for the duration of the block.
    def read(&)
      lock_read
      begin
        yield
      ensure
        unlock_read
      end
    end

    # Acquires the exclusive write lock for the duration of the block.
    def write(&)
      lock_write
      begin
        yield
      ensure
        unlock_write
      end
    end

    # Attempts to acquire the shared read lock without suspending.
    def try_lock_read? : Bool
      return false unless @lock.try_lock_read?
      @active_readers.add(1, :relaxed)
      true
    end

    # Attempts to acquire the exclusive write lock without suspending.
    def try_lock_write? : Bool
      current = Fiber.current
      if @reentrant && @writer_fiber.get(:acquire).same?(current)
        @write_depth += 1
        return true
      end
      return false unless @lock.try_lock_write?
      @writer_fiber.set(current, :release)
      @write_depth = 1
      true
    end

    # Acquires the shared read lock, suspending the fiber if a writer holds
    # or is waiting on the lock.
    def lock_read : Nil
      @lock.lock_read
      @active_readers.add(1, :relaxed)
    end

    # Releases the shared read lock.
    def unlock_read : Nil
      prev = @active_readers.sub(1, :relaxed)
      raise "FiberRWLock#unlock_read called without holding read lock" if prev <= 0
      @lock.unlock_read
    end

    # Acquires the exclusive write lock, suspending the fiber while readers
    # or another writer hold the lock.
    def lock_write : Nil
      current = Fiber.current
      if @writer_fiber.get(:acquire).same?(current)
        raise "FiberRWLock#lock_write deadlock: already held by current fiber" unless @reentrant
        @write_depth += 1
        return
      end
      @lock.lock_write
      @writer_fiber.set(current, :release)
      @write_depth = 1
    end

    # Releases the exclusive write lock.
    def unlock_write : Nil
      unless @writer_fiber.get(:acquire).same?(Fiber.current)
        raise "FiberRWLock#unlock_write called without holding write lock"
      end
      @write_depth -= 1
      return if @write_depth > 0
      @writer_fiber.set(nil, :release)
      @lock.unlock_write
    end

    # Returns the approximate number of fibers currently holding a read lock.
    def active_readers : Int32
      ::Math.max(@active_readers.get(:acquire), 0)
    end

    # Reports whether an exclusive writer currently holds the lock.
    def writing? : Bool
      !@writer_fiber.get(:acquire).nil?
    end
  end
end
