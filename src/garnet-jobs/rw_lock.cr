module Garnet
  # OS-thread-safe reader-writer lock for state shared across multiple reader
  # threads (such as render, physics, and audio mixing threads) and an
  # occasional writer thread.
  #
  # Uncontended reads take a lock-free atomic fast path so concurrent readers
  # never contend on a mutex. Writers are starvation-free: once a writer waits,
  # newly arriving readers queue behind it until the write completes.
  #
  # Works identically with raw `Thread.new` OS threads and with
  # `-Dpreview_mt -Dexecution_context` builds.
  class RWLock
    # State encoding:
    #   0  => unlocked
    #  >0  => number of active concurrent readers
    #  -1  => exclusive writer holds the lock
    @state = Atomic(Int32).new(0)
    @waiting_writers = Atomic(Int32).new(0)
    @mutex = Thread::Mutex.new
    @cond = Thread::ConditionVariable.new

    def read(&)
      lock_read
      begin
        yield
      ensure
        unlock_read
      end
    end

    def write(&)
      lock_write
      begin
        yield
      ensure
        unlock_write
      end
    end

    def try_lock_read? : Bool
      loop do
        return false if @waiting_writers.get(:acquire) > 0
        cur = @state.get(:acquire)
        return false if cur < 0
        _, ok = @state.compare_and_set(cur, cur + 1, :acquire_release, :relaxed)
        return true if ok
      end
    end

    def try_lock_write? : Bool
      _, ok = @state.compare_and_set(0, -1, :acquire_release, :relaxed)
      ok
    end

    def lock_read : Nil
      # Lock-free fast path when no writer is active or queued.
      return if try_lock_read?

      @mutex.synchronize do
        loop do
          if @waiting_writers.get(:acquire) == 0
            cur = @state.get(:acquire)
            if cur >= 0
              _, ok = @state.compare_and_set(cur, cur + 1, :acquire_release, :relaxed)
              return if ok
              next
            end
          end
          @cond.wait(@mutex)
        end
      end
    end

    def unlock_read : Nil
      # Sequentially consistent, paired with `lock_write`'s increment of
      # `@waiting_writers` and CAS of `@state`, so neither StoreLoad can
      # reorder and lose the wake-up when the final reader exits.
      prev = @state.sub(1, :sequentially_consistent)
      raise "RWLock#unlock_read called without holding read lock" if prev <= 0
      # Only touch the mutex/condvar when the final reader exits and a writer is waiting.
      if prev == 1 && @waiting_writers.get(:sequentially_consistent) > 0
        @mutex.synchronize { @cond.broadcast }
      end
    end

    def lock_write : Nil
      # Fast path when completely uncontended.
      return if try_lock_write?

      @mutex.synchronize do
        @waiting_writers.add(1, :sequentially_consistent)
        begin
          loop do
            _, ok = @state.compare_and_set(0, -1, :sequentially_consistent, :sequentially_consistent)
            return if ok
            @cond.wait(@mutex)
          end
        ensure
          @waiting_writers.sub(1, :acquire_release)
        end
      end
    end

    def unlock_write : Nil
      @mutex.synchronize do
        prev = @state.swap(0, :acquire_release)
        raise "RWLock#unlock_write called without holding write lock" unless prev == -1
        @cond.broadcast
      end
    end
  end
end
