require "./jobs"

module Garnet
  # Native releases deferred to the thread that owns the resource.
  #
  # Boehm runs GC finalizers on whichever registered thread allocates next,
  # which may be a `Jobs` worker or the render thread (see `docs/gc.md`). A
  # finalizer that calls a thread-affine native API directly (Box2D,
  # miniaudio, Effekseer, Spine, Vulkan) bypasses the owner-thread checks and
  # can race with the owner. Finalizers therefore only *enqueue* a release
  # here, and the owner runs it at a safe point:
  #
  # ```
  # def finalize
  #   native = @native
  #   return if native.null?
  #   # Capture native values only, never `self`.
  #   Garnet::ReleaseQueue.for(@owner).enqueue { NativeLib.free(native) }
  # end
  # ```
  #
  # The World thread drains its queue at the start of every
  # `Schedule#advance`, and render and audio owner threads drain theirs once
  # per frame or tick, so deferred releases run within a frame. Explicit
  # `close` stays the primary path: call it (usually from an `on_remove`
  # observer) and the finalizer has nothing left to do.
  #
  # `#enqueue` is thread-safe. `#drain` runs releases on the calling thread
  # and should only be called by the owner.
  #
  # An owner thread that exits calls `ReleaseQueue.retire` first, after
  # closing its native resources. That runs what is left, drops the thread's
  # queue from the registry, and makes later releases for that thread run
  # wherever they are finalized, since nothing else uses its resources.
  class ReleaseQueue
    # Registry entry; allocated before the lock is taken.
    # :nodoc:
    class Entry
      getter thread_id : UInt64
      getter queue : ReleaseQueue
      property next : Entry?

      def initialize(@thread_id, @queue, @next)
      end
    end

    # A queued release; allocated before the lock is taken.
    # :nodoc:
    class Node
      getter action : Proc(Nil)
      property next : Node?

      def initialize(@action, @next = nil)
      end
    end

    # Never allocate while holding a lock here: an allocation can run GC
    # finalizers on this thread, and a finalizer that enqueues would then
    # re-enter the (non-recursive) lock.
    @@lock = Thread::Mutex.new
    @@entries : Entry? = nil

    # Returns the queue drained by *thread*, creating it on first use.
    #
    # For a retired thread (see `.retire`) it returns an unregistered,
    # retired queue whose `#enqueue` runs releases at once.
    def self.for(thread : Thread) : ReleaseQueue
      id = thread.object_id
      if found = find(id)
        return found
      end
      created = new(thread)
      entry = Entry.new(id, created, nil)
      @@lock.synchronize do
        if existing = find_locked(id)
          return existing
        end
        if thread.__garnet_release_queue_retired?
          created.mark_retired
        else
          entry.next = @@entries
          @@entries = entry
        end
      end
      created
    end

    # Retires *thread*'s queue: runs every release still queued for it on
    # the calling thread, removes the queue from the registry, and from then
    # on runs releases enqueued for *thread* immediately, on whichever thread
    # enqueues them. Returns how many releases ran.
    #
    # Owner threads (render, audio, physics, simulation) call it as they
    # exit, after closing their native resources, so exited threads don't
    # keep registry entries: `Garnet::ReleaseQueue.retire` at the end of the
    # thread's body. Another thread may retire *thread* after joining it.
    # Retiring a thread that is still using its resources is a mistake,
    # because later releases would no longer run on it.
    def self.retire(thread : Thread = Thread.current) : Int32
      id = thread.object_id
      removed = @@lock.synchronize do
        thread.__garnet_release_queue_retired = true
        remove_locked(id)
      end
      removed ? removed.retire : 0
    end

    # Returns how many threads have a registered (unretired) queue.
    def self.registered : Int32
      count = 0
      entry = @@lock.synchronize { @@entries }
      while entry
        count += 1
        entry = entry.next
      end
      count
    end

    # Returns the calling thread's queue.
    def self.current : ReleaseQueue
      self.for(Thread.current)
    end

    # Drains the calling thread's queue if it has one, returning how many
    # releases ran. Cheap when nothing is pending.
    def self.drain_current : Int32
      find(Thread.current.object_id).try(&.drain) || 0
    end

    # Returns the total number of releases waiting on every thread.
    def self.pending : Int32
      total = 0
      entry = @@lock.synchronize { @@entries }
      while entry
        total += entry.queue.size
        entry = entry.next
      end
      total
    end

    private def self.find(id : UInt64) : ReleaseQueue?
      @@lock.synchronize { find_locked(id) }
    end

    private def self.remove_locked(id : UInt64) : ReleaseQueue?
      previous = nil
      entry = @@entries
      while entry
        if entry.thread_id == id
          if previous
            previous.next = entry.next
          else
            @@entries = entry.next
          end
          return entry.queue
        end
        previous = entry
        entry = entry.next
      end
      nil
    end

    private def self.find_locked(id : UInt64) : ReleaseQueue?
      entry = @@entries
      while entry
        return entry.queue if entry.thread_id == id
        entry = entry.next
      end
      nil
    end

    # Returns the owner thread.
    getter owner : Thread
    # Returns how many releases this queue has run.
    getter released = 0_u64
    # Returns how many releases raised. Errors are counted, not re-raised,
    # because a release has no caller to report to.
    getter failures = 0_u64
    # Returns the most recent release error, for diagnostics.
    getter last_error : Exception? = nil

    @lock = Thread::Mutex.new
    # Newest first.
    @head : Node? = nil
    @size = 0
    @retired = false

    # :nodoc:
    protected def initialize(@owner : Thread)
    end

    # Queues *block* to run on the owner thread at its next `#drain`.
    #
    # Safe from any thread, including inside a finalizer. *block* must not
    # capture the object being finalized; capture its native handles instead.
    #
    # On a retired queue (see `.retire`) *block* runs at once instead.
    def enqueue(&block : -> Nil) : Nil
      node = Node.new(block)
      queued = @lock.synchronize do
        next false if @retired
        node.next = @head
        @head = node
        @size += 1
        true
      end
      run(node) unless queued
    end

    # Reports whether the owner thread retired this queue (see `.retire`).
    def retired? : Bool
      @lock.synchronize { @retired }
    end

    # Returns the number of queued releases.
    def size : Int32
      @lock.synchronize { @size }
    end

    # Reports whether nothing is queued.
    def empty? : Bool
      size == 0
    end

    # Runs every queued release in enqueue order and returns how many ran.
    #
    # Call it on the owner thread only; raises `Garnet::Error` otherwise.
    def drain : Int32
      unless Thread.current.same?(@owner)
        raise Error.new("ReleaseQueue#drain must run on its owner thread; call Garnet::ReleaseQueue.drain_current from the owner instead")
      end
      run_queued
    end

    # :nodoc:
    protected def mark_retired : Nil
      @retired = true
    end

    # :nodoc:
    # Stops queueing, then runs what was queued, on the calling thread.
    protected def retire : Int32
      @lock.synchronize { @retired = true }
      run_queued
    end

    private def run_queued : Int32
      count = 0
      # Releases may enqueue more (or trigger finalizers that do); keep going
      # until the queue stays empty.
      loop do
        taken = @lock.synchronize do
          head, @head = @head, nil
          @size = 0
          head
        end
        break unless taken
        # Reverse into enqueue order.
        ordered = nil
        while taken
          following = taken.next
          taken.next = ordered
          ordered = taken
          taken = following
        end
        while node = ordered
          ordered = node.next
          count += 1
          run(node)
        end
      end
      count
    end

    private def run(node : Node) : Nil
      node.action.call
      @released += 1
    rescue ex
      @failures += 1
      @last_error = ex
    end
  end
end

class Thread
  # :nodoc:
  # Set by `Garnet::ReleaseQueue.retire`. Kept on the thread itself so a
  # later thread whose object reuses the same address isn't mistaken for it.
  property? __garnet_release_queue_retired = false
end
