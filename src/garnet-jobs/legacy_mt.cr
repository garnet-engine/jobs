{% if flag?(:preview_mt) && !flag?(:execution_context) %}
  class Crystal::Scheduler
    # :nodoc:
    # The legacy `-Dpreview_mt` scheduler threads (`CRYSTAL_WORKERS` of
    # them, the main thread first). Crystal keeps the list private; see
    # `Garnet::LegacyMT` for why Garnet needs it.
    def self.__garnet_threads : Array(Thread)
      @@workers || [Thread.current]
    end
  end

  module Garnet
    # :nodoc:
    # Places long-lived fibers (`Jobs` workers, `Pipeline` consumers) on
    # threads under legacy `-Dpreview_mt`, which has no execution contexts.
    #
    # A legacy `spawn` pins the new fiber for life to the next scheduler
    # thread in a round-robin over all `CRYSTAL_WORKERS` threads, the main
    # thread included, counting every fiber the spawning thread started
    # before. So a pool's workers landed on the thread that waits for them
    # whenever the count happened to point there (leaving another thread
    # idle). Such a worker runs only while its thread's other fiber yields,
    # so it added no parallelism, and code that held that thread without
    # yielding (a busy chunk, a `Thread::Mutex`) starved or deadlocked it.
    module LegacyMT
      @@next_slot = Atomic(Int32).new(0)

      # Returns how many scheduler threads the process runs.
      def self.thread_count : Int32
        Crystal::Scheduler.__garnet_threads.size
      end

      # Returns a monotonically advancing slot index so independent single-fiber
      # callers (such as multiple `Pipeline`s) spread across non-caller threads.
      def self.next_slot : Int32
        @@next_slot.add(1, :relaxed) & 0x7fff_ffff
      end

      # Starts *block* in a fiber pinned to one of the scheduler threads
      # other than the calling one, chosen by *slot* so consecutive slots
      # use different threads. With a single scheduler thread the fiber
      # shares the calling thread.
      def self.spawn(name : String, slot : Int32, &block : ->) : Fiber
        current = Thread.current
        others = Crystal::Scheduler.__garnet_threads.reject(&.same?(current))
        fiber = Fiber.new(name, &block)
        fiber.set_current_thread(others.empty? ? current : others[slot % others.size])
        fiber.enqueue
        fiber
      end
    end
  end
{% end %}
