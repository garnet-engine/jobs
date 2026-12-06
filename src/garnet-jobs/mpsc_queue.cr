module Garnet
  # Unbounded, wait-free multi-producer / lock-free single-consumer FIFO queue
  # (Vyukov's intrusive MPSC queue).
  #
  # Any number of threads or fibers may call `#push` concurrently with a single
  # atomic swap and zero locks or retry loops. A single consumer drains items
  # in FIFO order via `#pop?` or `#drain` without blocking producers.
  #
  # Designed for parallel ECS command buffers, network packet handoff from
  # socket fibers to the simulation thread, and cross-fiber event queues.
  class MpscQueue(T)
    private class Node(U)
      property value : U?
      @next : Atomic(Node(U)?)

      def initialize(@value : U? = nil)
        @next = Atomic(Node(U)?).new(nil)
      end

      def next_node : Node(U)?
        @next.get(:acquire)
      end

      def next_node=(node : Node(U)?) : Nil
        @next.set(node, :release)
      end
    end

    @head : Node(T)
    @tail : Atomic(Node(T))
    @count = Atomic(Int32).new(0)

    def initialize
      stub = Node(T).new
      @head = stub
      @tail = Atomic(Node(T)).new(stub)
    end

    # Enqueues *value* from any thread or fiber. Wait-free (one atomic swap).
    def push(value : T) : Nil
      node = Node(T).new(value)
      prev = @tail.swap(node, :acquire_release)
      @count.add(1, :relaxed)
      prev.next_node = node
    end

    # Dequeues the oldest item, or returns `nil` when the queue is empty.
    # Must be called by a single consumer at a time.
    def pop? : T?
      next_node = @head.next_node
      unless next_node
        # Check if a producer swapped @tail but hasn't linked @head.next yet.
        return if @head.same?(@tail.get(:acquire))
        next_node = wait_for_link(@head)
      end

      value = next_node.value
      next_node.value = nil
      @head = next_node
      @count.sub(1, :relaxed)
      value
    end

    # Dequeues every item currently available, yielding each in FIFO order,
    # and returns the number of drained items. Must be called by a single
    # consumer at a time.
    def drain(& : T -> Nil) : Int32
      drained = 0
      while value = pop?
        yield value
        drained += 1
      end
      drained
    end

    # Dequeues every available item into an `Array(T)`.
    def drain_all : Array(T)
      items = [] of T
      drain { |item| items << item }
      items
    end

    # Reports whether the queue appears empty.
    def empty? : Bool
      @head.next_node.nil? && @head.same?(@tail.get(:acquire))
    end

    # Approximate number of queued items (relaxed atomic count).
    def size_approx : Int32
      ::Math.max(@count.get(:relaxed), 0)
    end

    private def wait_for_link(head : Node(T)) : Node(T)
      spins = 0
      loop do
        if linked = head.next_node
          return linked
        end
        if spins < 64
          Intrinsics.pause
          spins += 1
        else
          Fiber.yield
        end
      end
    end
  end
end
