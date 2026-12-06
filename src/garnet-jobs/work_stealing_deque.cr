module Garnet
  # Lock-free Chase-Lev work-stealing deque with dynamic power-of-two growth.
  #
  # The owner thread/fiber pushes and pops at the bottom end (LIFO, maximizing
  # cache locality). Any number of thief threads/fibers may steal concurrently
  # from the top end (FIFO, stealing the largest/oldest tasks first).
  #
  # Because Crystal's garbage collector keeps old ring arrays alive while any
  # thief still references them, resizing is completely safe without hazard
  # pointers or epoch reclamation.
  class WorkStealingDeque(T)
    private class Ring(U)
      getter capacity : Int64
      getter mask : Int64
      @slots : Pointer(U?)

      def initialize(capacity : Int64)
        @capacity = capacity
        @mask = capacity - 1_i64
        @slots = Pointer(U?).malloc(capacity.to_i32, nil)
      end

      def get(index : Int64) : U?
        @slots[(index & @mask).to_i32]
      end

      def put(index : Int64, value : U?) : Nil
        @slots[(index & @mask).to_i32] = value
      end

      def grow(bottom : Int64, top : Int64) : Ring(U)
        grown = Ring(U).new(@capacity * 2_i64)
        i = top
        while i < bottom
          grown.put(i, get(i))
          i += 1_i64
        end
        grown
      end
    end

    @top = Atomic(Int64).new(0_i64)
    @bottom = Atomic(Int64).new(0_i64)
    @ring : Atomic(Ring(T))

    # Creates a work-stealing deque with an initial capacity rounded up to a
    # power of two (minimum 8).
    def initialize(initial_capacity : Int32 = 64)
      raise ArgumentError.new("WorkStealingDeque capacity must be positive, got #{initial_capacity}") if initial_capacity < 1
      cap = 8_i64
      while cap < initial_capacity
        cap <<= 1
      end
      @ring = Atomic(Ring(T)).new(Ring(T).new(cap))
    end

    # Pushes *value* onto the bottom of the deque. Owner-only.
    def push_bottom(value : T) : Nil
      bottom = @bottom.get(:relaxed)
      top = @top.get(:acquire)
      ring = @ring.get(:relaxed)

      if bottom - top >= ring.capacity
        ring = ring.grow(bottom, top)
        @ring.set(ring, :release)
      end

      ring.put(bottom, value)
      @bottom.set(bottom + 1_i64, :release)
    end

    # Pops the most recently pushed item from the bottom (LIFO), or returns
    # `nil` if the deque is empty. Owner-only.
    def pop_bottom? : T?
      bottom = @bottom.get(:relaxed) - 1_i64
      ring = @ring.get(:relaxed)
      @bottom.set(bottom, :relaxed)
      Atomic.fence(:sequentially_consistent)
      top = @top.get(:relaxed)

      if top <= bottom
        item = ring.get(bottom)
        if top == bottom
          # Last item: race against thieves via CAS on @top.
          _, won = @top.compare_and_set(top, top + 1_i64, :sequentially_consistent, :relaxed)
          @bottom.set(top + 1_i64, :relaxed)
          return unless won
        end
        item
      else
        @bottom.set(top, :relaxed)
        nil
      end
    end

    # Steals the oldest item from the top (FIFO), or returns `nil` if empty or
    # contended by another thief. Safe to call concurrently from any thread or
    # fiber.
    def steal? : T?
      loop do
        top = @top.get(:acquire)
        Atomic.fence(:sequentially_consistent)
        bottom = @bottom.get(:acquire)
        return unless top < bottom

        ring = @ring.get(:acquire)
        item = ring.get(top)
        _, won = @top.compare_and_set(top, top + 1_i64, :sequentially_consistent, :relaxed)
        return item if won
      end
    end

    # Returns the approximate number of items in the deque.
    def size : Int32
      diff = @bottom.get(:acquire) - @top.get(:acquire)
      diff > 0 ? diff.to_i32 : 0
    end

    # Reports whether the deque currently appears empty.
    def empty? : Bool
      size == 0
    end
  end
end
