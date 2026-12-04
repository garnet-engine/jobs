require "./jobs"
require "./release_queue"

module Garnet
  # Hands one value per frame from the World thread to a consumer that owns
  # its own thread, so frame N is consumed while the World simulates N+1.
  #
  # Use it for subsystems that take an immutable snapshot and never write
  # back to the World: render submission, audio mixing, recording.
  #
  # ```
  # submit = Garnet::Pipeline(RenderFrame).new("render", depth: 1,
  #   setup: -> { context.make_current },
  #   teardown: -> { context.release }) do |frame|
  #   renderer.submit(frame) # runs on the pipeline's own thread
  # end
  #
  # world.schedule.add(:render) { |w, _| submit.push(build_frame(w)) }
  # # ...
  # submit.close # drains queued frames, runs teardown, joins the thread
  # ```
  #
  # *depth* bounds how many values may be pushed but not yet fully consumed.
  # With depth 1, `#push` of frame N+1 waits until frame N has been consumed,
  # so the World runs at most one frame ahead. Depth 2 allows one more queued
  # frame.
  #
  # The consumer, *setup* and *teardown* run on one dedicated thread (an
  # `Fiber::ExecutionContext::Isolated` with `-Dexecution_context`), so
  # thread-affine native state such as a GL context stays on that thread.
  # With legacy `-Dpreview_mt` alone they still stay on one thread, which
  # may be shared with other fibers; it is a thread other than the one that
  # created the pipeline unless `CRYSTAL_WORKERS` is 1.
  # Without multithreading, or with `threaded: false`, the consumer runs
  # inside `#push` on the calling thread with the same ordering, back-pressure
  # and error behavior.
  #
  # If the consumer raises, the pipeline stops consuming. The World thread
  # receives a `Pipeline::Error` (with the original exception as `cause`)
  # from the next `#push`, `#try_push` or `#flush`, or from `#close` if no
  # other call has reported it yet.
  #
  # A pushed value is shared with the consumer thread. Push immutable values,
  # or values the World thread no longer touches.
  class Pipeline(T)
    # Reports that the consumer failed. `cause` holds its exception.
    class Error < Garnet::Error
    end

    # Raised when a value is pushed after `#close`.
    class ClosedError < Error
    end

    private record Item(T), value : T

    private class Flush
      getter signal = Channel(Nil).new(1)
    end

    # Returns the pipeline's name, used for its thread.
    getter name : String
    # Returns the maximum number of values pushed but not yet consumed.
    getter depth : Int32
    # Reports whether the consumer runs on its own thread.
    getter? threaded : Bool

    @channel : Channel(Item(T) | Flush)
    @error : Exception? = nil
    @reported = false
    @closed = false
    @stopped = Channel(Nil).new
    @consumed = Atomic(UInt64).new(0)

    # Creates a pipeline and starts its consumer thread.
    #
    # *setup* runs on the consumer thread before the first value, and
    # *teardown* after the last one, including after a failure. A raise from
    # *setup* fails the pipeline like a consumer failure.
    def initialize(@name : String, *, @depth : Int32 = 1, threaded : Bool = Jobs::PARALLEL,
                   @setup : Proc(Nil)? = nil, @teardown : Proc(Nil)? = nil, &@consumer : T -> Nil)
      unless 1 <= @depth <= 64
        raise ArgumentError.new("Pipeline depth must be between 1 and 64, got #{@depth}. Use 1 (one frame in flight) or 2")
      end
      @threaded = threaded && Jobs::PARALLEL
      @channel = Channel(Item(T) | Flush).new(@depth - 1)
      if @threaded
        start_thread
      else
        begin
          @setup.try &.call
        rescue ex
          @error = ex
        end
      end
    end

    # Returns how many values the consumer has finished.
    def consumed : UInt64
      @consumed.get(:acquire)
    end

    # Reports whether the consumer has failed.
    def failed? : Bool
      !@error.nil?
    end

    # Reports whether `#close` has run.
    def closed? : Bool
      @closed
    end

    # Hands *value* to the consumer, first waiting while `depth` values are
    # still unconsumed.
    #
    # Raises `Error` if the consumer has failed and `ClosedError` after `#close`.
    def push(value : T) : Nil
      check_usable
      if @threaded
        begin
          @channel.send(Item(T).new(value))
        rescue Channel::ClosedError
          check_usable
        end
      else
        consume(value)
        check_usable
      end
    end

    # Hands *value* to the consumer if that needs no waiting. Returns false,
    # leaving the value unconsumed, when `depth` values are still in flight.
    #
    # Inline pipelines consume immediately and always return true.
    def try_push(value : T) : Bool
      check_usable
      return (push(value); true) unless @threaded
      sent = begin
        select
        when @channel.send(Item(T).new(value))
          true
        else
          false
        end
      rescue Channel::ClosedError
        false
      end
      check_usable
      sent
    end

    # Waits until every value pushed so far has been consumed.
    #
    # Raises `Error` if the consumer has failed.
    def flush : Nil
      check_usable
      return unless @threaded
      marker = Flush.new
      begin
        @channel.send(marker)
        select
        when marker.signal.receive?
        when @stopped.receive?
        end
      rescue Channel::ClosedError
      end
      check_usable
    end

    # Consumes every queued value, runs *teardown* on the consumer thread and
    # waits for that thread to finish.
    #
    # Raises `Error` if the consumer failed and no earlier call reported it.
    # Repeated calls have no effect.
    def close : Nil
      return if @closed
      @closed = true
      if @threaded
        @channel.close
        @stopped.receive?
      else
        run_teardown
      end
      report
    end

    private def check_usable : Nil
      raise ClosedError.new("Pipeline #{@name.inspect} is closed") if @closed
      if error = @error
        @reported = true
        raise Error.new("Pipeline #{@name.inspect} consumer failed: #{error.message}", cause: error)
      end
    end

    private def report : Nil
      if (error = @error) && !@reported
        @reported = true
        raise Error.new("Pipeline #{@name.inspect} consumer failed: #{error.message}", cause: error)
      end
    end

    # Runs on the consumer thread (or inline).
    private def consume(value : T) : Nil
      return if @error
      @consumer.call(value)
      @consumed.add(1, :release)
    rescue ex
      @error = ex
    end

    private def run_teardown : Nil
      @teardown.try &.call
    rescue ex
      @error ||= ex
    end

    private def start_thread : Nil
      {% if flag?(:execution_context) %}
        Fiber::ExecutionContext::Isolated.new(@name) { consumer_loop }
      {% elsif flag?(:preview_mt) %}
        # Off the World thread whenever another scheduler thread exists.
        LegacyMT.spawn(@name, LegacyMT.next_slot) { consumer_loop }
      {% end %}
    end

    private def consumer_loop : Nil
      begin
        @setup.try &.call
      rescue ex
        @error = ex
      end
      while message = @channel.receive?
        case message
        in Flush
          message.signal.send(nil)
        in Item(T)
          consume(message.value)
          # Stop accepting values and wake a blocked producer.
          @channel.close if @error
        end
      end
    ensure
      run_teardown
      retire_thread
      @stopped.close
    end

    # An `Isolated` context's thread ends with the consumer, so retire its
    # release queue (see `ReleaseQueue.retire`) after teardown has closed
    # the native resources it owned. Legacy `-Dpreview_mt` fibers share
    # their thread with others, so their queue stays.
    private def retire_thread : Nil
      {% if flag?(:execution_context) %}
        ReleaseQueue.retire
      {% end %}
    rescue ex
      @error ||= ex
    end
  end

  # A bounded, lock-free queue of commands from one producer thread to one
  # consumer thread, such as World thread to audio mixer.
  #
  # Neither side blocks or allocates, so the consumer may be a real-time
  # native callback thread that Crystal didn't create (an audio device
  # callback): it may call `#pop?` and `#drain` but nothing that allocates.
  #
  # ```
  # commands = Garnet::CommandQueue(AudioCommand).new(256)
  #
  # # World thread
  # commands.push(AudioCommand.play(voice, sound))
  #
  # # Audio callback thread
  # commands.drain { |command| mixer.apply(command) }
  # ```
  #
  # Prefer value types (structs, enums, numbers) for *T*; a reference pushed
  # here must not be touched by the producer afterwards.
  #
  # The queue is single-producer, single-consumer. The producer thread is
  # recorded on the first `#push` and pushes from another thread raise
  # `Error`. Calling `#pop?` from two threads at once is undefined.
  class CommandQueue(T)
    # Reports misuse of a command queue.
    class Error < Garnet::Error
    end

    # Raised by `#push` when the consumer has fallen `capacity` commands behind.
    class FullError < Error
    end

    # Returns the number of commands the queue holds.
    getter capacity : Int32

    @buffer : Pointer(T)
    @mask : UInt64
    # Next slot to read. Written only by the consumer.
    @head = Atomic(UInt64).new(0)
    # Next slot to write. Written only by the producer.
    @tail = Atomic(UInt64).new(0)
    @producer : Thread? = nil

    # Creates a queue holding at least *capacity* commands (rounded up to a
    # power of two).
    def initialize(capacity : Int32)
      raise ArgumentError.new("CommandQueue capacity must be between 1 and 2**24, got #{capacity}") unless 1 <= capacity <= (1 << 24)
      @capacity = ::Math.pw2ceil(capacity)
      @mask = (@capacity - 1).to_u64
      @buffer = Pointer(T).malloc(@capacity)
    end

    # Appends *command*. Raises `FullError` when the queue is full: drain it
    # more often or create it with a larger capacity.
    def push(command : T) : Nil
      unless try_push(command)
        raise FullError.new("CommandQueue(#{T}) is full (#{@capacity} commands). Drain it more often, or create it with a larger capacity")
      end
    end

    # Appends *command* and returns true, or returns false if the queue is full.
    def try_push(command : T) : Bool
      check_producer
      tail = @tail.get(:relaxed)
      return false if tail &- @head.get(:acquire) >= @capacity.to_u64
      @buffer[tail & @mask] = command
      @tail.set(tail &+ 1, :release)
      true
    end

    # Removes and returns the oldest command, or `nil` when the queue is empty.
    # Consumer side only.
    def pop? : T?
      head = @head.get(:relaxed)
      return nil if head == @tail.get(:acquire)
      slot = @buffer + (head & @mask)
      command = slot.value
      # Zero the slot so it doesn't keep a reference alive until overwritten.
      slot.clear
      @head.set(head &+ 1, :release)
      command
    end

    # Yields queued commands oldest first, at most *limit* of them, and
    # returns how many it yielded. Consumer side only.
    def drain(limit : Int32 = @capacity, & : T ->) : Int32
      count = 0
      while count < limit
        head = @head.get(:relaxed)
        break if head == @tail.get(:acquire)
        slot = @buffer + (head & @mask)
        command = slot.value
        slot.clear
        @head.set(head &+ 1, :release)
        count += 1
        yield command
      end
      count
    end

    # Returns the number of queued commands. Exact only when neither side is
    # running concurrently.
    def size : Int32
      (@tail.get(:acquire) &- @head.get(:acquire)).to_i32
    end

    # Reports whether no commands are queued.
    def empty? : Bool
      size == 0
    end

    private def check_producer : Nil
      current = Thread.current
      if producer = @producer
        unless producer.same?(current)
          raise Error.new("CommandQueue(#{T}) has one producer thread, and this push came from another. Give each producer thread its own queue")
        end
      else
        @producer = current
      end
    end
  end
end
