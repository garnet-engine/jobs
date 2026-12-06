module Garnet
  # Dedicated OS thread backed by Crystal's `Fiber::ExecutionContext::Isolated`
  # that owns a single fiber for its entire lifetime (for OpenGL render loops,
  # audio mixing, asset decoding, and editor background jobs) and retires its
  # `Garnet::ReleaseQueue` automatically on exit.
  #
  # Unlike raw `Thread.new`, an `Isolated` execution context gives the thread a
  # real Crystal scheduler and event loop so it interoperates safely with
  # `Channel`, `WaitGroup`, `Sync::RWLock`, `Garnet::FiberRWLock`, and `sleep`.
  #
  # Requires `-Dpreview_mt -Dexecution_context` on native targets.
  class OwnerThread
    getter name : String

    {% if flag?(:preview_mt) && flag?(:execution_context) %}
      @context : Fiber::ExecutionContext::Isolated? = nil
    {% end %}

    def initialize(@name : String, &block : ->)
      work = block
      {% if flag?(:preview_mt) && flag?(:execution_context) %}
        @context = Fiber::ExecutionContext::Isolated.new(@name) do
          work.call
        ensure
          Garnet::ReleaseQueue.retire
        end
      {% elsif flag?(:wasm32) || flag?(:docs) %}
        _ = work
        raise Garnet::Error.new("Garnet::OwnerThread is not supported on single-threaded WebAssembly")
      {% else %}
        _ = work
        {% raise "Garnet::OwnerThread requires Crystal execution contexts on native targets: compile with `-Dpreview_mt -Dexecution_context`" %}
      {% end %}
    end

    # Suspends the caller until this owner thread finishes, re-raising any
    # unhandled exception from the thread.
    def join : Nil
      {% if flag?(:preview_mt) && flag?(:execution_context) %}
        @context.try(&.wait)
      {% end %}
    end

    # :ditto:
    def wait : Nil
      join
    end

    # Reports whether the owner thread is still running.
    def running? : Bool
      {% if flag?(:preview_mt) && flag?(:execution_context) %}
        @context.try(&.running?) || false
      {% else %}
        false
      {% end %}
    end
  end
end
