require "wait_group"

module Garnet
  class Jobs
    # Runs every proc in *tasks* concurrently across pool workers and the
    # calling thread, returning once all tasks have finished. Re-raises the
    # first exception raised by any task.
    def run_all(tasks : Indexable(Proc(Nil))) : Nil
      return if tasks.empty?
      parallel_for(tasks.size, chunk_size: 1) do |range, _|
        range.each { |index| tasks[index].call }
      end
    end

    # Executes a directed acyclic graph of *node_count* tasks using lock-free
    # atomic dependency counters.
    #
    # *successors* maps each node index `0...node_count` to the list of nodes
    # that depend on it. *in_degrees* holds the initial dependency count for
    # each node. A node is dispatched as soon as all of its predecessors
    # finish, without waiting for unrelated chains at a global stage barrier.
    #
    # On single-threaded builds (or when `node_count <= 1`), nodes run inline
    # in topological order. If any node raises, unstarted nodes are skipped
    # and the first exception is re-raised once in-flight nodes complete.
    def run_dag(
      node_count : Int32,
      successors : Array(Array(Int32)),
      in_degrees : Array(Int32),
      &block : Int32 -> Nil
    ) : Nil
      return if node_count <= 0
      check_open
      if !parallel? || node_count == 1
        run_dag_serial(node_count, successors, in_degrees, block)
        return
      end

      dag = DagWork.new(self, node_count, successors, in_degrees, block)
      roots = dag.seed_roots
      raise Error.new("Cycle detected in Jobs#run_dag (no root nodes)") if roots == 0

      helpers = ::Math.min(@worker_count, ::Math.max(roots - 1, 0))
      helpers.times { break unless offer(dag) }
      dag.wait
    end

    private def run_dag_serial(
      node_count : Int32,
      successors : Array(Array(Int32)),
      in_degrees : Array(Int32),
      block : Proc(Int32, Nil),
    ) : Nil
      remaining = in_degrees.dup
      ready = Deque(Int32).new
      node_count.times { |i| ready << i if remaining[i] == 0 }
      raise Error.new("Cycle detected in Jobs#run_dag (no root nodes)") if ready.empty?

      visited = 0
      while id = ready.shift?
        block.call(id)
        visited += 1
        successors[id].each do |succ|
          remaining[succ] -= 1
          ready << succ if remaining[succ] == 0
        end
      end
      raise Error.new("Cycle detected in Jobs#run_dag (#{visited} of #{node_count} nodes ran)") if visited != node_count
    end

    # :nodoc:
    def recruit_dag_worker(work : Work) : Nil
      offer(work)
    end

    # Lock-free DAG execution work item using atomic in-degree counters and a
    # lock-free Treiber stack of ready nodes (each node is pushed at most once,
    # so ABA is impossible).
    private class DagWork < Work
      private class ReadyNode
        getter id : Int32
        property next_node : ReadyNode?

        def initialize(@id : Int32)
        end
      end

      private class DepCounter
        def initialize(initial : Int32)
          @value = Atomic(Int32).new(initial)
        end

        def decrement : Int32
          @value.sub(1, :acquire_release)
        end
      end

      @jobs : Jobs
      @node_count : Int32
      @successors : Array(Array(Int32))
      @in_degrees : Array(Int32)
      @block : Proc(Int32, Nil)
      @deps : Array(DepCounter)
      @nodes : Array(ReadyNode)
      @ready_head = Atomic(ReadyNode?).new(nil)
      @remaining : Atomic(Int32)
      @failed = Atomic(Bool).new(false)
      @error : Exception? = nil
      @done = WaitGroup.new(1)

      def initialize(
        @jobs : Jobs,
        @node_count : Int32,
        @successors : Array(Array(Int32)),
        @in_degrees : Array(Int32),
        @block : Proc(Int32, Nil),
      )
        @deps = Array(DepCounter).new(@node_count) { |i| DepCounter.new(@in_degrees[i]) }
        @nodes = Array(ReadyNode).new(@node_count) { |i| ReadyNode.new(i) }
        @remaining = Atomic(Int32).new(@node_count)
      end

      def seed_roots : Int32
        roots = 0
        @node_count.times do |i|
          next unless @in_degrees[i] == 0
          push_ready(i)
          roots += 1
        end
        roots
      end

      def work : Nil
        while id = pop_ready?
          execute_node(id)
        end
      end

      def done? : Bool
        @remaining.get(:acquire) == 0
      end

      def wait : Nil
        work
        Jobs.spin_until(SPIN_WAIT) { done? }
        @done.wait
        if @failed.get(:acquire)
          if err = @error
            raise err
          end
        end
      end

      private def execute_node(id : Int32) : Nil
        unless @failed.get(:acquire)
          begin
            @block.call(id)
          rescue ex
            _, first = @failed.compare_and_set(false, true, :acquire_release, :relaxed)
            @error = ex if first
          end
        end
        unlock_successors(id)
        @done.done if @remaining.sub(1, :acquire_release) == 1
      end

      private def unlock_successors(id : Int32) : Nil
        newly_ready = 0
        @successors[id].each do |succ|
          next unless @deps[succ].decrement == 1
          push_ready(succ)
          newly_ready += 1
        end
        # This worker will pick up one newly ready node on its next loop
        # iteration; recruit helpers for any additional ready fan-out.
        (newly_ready - 1).times { @jobs.recruit_dag_worker(self) } if newly_ready > 1
      end

      private def push_ready(id : Int32) : Nil
        node = @nodes[id]
        loop do
          head = @ready_head.get(:acquire)
          node.next_node = head
          _, ok = @ready_head.compare_and_set(head, node, :acquire_release, :relaxed)
          return if ok
        end
      end

      private def pop_ready? : Int32?
        loop do
          head = @ready_head.get(:acquire)
          return unless head
          _, ok = @ready_head.compare_and_set(head, head.next_node, :acquire_release, :relaxed)
          return head.id if ok
        end
      end
    end
  end

  # Scoped cooperative multi-fiber runner for concurrent I/O or read-only
  # workloads (such as parallel graphics extraction, physics queries, audio,
  # and network snapshot capture).
  #
  # When compiled with `-Dpreview_mt -Dexecution_context` and `parallel: true`,
  # fibers execute on a shared `Fiber::ExecutionContext::Parallel` (created
  # lazily once for the process so repeated per-frame groups never leak
  # OS threads) and may migrate safely across threads when yielding on
  # `FiberRWLock` or channels. Without execution contexts, fibers run
  # cooperatively on the active scheduler with identical semantics.
  class FiberGroup
    {% if flag?(:preview_mt) && flag?(:execution_context) %}
      @@shared_parallel : Fiber::ExecutionContext::Parallel?
      @@shared_parallel_lock = Thread::Mutex.new

      # Returns the process-wide `Fiber::ExecutionContext::Parallel` reused by
      # parallel `FiberGroup` runs.
      def self.shared_context : Fiber::ExecutionContext::Parallel
        if existing = @@shared_parallel
          return existing
        end
        @@shared_parallel_lock.synchronize do
          @@shared_parallel ||= Fiber::ExecutionContext::Parallel.new(
            "garnet.fibers",
            ::Math.max(Fiber::ExecutionContext.default_workers_count, 2)
          )
        end
      end
    {% end %}

    @wg = WaitGroup.new
    @failed = Atomic(Bool).new(false)
    @error : Exception? = nil
    @parallel : Bool

    # Creates a `FiberGroup`. When *parallel* is `true` under
    # `-Dpreview_mt -Dexecution_context`, fibers run on `FiberGroup.shared_context`.
    def initialize(*, @parallel : Bool = true)
    end

    # Spawns a fiber inside the group.
    def spawn(&block : -> Nil) : Nil
      @wg.add(1)
      runner = -> do
        begin
          block.call
        rescue ex
          _, first = @failed.compare_and_set(false, true, :acquire_release, :relaxed)
          @error = ex if first
        ensure
          @wg.done
        end
      end

      {% if flag?(:preview_mt) && flag?(:execution_context) %}
        if @parallel
          FiberGroup.shared_context.spawn(&runner)
          return
        end
      {% end %}
      ::spawn(&runner)
    end

    # Waits for every spawned fiber in this group to finish and re-raises the
    # first exception raised by any fiber, if any.
    def wait : Nil
      @wg.wait
      if @failed.get(:acquire)
        if err = @error
          raise err
        end
      end
    end

    # Convenience helper: creates a `FiberGroup`, yields it to spawn fibers,
    # and waits for all of them before returning.
    def self.run(*, parallel : Bool = true, & : FiberGroup -> Nil) : Nil
      group = new(parallel: parallel)
      begin
        yield group
      ensure
        group.wait
      end
    end
  end
end
