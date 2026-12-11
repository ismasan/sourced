# frozen_string_literal: true

module Sourced
  class Machine
    # A machine's definition as a JSON-serializable Hash, for rendering it. It
    # borrows XState's vocabulary and nesting (+states+, +initial+, +type+,
    # +on+, +entry+ / +exit+, +after+, +invoke+) and keeps Sourced's meaning
    # where the two differ:
    #
    # * A state's id is its path (+reserving.suppliers.hotel.holding+),
    #   its key in +states+ its name.
    # * A region's initial position is a node of its own (+type: 'initial'+,
    #   id +"<region path>.initial"+), since it accepts commands. A machine with
    #   a +started+ state and no +initial+ block has none: it starts there.
    # * A state with regions is +type: 'parallel'+, its +states+ the regions.
    # * A compound state (a part's, see {Machine.state}) is
    #   +type: 'compound'+, its +states+ the part's states, its +initial+
    #   the part's start.
    # * Each command is one transition, listing every state it may move
    #   to as +targets+ (empty for a data-only command), and the data events
    #   it may append as +outputs+ (types). Transitions are listed
    #   on the state that takes them, targets in any region.
    # * Joins and children use Sourced's names: +on_done+ (the +done+ join),
    #   +children_done+, +invoke+ (a state's +start+, +on_done+ by child
    #   final), and the machine's +children+ (+kind+ +'spawn'+ when handlers
    #   start them, +'invoke'+ for a state's), +start+ (its +started+
    #   state) and +stop+ (its +Stop+). A handler (+on+ entries,
    #   +children_done+) lists the children its +starts:+ declares as +starts+
    #   (+group_id+s), +starts_optional+ when it may start none; a state
    #   lists the children it +stops+. +mounts+ lists the parts a state
    #   mounts (as regions, or as a compound state's), with +on_final+ by
    #   their root final.
    # * +entry+ and +exit+ list the state's actions, each with the message
    #   types it +dispatches+ and whether it's +optional+ (+| nil+); +after+ lists its
    #   timers: delays as declared (seconds, or a duration string: +'30m'+,
    #   +'P1D'+; see {NodeBuilder#after}; a computed one's is nil, with
    #   +computed+ naming it), with +dispatches+ and +optional+ too.
    # * A transition to a state's history ({State.history}) targets a
    #   history node in its +states+, as XState's: +type: 'history'+,
    #   +history: 'shallow' | 'deep'+, key +$history+ / +$deep_history+. It's
    #   only there when something targets it.
    #
    # Every node, region and child has a +status+ key: +nil+ for a definition,
    # filled in for an instance (see {Machine#to_h}), so both render with the
    # same code:
    #
    # * a region: +{ active:, current:, done: }+, +current+ being the region's
    #   latest position (also for an inactive region: where it was left; +nil+
    #   for a child machine that hasn't started). The
    #   machine's (its root region's) also has +value+, as in {View#value}, with ids;
    # * a node: +{ active:, visited:, entered_by: }+. Visited means entered
    #   since its region was last entered, the current state included;
    #   +entered_by+ is the transition that entered it, while it's active;
    # * a child: +{ instances: [{ keys:, state:, final: }] }+.
    #
    # The domain +context+ isn't included.
    class Chart
      # @param machine [Class<Sourced::Machine>] a validated machine
      # @param runtime [Runtime, nil] an instance's runtime, for its status
      def initialize(machine, runtime: nil)
        @machine = machine
        @runtime = runtime
        @tree = machine.tree
        @histories = history_targets
      end

      # @return [Hash]
      def to_h
        region(@tree.root).merge(
          machine: @machine.name,
          partition_by: @machine.partition_keys.map(&:to_s),
          start: @machine.start_state && root_id(@machine.start_state),
          stop: stop,
          children: @tree.children_specs.map { |spec| child(spec) },
          status: @runtime && region_status(@tree.root).merge(value: value(@tree.root))
        )
      end

      private

      def region(region)
        states = {}
        states['initial'] = node(region.initial_node) if initial_node?(region)
        region.nodes.each_value { |n| states[n.key.state_name.to_s] = node(n) unless n.initial? }

        {
          id: region.path || 'root',
          key: region.name.to_s,
          type: 'compound',
          initial: (initial_node?(region) ? region.initial_node : start_node(region)).path,
          states:,
          status: @runtime && region_status(region)
        }
      end

      def initial_node?(region)
        !region.compound? && !(region.root? && @machine.start_state && !region.nodes.key?(INITIAL))
      end

      # Where a region without an initial position starts: a compound
      # state's machine's start, or the machine's own +started+ state.
      def start_node(region) = region.compound? ? region.start_node : region.nodes.fetch(@machine.start_state)

      def action_chart(action) = { dispatches: action.outputs.messages.map(&:type), optional: action.outputs.optional }

      def node(node)
        compound = node.compound_region
        {
          id: node.path,
          key: node.initial? ? 'initial' : node.key.state_name.to_s,
          type: node_type(node),
          machine: node.machine.name,
          entry: node.entries.map { |action| action_chart(action) },
          exit: node.exits.map { |action| action_chart(action) },
          after: node.afters.map { |timer| { **timer.chart, **action_chart(timer) } },
          on: transitions(node, node.commands, 'command').merge(transitions(node, node.ons, 'event')),
          on_done: on_done_joins(node),
          always: eventless(node, node.always),
          children_done: node.children_joins.map do |join|
            { id: join.machine.group_id, targets: targets(node, join.definition.state_targets),
              outputs: join.definition.outputs.map(&:type), **starts(join.definition) }
          end,
          invoke: node.invokes.map do |spec|
            { id: spec.machine.group_id, src: spec.machine.name, on_done: finals_map(node, spec.machine, spec.on_done) }
          end,
          stops: node.stops.map(&:group_id),
          mounts: node.regions.select(&:mount).map do |region|
            { region: region.name.to_s, src: region.machine.name, on_final: finals_map(node, region.machine, region.on_final, region) }
          end,
          states: (compound ? region(compound)[:states] : node.regions.to_h { |child| [child.name.to_s, region(child)] })
            .merge(history_nodes(node)),
          status: @runtime && node_status(node)
        }.tap { |hash| hash[:initial] = compound.start_node.path if compound }
      end

      # +{ target:, guard: }+ each, +guard+ only when there is one.
      def eventless(node, list)
        list.map do |eventless|
          { target: target_id(node, eventless.target), guard: eventless.guard_label }.compact
        end
      end

      # A single unguarded +done+ is its target's id, as XState's +onDone+;
      # guarded ones a list, as {#eventless}.
      def on_done_joins(node)
        case node.dones
        in [] then nil
        in [eventless] unless eventless.guarded? then target_id(node, eventless.target)
        else eventless(node, node.dones)
        end
      end

      def node_type(node)
        if node.initial? then 'initial'
        elsif node.final? then 'final'
        elsif node.compound_region then 'compound'
        elsif node.regions.any? then 'parallel'
        else 'atomic'
        end
      end

      # Commands and +on+ events, by type: +kind+ tells them apart.
      def transitions(node, definitions, kind)
        definitions.values.to_h { |definition| [definition.command_class.type, transition(node, definition, kind)] }
      end

      def transition(node, definition, kind)
        {
          kind:,
          event: definition.command_class.type,
          label: definition.command_class.name.split('::').last,
          targets: targets(node, definition.state_targets),
          outputs: definition.outputs.map(&:type),
          optional: definition.optional?,
          auto: definition.auto?,
          **starts(definition)
        }
      end

      # The children a handler may start, by +group_id+; +starts_optional+
      # when it may start none (+starts: A | nil+).
      def starts(definition)
        { starts: definition.started_machines.map(&:group_id), starts_optional: definition.starts.include?(nil) }
      end

      def stop
        return unless @machine.stop_state

        { event: @machine::Stop.type, label: 'Stop', targets: [root_id(@machine.stop_state)] }
      end

      def child(spec)
        {
          id: spec.machine.group_id,
          machine: spec.machine.name,
          kind: spec.kind.to_s,
          state: spec.node&.path,
          stop_on: spec.stop_on.map(&:path),
          status: @runtime && { instances: child_refs(spec).map { |ref| child_ref(ref) } }
        }
      end

      # A state's spec lists the children its placement started; a handlers' one, theirs.
      def child_refs(spec)
        at = spec.node&.path
        @runtime.children(spec.machine).select { |ref| ref.at == at }
      end

      def child_ref(ref)
        { keys: ref.keys.to_h { |k, v| [k.to_s, v] }, state: ref.state.state_name.to_s, final: ref.final? }
      end

      def region_status(region)
        current = @runtime.current_node(region)
        { active: @runtime.active?(region), current: position_id(current), done: current.final? }
      end

      def node_status(node)
        active = @runtime.active_node?(node)
        entered_by = active && !node.initial? ? @runtime.entered_by(node.region) : nil
        {
          active:,
          visited: @runtime.visited?(node),
          entered_by: entered_by && { id: entered_by.id, type: entered_by.type, at: entered_by.created_at.utc.iso8601(6) }
        }
      end

      def value(region)
        current = @runtime.current_node(region)
        return position_id(current) if current.regions.empty?
        return { current.path => value(current.compound_region) } if current.compound_region

        { current.path => current.regions.to_h { |child| [child.name.to_s, value(child)] } }
      end

      # A child machine that hasn't started has no node for its position.
      def position_id(node) = node.initial? && !initial_node?(node.region) ? nil : node.path

      # A mounted part's or child's finals, by name, => the paths they map to.
      def finals_map(node, machine, map, region = nil)
        map.to_h do |final, target|
          from = region ? region.nodes.fetch(final).path : final.state_name.to_s
          [from, target_id(node, target)]
        end
      end

      def targets(node, handles) = handles.map { |handle| target_id(node, handle) }
      def root_id(handle) = @tree.root.nodes.fetch(handle).path

      # A state's id, or its history node's.
      def target_id(node, target)
        path = @tree.resolve(node, target).path
        (target in History) ? "#{path}.#{history_key(target)}" : path
      end

      def history_key(history) = history.deep ? '$deep_history' : '$history'

      def history_nodes(node)
        @histories.fetch(node.path, NONE).to_h do |history|
          key = history_key(history)
          [key, { id: "#{node.path}.#{key}", key:, type: 'history', history: history.deep ? 'deep' : 'shallow' }]
        end
      end

      # The histories something targets, by their state's path.
      def history_targets
        @tree.all_nodes.each_with_object(Hash.new { |h, k| h[k] = [] }) do |node, found|
          definitions = node.commands.values + node.ons.values + node.children_joins.map(&:definition)
          targets = definitions.flat_map(&:state_targets) + (node.always + node.dones).map(&:target) +
                    node.invokes.flat_map { |spec| spec.on_done.values } + node.regions.flat_map { |region| region.on_final.values }
          targets.grep(History).each do |history|
            list = found[@tree.resolve(node, history).path]
            list << history unless list.include?(history)
          end
        end
      end
    end
  end
end
