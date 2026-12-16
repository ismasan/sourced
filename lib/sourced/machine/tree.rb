# frozen_string_literal: true

module Sourced
  class Machine
    # A machine's definition placed into one tree: its regions and states,
    # and those of the parts it mounts, each knowing where it sits. A
    # {Region} or {Node} is a definition, owned by the machine that declares
    # it; a {PlacedRegion} or {PlacedNode} is that definition at a position in
    # the tree, with its own parent links and path. A part mounted twice is
    # placed twice: its states are one set of handles at two sets of paths.
    # The runtime, routing, validation and rendering work on the placed tree.
    #
    # Placed objects are built once per tree and compared by identity: the
    # runtime keys positions by placed region, and compares placed nodes.
    class Tree
      # +children_specs+: one {ChildSpec} per machine its handlers start
      # (+starts:+), and one per placed state that starts a child (its
      # +node+ the {PlacedNode}), in tree order. +children+: their machines, once each.
      attr_reader :root, :all_nodes, :all_regions, :children_specs, :children

      # @param machine [Class<Machine>]
      # @raise [DefinitionError] if two states are placed at one path
      def initialize(machine)
        @top = machine
        @placed = {}
        @placements = {}
        @paths = {}
        @region_paths = {}
        @all_nodes = []
        @all_regions = []
        @children_specs = []
        @spawns = {}
        @children = []
        @child_events = {}
        @machines = []
        @resolved = {}
        @root = place_machine(machine, :root, nil, nil)
        finish_children
      end

      # The placed nodes for a definition node: more than one when its machine is
      # mounted more than once.
      # @param node [Node]
      # @return [Array<PlacedNode>]
      def placed(node) = @placed.fetch(node)

      # @param handle [State]
      # @return [Array<PlacedNode>] where the state is placed
      def placements(handle) = @placements.fetch(handle, NONE)

      # @param handle [State]
      def state?(handle) = @placements.key?(handle)

      # @return [Array<State>] every placed state
      def states = @placements.keys

      # @param path [String] a state's path, or a region's initial position's (+<region path>.initial+)
      # @param message [Sourced::Message, nil] the stored message +path+ comes from, named in the error
      # @return [PlacedNode]
      # @raise [UnresolvablePathError] if nothing is at +path+
      def node_at(path, message = nil)
        @paths.fetch(path) do
          region_path, _, last = path.rpartition('.')
          region = last == INITIAL.to_s && @region_paths[region_path.empty? ? nil : region_path]
          unless region
            from = message && " (#{message.type} #{message.id})"
            raise UnresolvablePathError, "#{@top}: no state at #{path.inspect}#{from}"
          end

          region.initial_node
        end
      end

      # @param klass [Class]
      def child_event?(klass) = @child_events.key?(klass)

      # @param klass [Class] a child's +Started+ or +Finished+
      # @return [Class<Machine>, nil] the child machine
      def child_for(klass) = @child_events[klass]

      # @return [Array<Class>] the children's +Started+ and +Finished+
      def child_events = @child_events.keys

      # @param child [Class<Machine>]
      # @return [ChildSpec, nil] the spec of +child+ when handlers start it (+starts:+)
      def spawned(child) = @spawns[child]

      # @return [Array<Class<Machine>>] the machines mounted, in tree order, once each
      def mounted_machines = @machines.drop(1).uniq

      # Where a transition declared on +node+ to +handle+ goes: the placement of
      # +handle+ in +node+'s region or the nearest ancestor region that has one,
      # or else the one below +node+. Never a sibling region's.
      #
      # @param node [PlacedNode] the node that declares the transition
      # @param target [State, History] a {History} resolves to its state
      # @return [PlacedNode]
      # @raise [DefinitionError] if +target+ isn't reachable from +node+, is
      #   below it more than once, or is the history of a state without regions
      def resolve(node, target)
        @resolved.fetch([node, target]) do
          placed = resolve!(node, target.state)
          if (target in History) && placed.regions.empty?
            raise DefinitionError, "#{@top}: #{node.label} targets #{target}, but #{placed.label} has no regions to remember"
          end

          @resolved[[node, target]] = placed
        end
      end

      # What entering +node+ from outside enters: +node+, then its default
      # configuration, each compound state's machine's start all the way
      # down (any other region starts at its initial position, which isn't entered).
      # @param node [PlacedNode]
      # @return [Array<PlacedNode>] outermost first
      def default_entry(node)
        [node, *node.regions.flat_map { |region| region.compound? ? default_entry(region.start_node) : NONE }]
      end

      # Every transition the definition declares, as +[source, target, history]+
      # (+target+ placed, +history+ the {History} it targets, or nil):
      # commands, +on+, +children_done+, +always+, +done+, a state's child's
      # +on_done+, mounted parts' +on_final+ (from the mounted final), and
      # +stopped+ (from each other top-level state).
      # @return [Array(PlacedNode, PlacedNode, History | nil)]
      def transitions
        @transitions ||= begin
          triples = all_nodes.flat_map do |node|
            definitions = node.commands.values + node.ons.values + node.children_joins.map(&:definition)
            targets = definitions.flat_map(&:state_targets) + (node.always + node.dones).map(&:target) +
                      node.invokes.flat_map { |spec| spec.on_done.values }
            own = targets.map { |handle| [node, resolve(node, handle), (handle in History) ? handle : nil] }
            mounted = node.regions.flat_map do |region|
              region.on_final.map { |final, handle| [region.nodes.fetch(final), resolve(node, handle), (handle in History) ? handle : nil] }
            end
            own + mounted
          end
          if @top.stop_state
            stop = root.nodes.fetch(@top.stop_state)
            triples += root.nodes.each_value.reject { |node| node.equal?(stop) }.map { |node| [node, stop, nil] }
          end
          triples.freeze
        end
      end

      # The classes of the events that can enter +node+: a transition's
      # target's, for the states it enters (the path down to the target from
      # the region holding both ends, and the target's default entry, or any
      # state below it for a {History}), and a child's +Started+ for what
      # starting it enters.
      # @param node [PlacedNode]
      # @return [Array<Class>]
      def entered_by(node) = (@entered_by ||= entering_classes).fetch(node, NONE)

      # The innermost region holding both ends of a transition: what it
      # exits and enters is below it.
      # @return [PlacedRegion, nil]
      def domain(source, target)
        lineage = target.region.lineage
        source.regions.find { |r| lineage.include?(r) } || source.region.lineage.find { |r| lineage.include?(r) }
      end

      # The states a transition enters down to +target+ from +domain+,
      # outermost first.
      # @return [Array<PlacedNode>]
      def entry_chain(target, domain)
        chain = [target]
        chain.unshift(chain.first.region.parent) until chain.first.region.equal?(domain)
        chain
      end

      # @param handle [State] a state of the root region
      # @return [Array<String>] the paths starting at +handle+ enters
      def default_entry_paths(handle) = default_entry(root.nodes.fetch(handle)).map(&:path)

      private

      def entering_classes
        entering = Hash.new { |h, k| h[k] = [] }
        transitions.each do |source, target, history|
          next unless (region = domain(source, target))

          below = history ? descendants(target) : default_entry(target).drop(1)
          (entry_chain(target, region) + below).each { |node| entering[node] << target.key }
        end
        if (started = @top.start_state)
          default_entry(root.nodes.fetch(started)).each { |node| entering[node] << @top::Started }
        end
        entering.transform_values { |classes| classes.uniq.freeze }
      end

      # Every state placed below +node+, at any depth.
      def descendants(node)
        node.regions.flat_map { |region| region.nodes.values.flat_map { |child| [child, *descendants(child)] } }
      end


      def resolve!(node, handle)
        placements = placements(handle)
        raise DefinitionError, "#{@top}: #{node.label} targets #{handle.inspect}, which isn't a state" if placements.empty?

        lineage = node.region.lineage
        around = placements.select { |placed| lineage.include?(placed.region) }
        return around.max_by { |placed| placed.region.depth } if around.any?

        below = placements.select { |placed| placed.descendant_of?(node) }
        if below.size > 1
          raise DefinitionError,
                "#{@top}: #{node.label} targets #{handle.inspect}, which is below it #{below.size} times " \
                "(#{below.map(&:path).join(', ')})"
        end
        return below.first if below.any?

        raise DefinitionError,
              "#{@top}: #{node.label} targets #{handle.inspect} (at #{placements.map(&:path).join(', ')}); " \
              "#{node.label} can only reach #{node.region.label}, its ancestors, or its own regions"
      end

      def place_machine(machine, name, parent, mount)
        @machines << machine
        machine.children_specs.each_value { |spec| add_child(spec) unless @spawns.key?(spec.machine) }
        place_region(machine.root, name, parent, machine, mount)
      end

      def place_region(region, name, parent, machine, mount)
        placed = PlacedRegion.new(region, name, parent, machine, mount)
        @all_regions << placed
        @region_paths[placed.path] = placed unless placed.compound?
        region.nodes.each_value do |node|
          # A compound state's machine starts at its start state: its
          # initial position is never reached, so it isn't part of the tree.
          next if node.initial? && placed.compound?

          place_node(node, placed)
        end
        placed
      end

      def place_node(node, region)
        placed = PlacedNode.new(node, region)
        (@placed[node] ||= []) << placed
        @all_nodes << placed
        unless node.initial?
          (@placements[node.key] ||= []) << placed
          if @paths.key?(placed.path)
            raise DefinitionError, "#{@top}: two states at #{placed.path} (#{@paths[placed.path].node.key.inspect}, #{node.key.inspect})"
          end

          @paths[placed.path] = placed
        end
        region.nodes[node.key] = placed
        placed.invokes.each { |spec| add_child(spec) }
        node.regions.each do |child|
          placed.regions <<
            case child
            in RegionMount => mount then place_machine(mount.machine, mount.name, placed, mount)
            else place_region(child, child.name, placed, region.machine, nil)
            end
        end
      end

      # Handlers' starts of one machine share a spec, however many machines
      # declare them; each placement of a state that starts a child has its own.
      def add_child(spec)
        @children_specs << spec
        @spawns[spec.machine] = spec unless spec.invoke?
        @children << spec.machine unless @children.include?(spec.machine)
      end

      # Handlers' children are stopped where a placed state +stops+ them.
      def finish_children
        @children_specs.map! do |spec|
          next spec if spec.invoke?

          @spawns[spec.machine] = spec.with(stop_on: @all_nodes.select { |node| node.stops.include?(spec.machine) })
        end
        @children.each { |child| [child::Started, child::Finished].each { |klass| @child_events[klass] = child } }
      end
    end

    # A {Region} at its position in a {Tree}.
    class PlacedRegion
      attr_reader :region, :name, :parent, :machine, :mount, :nodes

      # @param region [Region] the definition
      # @param name [Symbol]
      # @param parent [PlacedNode, nil] nil for the tree's root
      # @param machine [Class<Machine>] the machine whose definition this is
      # @param mount [RegionMount, nil] when the region is a mounted part's root
      def initialize(region, name, parent, machine, mount)
        @region = region
        @name = name
        @parent = parent
        @machine = machine
        @mount = mount
        @nodes = {}
      end

      def root? = parent.nil?

      # A compound state's region: entered at its machine's start
      # state, with the state that mounts it.
      def compound? = mount&.compound? || false

      # @return [PlacedNode, nil] where a compound region starts
      def start_node = compound? ? nodes.fetch(machine.start_state) : nil

      # @return [Hash{State => State}] a mounted part's root finals => the parent's states
      def on_final = mount ? mount.on_final : NONE_MAP

      # The region's position before its first state, declared or not.
      def initial_node = nodes[INITIAL] || (@blank_initial ||= PlacedNode.new(region.initial_node, self))

      # @return [Array<PlacedRegion>] this region and its ancestors, innermost first
      def lineage = @lineage ||= root? ? [self] : [self, *parent.region.lineage]

      def depth = lineage.size

      # The region's part of its states' paths: a compound region's
      # states follow its state directly, a parallel region's go
      # through the region's name.
      # @return [String, nil] nil for the root
      def path
        return @path if defined?(@path)

        @path = if root? then nil
                elsif compound? then parent.path
                else "#{parent.path}.#{name}"
                end
      end

      def label = root? ? 'the root region' : "region #{path}"

      NONE_MAP = {}.freeze
    end

    # A {Node} at its position in a {Tree}: the definition's commands and
    # actions, the tree's structure.
    class PlacedNode
      attr_reader :node, :region, :regions, :invokes

      # @param node [Node] the definition
      # @param region [PlacedRegion]
      def initialize(node, region)
        @node = node
        @region = region
        @regions = []
        # The children this placement starts: its own specs, so each placement's are told apart.
        @invokes = node.invokes.map { |spec| spec.with(node: self) }.freeze
      end

      # @return [Class<Machine>] the machine whose definition this is
      def machine = region.machine

      def key = node.key
      def final? = node.final?
      def initial? = node.initial?
      def commands = node.commands
      def ons = node.ons
      def entries = node.entries
      def exits = node.exits
      def afters = node.afters
      def stops = node.stops
      def children_joins = node.children_joins
      def always = node.always
      def dones = node.dones
      def transient? = node.transient?

      # Dot-separated names from the root: +reserving.suppliers.hotel.holding+.
      # A region's initial position is +<region path>.initial+.
      def path = @path ||= [region.path, initial? ? INITIAL : key.state_name].compact.join('.')

      def label = initial? ? "#{region.label}'s initial position" : path

      # @return [PlacedRegion, nil] the region of a compound state
      def compound_region = regions.find(&:compound?)

      # Whether this state is inside +other+'s regions, at any depth.
      def descendant_of?(other)
        parent = region.parent
        !parent.nil? && (parent.equal?(other) || parent.descendant_of?(other))
      end
    end
  end
end
