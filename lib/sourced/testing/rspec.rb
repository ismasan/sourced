# frozen_string_literal: true

require 'sourced'
require 'sourced/store'

module Sourced
  module Testing
    module RSpec
      NONE = [].freeze

      # Entry point for reactors GWT tests.
      #
      # Works with any reactor that responds to the standard
      # <tt>handle_batch(partition_values, new_messages, history:, replaying:)</tt>
      # contract (Deciders, Projectors, DurableWorkflows), and with inline projectors:
      # classes with no +handle_batch+ whose instances +evolve+ messages, built
      # with +new+ (ex. {Sourced::Projector::Inline} subclasses).
      #
      # @param reactor_class [Class] a reactor or inline projector
      # @param partition_attrs [Hash] partition key-value pairs (e.g. device_id: 'd1');
      #   none for an inline projector, which takes no partition values
      # @return [GWT]
      #
      # @example Decider
      #   with_reactor(MyDecider, device_id: 'd1')
      #     .given(DeviceRegistered, device_id: 'd1', name: 'Sensor')
      #     .when(BindDevice, device_id: 'd1', asset_id: 'a1')
      #     .then(DeviceBound, device_id: 'd1', asset_id: 'a1')
      #
      # @example Projector — assert context via block
      #   with_reactor(MyProjector, list_id: 'L1')
      #     .given(ItemAdded, list_id: 'L1', name: 'Apple')
      #     .then { |r| expect(r.context[:items]).to eq(['Apple']) }
      #
      # @example Inline projector — evolve given messages, assert context via block
      #   with_reactor(CartProjector)
      #     .given(ItemAdded, cart_id: 'c1', item_id: 'i1')
      #     .then { |r| expect(r.context[:items]).to eq(['i1']) }
      def with_reactor(reactor_class, **partition_attrs)
        GWT.new(reactor_class, **partition_attrs)
      end

      # Uniform result yielded to +.then+ / +.then!+ block callbacks.
      # Gives access to both the reactor's produced action pairs / messages
      # (what deciders typically assert on) and the evolved context (what
      # projectors typically assert on).
      RunResult = Data.define(:pairs, :messages, :context)

      class MessageMatcher
        LOCAL = Sourced::Message::LOCAL_METADATA_KEY

        # What +.then(Class, **payload)+ expects: a message of the class with
        # that payload, built from the class's payload schema rather than as an
        # instance (some messages, ex. machine states, can't be built from
        # their payload alone).
        Expected = Data.define(:message_class, :payload) do
          def self.build(klass, payload)
            payload_type = klass._schema.to_h.find { |key, _| key.to_sym == :payload }&.last
            new(message_class: klass, payload: payload_type ? payload_type.resolve(payload).value : payload)
          end

          # Compared as the expected message's class.
          def class = message_class
          def tags = Plumb::BLANK_HASH
          def metadata = Plumb::BLANK_HASH
        end

        def initialize(expected_messages)
          @expected_messages = Array(expected_messages)
          @errors = []
          @mismatching = Hash.new { |h, k| h[k] = [] }
        end

        def matches?(actual_messages)
          if @expected_messages.size != actual_messages.size
            @errors << "Expected #{@expected_messages.size} messages, but got #{actual_messages.size}"
            @errors << actual_messages.inspect
            return false
          end

          @expected_messages.each.with_index do |expected, idx|
            actual = actual_messages[idx]
            @mismatching[idx] << "expected a #{expected.class}, got #{actual.class}" unless actual.class == expected.class
            @mismatching[idx] << "expected payload #{expected.payload.to_h.inspect}, got #{actual.payload.to_h.inspect}" unless expected.payload == actual.payload
            # Tags and local metadata are asserted when the expected message has some.
            @mismatching[idx] << "expected tags #{expected.tags.inspect}, got #{actual.tags.inspect}" unless expected.tags.empty? || expected.tags == actual.tags
            expected_local = expected.metadata[LOCAL]
            actual_local = actual.metadata[LOCAL]
            @mismatching[idx] << "expected metadata[:#{LOCAL}] #{expected_local.inspect}, got #{actual_local.inspect}" unless expected_local.nil? || expected_local == actual_local
          end

          return false if @mismatching.any?

          true
        end

        def failure_message
          err = +@errors.join("\n")
          @mismatching.each do |idx, errors|
            err << "Message #{idx}: \n"
            errors.each do |e|
              err << "- #{e}\n"
            end
            err << "\n"
          end
          err
        end
      end

      class GWT
        def initialize(reactor_class, **partition_attrs)
          @reactor_class = reactor_class
          if inline_projector? && partition_attrs.any?
            raise ArgumentError, "#{reactor_class} is an inline projector: it takes no partition values"
          end
          # What Router registration would reject fails the spec too.
          reactor_class.validate! if reactor_class.respond_to?(:validate!)

          @partition_values = partition_attrs
          @given_messages = []
          @when_messages = []
          @asserted = false
        end

        # Accumulate history / context messages. These become +history.messages+
        # passed to the reactor's +handle_batch+.
        #
        # @param klass_or_instance [Class, Sourced::Message]
        # @param payload [Hash]
        # @return [self]
        def given(klass_or_instance = nil, **payload)
          raise 'test case already asserted' if @asserted

          @given_messages << build_message(klass_or_instance, **payload)
          self
        end

        alias_method :and, :given

        # The history so far: {#given} messages and the state events {#at} appended.
        #
        # @return [Array<Sourced::Message>] a frozen copy
        def history = @given_messages.dup.freeze

        AT_TRIGGER = 'at'

        # Position a machine at a state: append to the history the state event
        # a transition there would append, from the configuration the history
        # so far ({#given} and earlier +at+ messages) leaves, with +trigger+
        # {AT_TRIGGER}. Setup, like {#given}: no entry actions, timers or
        # eventless steps run. Chain several to position parallel regions.
        #
        # @example
        #   with_reactor(Order, order_id: 'o1')
        #     .at(Order::PaymentMachine::Authorizing)
        #     .at('placed.shipping.shipped')
        #     .when(Order::PaymentMachine::Capture, order_id: 'o1')
        #
        # @param target [Class<Sourced::Machine::State>, String] a state, or
        #   the path of one of its placements, for a part placed more than once
        # @param attrs [Hash] the state's payload, beyond the partition keys
        # @return [self]
        # @raise [ArgumentError] on a reactor that isn't a machine, after {#when},
        #   or for a state that isn't placed (or is placed more than once) in it
        def at(target, **attrs)
          raise 'test case already asserted' if @asserted
          raise ArgumentError, "#{@reactor_class} isn't a Sourced::Machine: at positions machines" unless machine?
          raise ArgumentError, "#{@reactor_class}: at positions the machine before when, not after" if @when_messages.any?

          instance = @reactor_class.new(@partition_values)
          instance.evolve(@given_messages)
          @given_messages.concat(instance.__move_to(placement(target), trigger: AT_TRIGGER, attrs:))
          self
        end

        # The batch of new messages to process via +handle_batch+. Can be
        # called multiple times to supply several messages.
        #
        # Not for projectors or inline projectors: they consume events that already
        # exist, so the events they process go to {#given}, and there is
        # nothing to dispatch. See {#run_handle_batch}.
        #
        # @param klass_or_instance [Class, Sourced::Message]
        # @param payload [Hash]
        # @return [self]
        # @raise [ArgumentError] on a projector or inline projector
        def when(klass_or_instance = nil, **payload)
          raise 'test case already asserted' if @asserted
          if projector? || inline_projector?
            raise ArgumentError,
                  "#{@reactor_class} is #{inline_projector? ? 'an inline projector' : 'a projector'}: " \
                  'it consumes events that already exist, ' \
                  'so pass them to `given` and assert with `then`/`then!`'
          end

          @when_messages << build_message(klass_or_instance, **payload)
          self
        end

        # Assert expected outcomes.
        #
        #   - Pass message class + payload pairs (or instances) to assert
        #     produced messages.
        #   - Pass +[]+ or +NONE+ to assert no messages.
        #   - Pass an Exception class (+ optional message) to assert the
        #     reactor raised.
        #   - Pass a block to receive a {RunResult} for custom assertions.
        #
        # @return [self]
        def then(*expected, **payload, &block)
          run_then(false, *expected, **payload, &block)
        end

        # Like #then, but runs Sync / AfterSync actions before computing
        # the result yielded to the block (or before extracting messages).
        def then!(*expected, **payload, &block)
          run_then(true, *expected, **payload, &block)
        end

        private

        def build_message(klass_or_instance, **payload)
          if klass_or_instance.is_a?(Sourced::Message)
            klass_or_instance
          else
            klass_or_instance.new(payload: payload)
          end
        end

        def run_then(sync, *expected, **payload, &block)
          @asserted = true

          # Shorthand: .then(Class, key: val) → build message from class + payload
          if expected.size == 1 && expected[0].is_a?(Class) && !(expected[0] < ::Exception) && payload.any?
            expected = [MessageMatcher::Expected.build(expected[0], payload)]
          end

          # Exception expectation
          if expected.size >= 1 && exception_expectation?(expected[0])
            expect_exception(expected[0], expected[1])
            return self
          end

          if inline_projector? && !build_expected(*expected).empty?
            raise ArgumentError,
                  "#{@reactor_class} is an inline projector: it produces no messages, " \
                  'so assert its context with a `then` block'
          end

          pairs = run_handle_batch

          # With a block, the hooks run inside compute_context, on the instance
          # whose context the block receives, so their effects on it are
          # visible. Without one they run here, on the pipeline's own
          # instance. Either way they run once.
          run_hooks(pairs) if sync && !block_given?

          if block_given?
            block.call(RunResult.new(pairs: pairs, messages: extract_messages(pairs), context: compute_context(pairs, sync: sync)))
            return self
          end

          actual_messages = extract_messages(pairs)
          expected_msgs = build_expected(*expected)

          if expected_msgs.empty?
            unless actual_messages.empty?
              ::RSpec::Expectations.fail_with(
                "Expected no messages, but got #{actual_messages.size}: #{actual_messages.inspect}"
              )
            end
            return self
          end

          matcher = MessageMatcher.new(expected_msgs)
          unless matcher.matches?(actual_messages)
            ::RSpec::Expectations.fail_with(matcher.failure_message)
          end

          self
        end

        # Drive the reactor's +handle_batch+ the way the router does.
        #
        # A decider is given its history and decides on the batch, so
        # {#given} is the history and {#when} the batch. A projector has no
        # such split: in production every message it consumes arrives as the
        # batch, and its history — read unbounded — includes that batch. So
        # for a projector the {#given} messages are both, and its hooks see
        # them as +messages:+ exactly as they would in production.
        #
        # An inline projector has no +handle_batch+: it evolves the {#given}
        # messages and produces nothing, so evolve errors still surface here.
        def run_handle_batch
          if inline_projector?
            @reactor_class.new.evolve(@given_messages)
            return []
          end

          guard = Sourced::ConsistencyGuard.new(selector: Sourced::Selector::NONE, last_position: 0)
          history = Sourced::ReadResult.new(messages: @given_messages, guard: guard)
          @reactor_class.handle_batch(
            @partition_values,
            projector? ? @given_messages : @when_messages,
            history: history,
            replaying: false
          )
        end

        def projector?
          @reactor_class <= Sourced::Projector
        end

        def machine? = (@reactor_class <= Sourced::Machine) || false

        def placement(target)
          tree = @reactor_class.tree
          case target
          in String
            node = begin
              tree.node_at(target)
            rescue Sourced::Machine::UnresolvablePathError
              raise ArgumentError, "#{@reactor_class}: no state at #{target.inspect}"
            end
            raise ArgumentError, "#{@reactor_class}: #{target.inspect} is an initial position, not a state" if node.initial?

            node
          else
            handle = target.to_state_handle
            case tree.placements(handle)
            in [] then raise ArgumentError, "#{@reactor_class}: #{handle} isn't placed in it"
            in [node] then node
            in nodes
              raise ArgumentError,
                    "#{@reactor_class}: #{handle} is placed at #{nodes.map(&:path).join(', ')}; pass at the path of one"
            end
          end
        end

        # An inline projector has no +handle_batch+ to drive: the helper builds a
        # projection with +new+ and evolves the {#given} messages.
        def inline_projector?
          !@reactor_class.respond_to?(:handle_batch) && @reactor_class.method_defined?(:evolve)
        end

        # Run each pair's Sync / AfterSync actions as the runner runs them:
        # with the pair's appended messages, correlated the way the runner
        # correlates them.
        def run_hooks(pairs)
          pairs.each do |actions, source|
            appended = appended_in(actions, source)
            Array(actions).select { |a|
              a.is_a?(Sourced::Actions::Sync) || a.is_a?(Sourced::Actions::AfterSync)
            }.each { |a| a.call(appended) }
          end
        end

        # The messages a pair's Append actions would store, correlated.
        def appended_in(actions, source)
          Array(actions).select { |a| a.is_a?(Sourced::Actions::Append) }.flat_map do |a|
            Sourced::ActionRunner.correlate(a.deconstruct_keys(nil), source)
          end
        end

        # Build an instance and evolve it with all known messages so the
        # caller can assert on context regardless of reactor type. For reactors
        # whose +handle_batch+ evolves its own instance (Decider, Projector,
        # DurableWorkflow), this is an independent, predictable computation.
        # When +sync+ is true, also runs the reactor's Sync / AfterSync
        # blocks against this instance so their context mutations are visible,
        # handing them the messages the +pairs+ would have appended.
        def compute_context(pairs, sync: false)
          instance = inline_projector? ? @reactor_class.new : @reactor_class.new(@partition_values)
          return nil unless instance.respond_to?(:evolve) && instance.respond_to?(:context)

          messages = @given_messages + @when_messages
          instance.evolve(messages)
          run_sync_on(instance, messages, pairs.flat_map { |actions, source| appended_in(actions, source) }) if sync
          instance.context
        end

        # Invoke Sync / AfterSync blocks against +instance+. Per-block
        # kwarg signatures vary by reactor type (deciders expect +events:+,
        # projectors expect +replaying:+); we inspect each block's
        # parameters and pass only what it declares. +events:+ carries the
        # appended messages, correlated, as the runner would bind them.
        def run_sync_on(instance, messages, appended)
          all_args = { context: instance.context, messages: messages, events: appended, replaying: false }
          klass = instance.class
          blocks = []
          blocks.concat(klass.sync_blocks) if klass.respond_to?(:sync_blocks)
          blocks.concat(klass.after_sync_blocks) if klass.respond_to?(:after_sync_blocks)
          blocks.each do |block|
            wanted = block.parameters.select { |type, _| type == :keyreq || type == :key }.map(&:last)
            instance.instance_exec(**all_args.slice(*wanted), &block)
          end
        end

        def extract_messages(pairs)
          pairs.flat_map { |actions, _|
            Array(actions)
              .select { |a| a.respond_to?(:messages) }
              .flat_map(&:messages)
          }
        end

        def build_expected(*args)
          return [] if args == [[]] || args == [NONE]
          return [] if args.empty?

          args.map do |arg|
            case arg
            when Sourced::Message, MessageMatcher::Expected
              arg
            else
              raise ArgumentError, "unsupported expected message: #{arg.inspect}"
            end
          end
        end

        def exception_expectation?(arg)
          arg.is_a?(Class) && arg < ::Exception
        end

        def expect_exception(exception_class, message = nil)
          begin
            run_handle_batch
          rescue exception_class => e
            if message && e.message != message
              ::RSpec::Expectations.fail_with(
                "expected #{exception_class} with message #{message.inspect}, " \
                "but got #{e.message.inspect}"
              )
            end
            return
          end

          ::RSpec::Expectations.fail_with("expected #{exception_class} to be raised, but nothing was raised")
        end
      end
    end
  end
end
