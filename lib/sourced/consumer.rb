# frozen_string_literal: true

module Sourced
  # {ConsumerGroupMachine} defines the state machine that drives
  # the lifecycle of a consumer group (stopping, resuming, retrying, failing)
  # current status and context are stored by the Store.
  # Commands raise {Store::InvalidConsumerGroupTransitionError} where the status doesn't
  # accept them. Worker commands ({#retry}, {#fail}, {#recover}) come from
  # error handling and acks, and are ignored there. Used by {Store#updating_consumer_group}.
  class GroupUpdater
    attr_reader :group_id

    # @param group_id [String]
    # @param row [Hash] the group's row, its +error_context+ JSON-native (parsed) or nil
    # @param logger [Logger]
    # @param offset_id [Integer, nil] the claim being processed, which {#retry} records
    def initialize(group_id, row, logger, offset_id: nil)
      @group_id = group_id
      @logger = logger
      @offset_id = offset_id
      context = ConsumerGroupMachine.decode_context(row[:error_context] || {})
      @machine = ConsumerGroupMachine.at([row[:status]], context, group_id:)
      @columns = nil
    end

    # @return [String] the group's status: its machine's path
    def status = @machine.machine.paths.first

    # @return [Hash] the group's {ConsumerGroupMachine::Context}
    def error_context = @machine.context

    # The columns to write: the machine's status and encoded context, or none
    # when it didn't move. +retry_at+ is UTC, which {Store#claim_next}
    # compares as a string.
    # @return [Hash]
    def updates
      return {} unless @columns

      @columns.merge(
        status:,
        error_context: JSON.dump(ConsumerGroupMachine.encode_context(error_context)),
        retry_at: error_context[:retry_at]&.getutc&.iso8601,
        updated_at: Time.now.iso8601
      )
    end

    # @param message [String, nil] the operator's reason
    def stop(message: nil)
      move!(ConsumerGroupMachine::Stop, message:)
      @logger.error "Sourced: stopping consumer group #{group_id}"
    end

    # Resume a stopped or failed group, or a retrying one without waiting.
    def start
      move!(ConsumerGroupMachine::Start)
    end

    # Reset a stopped or failed group's discovery; the store rewinds its offsets.
    def reset
      move!(ConsumerGroupMachine::Reset)
      @columns[:discovery_position] = 0
    end

    # Try the group again at +time+, recording +exception+ and the claim that failed.
    # @param time [Time]
    # @param exception [Exception, nil]
    # @return [Boolean] whether the group's status accepted it
    def retry(time, exception: nil)
      move(ConsumerGroupMachine::Retry, retry_at: time, offset_id: @offset_id, **failure(exception)).tap do |moved|
        @logger.warn "Sourced: retrying consumer group #{group_id} at #{time}" if moved
      end
    end

    # @param exception [Exception, nil] recorded with its backtrace
    # @return [Boolean] whether the group's status accepted it
    def fail(exception: nil)
      move(ConsumerGroupMachine::Fail, **failure(exception), exception_backtrace: exception&.backtrace).tap do |moved|
        @logger.error "Sourced: failing consumer group #{group_id}. #{exception&.class}: #{exception&.message}" if moved
      end
    end

    # The claim at +offset_id+ was processed: a retrying group recovers when
    # its retry was for that claim, and starts counting retries again.
    # @param offset_id [Integer]
    def recover(offset_id:)
      return unless error_context[:offset_id] == offset_id

      @logger.info "Sourced: consumer group #{group_id} recovered"
      move(ConsumerGroupMachine::Recover)
    end

    private

    def failure(exception)
      exception ? { exception_class: exception.class.to_s, exception_message: exception.message } : {}
    end

    # An operator command: raise where the status doesn't accept it.
    def move!(command_class, **payload)
      command = command_for(command_class, payload)
      unless @machine.handles_command?(command)
        available = @machine.available_commands.to_a & ConsumerGroupMachine::OPERATOR_COMMANDS
        raise Store::InvalidConsumerGroupTransitionError.new(group_id, status, command_class, available)
      end

      decide(command)
    end

    # A worker command: ignored where the status doesn't accept it.
    # @return [Boolean] whether it moved the machine
    def move(command_class, **payload)
      command = command_for(command_class, payload)
      unless @machine.handles_command?(command)
        @logger.warn "Sourced: consumer group #{group_id} is #{status}, ignoring #{command_class.type}"
        return false
      end

      decide(command)
      true
    end

    def command_for(command_class, payload)
      command = command_class.new(payload: { group_id:, **payload })
      raise ArgumentError, "invalid #{command_class}: #{command.errors.inspect}" unless command.valid?

      command
    end

    def decide(command)
      @machine.decide(command)
      @columns ||= {}
    end
  end

  # Shared consumer configuration for reactors.
  # Extended (not included) onto reactor classes.
  module Consumer
    # Copy the partition schema into subclasses, which can redeclare it.
    #
    # @param subclass [Class] subclass being created
    # @return [void]
    def inherited(subclass)
      super
      subclass.partition_by(**@partition_schema.to_h.transform_keys(&:to_sym)) if @partition_schema
      subclass.start_from(@start_from) if @start_from
    end

    # @return [Plumb::HashClass] the partition keys and their types
    def partition_schema
      @partition_schema ||= Types::Hash
    end

    def partition_keys
      @partition_keys ||= partition_schema.to_h.keys.map(&:to_sym).freeze
    end

    # Declare the partition keys. Bare keys are +Types::String+; give a type
    # with a Hash (Strings or Integers, the values a store indexes):
    #
    #   partition_by :order_id, item_id: Types::UUID::V4
    #
    # Messages handled by the reactor are checked against it (see {PartitionSchema});
    # {.Command} and {.Event} declare the keys as references.
    #
    # @return [self]
    def partition_by(*keys, **typed)
      __check_no_messages_defined!(:partition_by)
      schema = keys.flatten.to_h { |key| [key.to_sym, Types::String] }
      typed.each do |key, type|
        raise ArgumentError, "#{self}: partition key #{key} is declared twice" if schema.key?(key.to_sym)
        unless Plumb::Composable === type || Class === type
          raise ArgumentError, "#{self}: partition key #{key} needs a Plumb type or a class, got #{type.inspect}"
        end

        type = Plumb::Composable.wrap(type)
        unless Sourced::Message::Types.referenceable?(type)
          raise ArgumentError, "#{self}: partition key #{key} is #{type.inspect}, but partition keys are Strings or Integers"
        end

        schema[key.to_sym] = type
      end
      @partition_keys = nil
      @partition_schema = Types::Hash[schema]
      self
    end

    # The consumer group id: the declared {.consumer_group}, or else the class
    # name, normalized by {Types::GroupId} (+CrossPost::Account+ =>
    # +cross_post.account+). Nil for an anonymous class with no declared group.
    def group_id
      @group_id ||= name && Types::GroupId.parse(name)
    end

    # The name the group is shown under: the class name, which locates the
    # reactor in code whatever its {.group_id}. Falls back to the group id for
    # an anonymous class.
    def group_label = name || group_id

    # Declare the consumer group id. Normalized by {Types::GroupId}, so
    # +'Shop::Orders'+ and +'shop.orders'+ declare the same group.
    #
    # @raise [ArgumentError] if +id+ can't be normalized into a group id
    def consumer_group(id)
      __check_no_messages_defined!(:consumer_group)
      result = Types::GroupId.resolve(id)
      raise ArgumentError, "#{self}: invalid consumer_group #{id.inspect}: #{result.errors}" unless result.valid?

      @group_id = result.value
    end

    # The prefix of the types {.Command} and {.Event} define. Defaults to
    # +group_id+ (+Shop::Orders+ => +shop.orders+); declare one to keep stored
    # types stable when the class or group is renamed.
    #
    # @param prefix [String, nil] the prefix to declare, or nil to read it
    # @return [String]
    def message_prefix(prefix = nil)
      if prefix
        __check_no_messages_defined!(:message_prefix)
        return @message_prefix = prefix.to_s
      end
      @message_prefix || Types::ModuleToMessageType.parse(group_id.to_s)
    end

    # Define a command typed +"<message_prefix>.<name>"+, with the partition
    # schema's attributes before the block's.
    #
    #   AddItem = Command(:add_item) do
    #     attribute :quantity, Integer
    #   end
    #
    # @return [Class<Sourced::Command>]
    def Command(name, &block) = __define_message(Sourced::Command, name, &block)

    # Define an event, as {.Command} does.
    # @return [Class<Sourced::Event>]
    def Event(name, &block) = __define_message(Sourced::Event, name, &block)

    # Declare this reactor as the exclusive owner of its handled message types:
    # the router validates that no other reactor handles the same types. This is
    # a routing concern only — it does not delete messages. Deletion happens
    # solely when an action carries +delete: true+.
    #
    # Declaring +exclusive+ also lets a reactor omit +partition_by+ to become an
    # id-partitioned queue (one partition per message). Reactors that delete
    # their handled messages should be exclusive so no other reactor is starved.
    #
    # @param value [Boolean]
    # @return [void]
    def exclusive(value = true)
      @exclusive = value
    end

    # @return [Boolean] whether this reactor exclusively owns its message types
    def exclusive?
      @exclusive ||= false
    end

    # Declare where the reactor's consumer group starts when it's first
    # registered, or read it (+:beginning+ by default):
    #
    #   start_from :now                    # the log's end: only messages appended later
    #   start_from Time.utc(2027, 1, 1)    # the first message created at or after it
    #   start_from position: 120_394       # after a log position
    #   start_from -> { Time.now - 3600 }  # called once, when the group is created
    #
    # It applies once: the store fixes the group's start position when it
    # creates the group, and ignores the setting after that (see
    # Store#register_consumer_group). Only claims start there: a reactor's
    # history reads are unbounded, so a Decider starting +:now+ still decides
    # with its partition's full history.
    #
    # @param value [Symbol, Time, Hash, #call, nil] nil to read it
    # @param position [Integer] a log position, for +start_from position: n+
    # @return [Symbol, Time, Hash, #call]
    # @raise [ArgumentError] for a value that names no start (see {Types::StartFrom})
    def start_from(value = nil, **position)
      raise ArgumentError, "#{self}: start_from takes a value or position:, not both" if value && position.any?

      value = position unless position.empty?
      return @start_from || :beginning if value.nil?

      result = Types::StartFrom.resolve(value)
      raise ArgumentError, "#{self}: invalid start_from #{value.inspect}: #{result.errors}" unless result.valid?

      @start_from = result.value
    end

    # The history the Router reads for a claimed partition, bound to it.
    # {Selector::NONE} by default; overridden by Sourced::Evolve.
    #
    # @return [Selector]
    def history_selector
      Selector::NONE
    end

    # {Sourced.load} protocol: each partition key's value (nil when missing).
    def partition_of(values) = Sourced.partition_keys_of(self).to_h { |key| [key, values[key]] }

    # {Sourced.load} protocol: {#history_selector} bound to +partition+.
    def history_for(partition) = history_selector.bind(**partition)

    # {Sourced.load} protocol: an instance for the partition.
    def for_partition(values) = new(values)

    # What the Router claims and wakes the reactor for: +handled_messages+ by
    # the partition keys, or by message id when it declares none (exclusive
    # reactors only).
    #
    # @return [Selector]
    def claim_selector
      selector = Selector[*handled_messages]
      partition_keys.empty? ? selector.by_message_id : selector.by(*partition_keys)
    end

    # Run {PartitionSchema.check!}. The Router calls it when the reactor is added.
    #
    # @raise [DefinitionError]
    # @return [void]
    def validate!
      PartitionSchema.check!(self)
    end

    # Called by {Router#stop_consumer_group} after the group is marked as stopped.
    # Override in reactor classes to run cleanup logic on stop.
    #
    # @param message [String, nil] optional reason for stopping
    # @return [void]
    def on_stop(message = nil)
      # no-op by default
    end

    # Called by {Router#reset_consumer_group} after the group's offsets are cleared.
    # Override in reactor classes to run cleanup logic on reset
    # (e.g. clearing caches or projections).
    #
    # @return [void]
    def on_reset
      # no-op by default
    end

    # Called by {Router#start_consumer_group} after the group is marked as active.
    # Override in reactor classes to run setup logic on start.
    #
    # @return [void]
    def on_start
      # no-op by default
    end

    # Iterate messages collecting [actions, message] pairs.
    # On mid-batch failure, raises PartialBatchError with pairs collected so far.
    # If the first message fails, re-raises the original error.
    def each_with_partial_ack(messages)
      results = []
      messages.each do |msg|
        pair = yield(msg)
        results << pair if pair
      rescue StandardError => e
        raise e if results.empty?
        raise Sourced::PartialBatchError.new(results, msg, e)
      end
      results
    end

    private def __define_message(base, name, &block)
      prefix = message_prefix
      raise ArgumentError, "#{self}: defining #{name} needs a group_id, or declare message_prefix" if prefix.empty?

      schema = partition_schema
      @__messages_defined = true
      base.define("#{prefix}.#{name}") do
        schema.to_h.each { |key, key_type| reference key.to_sym, key_type }
        class_exec(&block) if block
      end
    end

    # Messages take the schema and prefix when they're defined.
    private def __check_no_messages_defined!(what)
      raise ArgumentError, "#{self}: declare #{what} before defining messages with Command or Event" if @__messages_defined
    end
  end
end
