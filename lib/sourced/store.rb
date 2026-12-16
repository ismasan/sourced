# frozen_string_literal: true

require 'json'
require 'digest'
require 'set'
require 'sourced/inline_notifier'
require 'sourced/installer'
require 'sourced/store/message_codec'
require 'sourced/store/busy_handler'

module Sourced
  # Wraps a Message with a storage position. Delegates all message methods.
  class PositionedMessage < SimpleDelegator
    attr_reader :position

    # @param message [Sourced::Message] the wrapped message instance
    # @param position [Integer] global log position
    def initialize(message, position)
      super(message)
      @position = position
    end

    def class = __getobj__.class
    def is_a?(klass) = __getobj__.is_a?(klass) || super
    def kind_of?(klass) = is_a?(klass)
    def instance_of?(klass) = __getobj__.instance_of?(klass)

    # Unwrap to the underlying {Sourced::Message}. Part of the +to_message+
    # contract honoured by {Sourced::Message.===} so that +case/when+ works
    # transparently across wrapped and unwrapped messages.
    def to_message = __getobj__
  end

  # Returned by {Store#claim_next} with everything needed to process and ack a partition.
  # +retrying+ is true for the claim of the partition whose failure its retrying
  # group is waiting on: processing it recovers the group (see {GroupUpdater#recover}).
  # +offset_version+ is the offset's version as claimed: {Store#ack} and
  # {Store#release} take it, and do nothing once the offset has been claimed
  # again or reset.
  ClaimResult = Data.define(:offset_id, :offset_version, :key_pair_ids, :partition_key, :partition_value, :messages, :replaying, :guard, :retrying) do
    def initialize(retrying: false, offset_version: 0, **) = super
  end

  # Returned by {Store#read} with messages and a consistency guard.
  # Supports array destructuring via #to_ary for backwards compatibility:
  #   messages, guard = store.read(selector)
  # and is its messages as an Array (#to_a).
  ReadResult = Data.define(:messages, :guard) do
    def to_ary = [messages, guard]
    def to_a = messages

    # A copy of this result without +excluded+, matched by log position.
    #
    # {Store#read} is unbounded, so a reactor's history includes the messages
    # it has just claimed. Reactors that evolve the claimed batch themselves
    # subtract it first, so each message is applied to state exactly once.
    # The guard is carried over unchanged: it reflects the full read.
    #
    # @param excluded [Array<PositionedMessage, Sourced::Message>]
    # @return [ReadResult]
    def excluding(excluded)
      positions = excluded.filter_map { |m| m.position if m.respond_to?(:position) }.to_set
      return self if positions.empty?

      ReadResult.new(
        messages: messages.reject { |m| m.respond_to?(:position) && positions.include?(m.position) },
        guard: guard
      )
    end
  end

  ReadAllResult = Data.define(:messages, :last_position, :fetcher) do
    include Enumerable

    def to_ary = [messages, last_position]

    # Iterates messages in the current page.
    def each(&block) = messages.each(&block)

    # Returns an Enumerator that lazily paginates through all messages,
    # fetching subsequent pages as needed.
    def to_enum
      Enumerator.new do |y|
        result = self
        loop do
          break if result.messages.empty?

          result.messages.each { |m| y << m }
          result = result.fetcher.call(result.messages.last.position)
        end
      end
    end
  end

  Stats = Data.define(:max_position, :groups)

  OffsetsResult = Data.define(:offsets, :total_count, :fetcher) do
    include Enumerable

    def to_ary = [offsets, total_count]

    # Iterates offsets in the current page.
    def each(&block) = offsets.each(&block)

    # Returns an Enumerator that lazily paginates through all offsets,
    # fetching subsequent pages as needed.
    def to_enum
      Enumerator.new do |y|
        result = self
        loop do
          break if result.offsets.empty?

          result.offsets.each { |o| y << o }
          result = result.fetcher.call(result.offsets.last[:id] + 1)
        end
      end
    end
  end

  # SQLite-backed store for Sourced's flat, globally-ordered message log.
  # Provides message storage with automatic key-pair indexing,
  # consumer group management, and partition-based offset tracking
  # for parallel background processing.
  class Store
    # Consumer group statuses: {ConsumerGroupMachine}'s states.
    ACTIVE = 'active'
    RETRYING = 'retrying'
    STOPPED = 'stopped'
    FAILED = 'failed'
    # Groups {#claim_next} claims from.
    CLAIMABLE = [ACTIVE, RETRYING].freeze
    DISCOVERY_BATCH_SIZE = 100
    # Partitions one claim_next tries past false positives (marks with
    # nothing pending) before giving up until the next one.
    EMPTY_CLAIMS_LIMIT = 100
    # Log positions each #maintain checks for unmarked pending work, per group.
    SWEEP_POSITIONS = 5_000
    # When a message was created, as an instant: the expression the
    # created_at index is on, which queries must use as written to use it.
    CREATED_AT_INSTANT = "unixepoch(created_at, 'subsec')"
    # A message row's columns, in the order #deserialize_values takes them.
    MESSAGE_COLUMNS = 'm.position, m.message_id, m.message_type, m.causation_id, m.correlation_id, ' \
                      'm.payload, m.metadata, m.tags, m.created_at'
    # Distinct statements a store prepares (see #statement); past it, the
    # rest run unprepared.
    STATEMENTS_LIMIT = 500

    # SQL registered with the database as a named prepared statement: Sequel's
    # SQLite adapter prepares its +prepared_sql+ once per connection, logging
    # it with each execution.
    PreparedSQL = Data.define(:prepared_sql) do
      def log_sql = true
    end
    private_constant :PreparedSQL

    # How a group's pending messages are found: the types it claims and its
    # partition keys, both sorted. +digest+ identifies the rule on the group's
    # row (+claim_digest+): claims and recomputes run only under the rule the
    # group's row has (see {#reclaim_consumer_groups}).
    ClaimRule = Data.define(:types, :partition_by, :digest) do
      def self.for(types, partition_by)
        types = types.to_a.sort.freeze
        partition_by = partition_by.sort.freeze
        new(types:, partition_by:, digest: Digest::SHA256.hexdigest(JSON.dump([types, partition_by]))[0, 32])
      end
    end

    # @return [Sequel::SQLite::Database]
    attr_reader :db

    # @return [Logger]
    attr_reader :logger

    # @return [Sourced::Installer]
    attr_reader :installer

    # The notifier this store announces appends through.
    # @return [#notify_new_messages, #notify_reactor_resumed, #subscribe, #start, #stop]
    attr_reader :notifier

    # This store's serializer: by default the one shared with every other store in
    # the process. Assignable, so a store can be given one scoped to its own message registry.
    # @return [MessageCodec]
    attr_accessor :message_codec

    # @param db [Sequel::SQLite::Database] a Sequel SQLite connection
    # @param notifier [#notify_new_messages, #notify_reactor_resumed] notifier for
    #   dispatch signals (default: an in-process {InlineNotifier})
    # @param logger [Logger]
    # @param prefix [String] table name prefix (default 'sourced')
    # @param install_tables [Boolean] whether {#install!} creates the tables (see
    #   {#install_tables?}). Sourced's store component passes false by default:
    #   apps install them with a migration
    # @param message_codec [MessageCodec] serializer for messages (default: the
    #   process-wide {MessageCodec.default}). Sourced's store component passes
    #   +store.codec+'s value
    def initialize(db, notifier: InlineNotifier.new, logger: NULL_LOGGER, prefix: 'sourced', install_tables: true,
                   message_codec: MessageCodec.default)
      @db = db
      @notifier = notifier
      @logger = logger
      @install_tables = install_tables
      @message_codec = message_codec
      Sequel.extension(:fiber_concurrency)

      @prefix = prefix
      @installer = Installer.new(db, logger: @logger, prefix: prefix)

      # Source table name symbols from the installer
      @messages_table          = @installer.messages_table
      @key_pairs_table         = @installer.key_pairs_table
      @message_key_pairs_table = @installer.message_key_pairs_table
      @scheduled_messages_table = @installer.scheduled_messages_table
      @consumer_groups_table   = @installer.consumer_groups_table
      @offsets_table           = @installer.offsets_table
      @offset_key_pairs_table  = @installer.offset_key_pairs_table
      @workers_table           = @installer.workers_table
      @snapshots_table         = @installer.snapshots_table

      # Snapshotting groups' codecs, by group id (see #register_consumer_group).
      @snapshot_codecs = {}.freeze

      # Cache of registered consumer groups for eager offset creation in append.
      # Populated by register_consumer_group.
      # { group_id => { cg_id: Integer, partition_by: Array<String> | nil } }
      @registered_groups = {}

      # How each group's pending messages are found: { group_id => ClaimRule },
      # from register_consumer_group and claim_next (see #next_position_after).
      @pending_rules = {}

      # Groups claim_next found registered with another rule, logged once each.
      @foreign_rule_groups = Set.new

      # Where #sweep_pending continues, per group: the last position it checked.
      @sweep_positions = {}

      # How each message type should be indexed, derived from its consuming
      # group's partitioning. { type_string => :id }. Types absent here default
      # to :payload. Populated by register_consumer_group.
      @type_index_basis = {}

      # Prepared statements' names, by SQL (see #prepare) and by key (see
      # #static_statement), read and written under @statements_lock: fibers
      # and threads share a store.
      @statements = {}
      @static_statements = {}
      @statements_lock = Mutex.new
    end

    # @return [String]
    def inspect
      db_desc =
        begin
          db.opts[:database] || db.url || db.adapter_scheme
        rescue StandardError
          db.class.name
        end
      format(
        '#<%s db=%s prefix=%p installed=%s>',
        self.class.name,
        db_desc,
        @prefix,
        installed?
      )
    end

    # Whether all required tables exist.
    # @return [Boolean]
    def installed?
      installer.installed?
    end

    # Raised when Sourced boots on a database without the tables (see Config)
    NotInstalledError = Class.new(Sourced::Error)

    # Raised by the consumer group lifecycle methods (stop, start, reset,
    # updating) for a group id that isn't registered with this store
    class UnknownConsumerGroupError < Sourced::Error
      def initialize(group_id, known)
        known_list = known.empty? ? 'none are registered' : "registered groups: #{known.sort.join(', ')}"
        super("No consumer group #{group_id.inspect} in this store (#{known_list}). " \
              'Groups are registered with Store#register_consumer_group, which Sourced does for each reactor when it starts')
      end
    end

    # Raised by the consumer group lifecycle methods (stop, start, reset) for
    # a group whose status doesn't accept the change (see {ConsumerGroupMachine}).
    # Nothing is written.
    class InvalidConsumerGroupTransitionError < Sourced::Error
      attr_reader :group_id, :status, :command, :available

      # @param available [Array<Class>] the operator commands the status accepts
      def initialize(group_id, status, command, available)
        @group_id = group_id
        @status = status
        @command = command
        @available = available
        accepts = available.empty? ? 'nothing' : available.map { |klass| command_name(klass) }.sort.join(', ')
        super("Can't #{command_name(command)} consumer group #{group_id}: it's #{status}. It accepts: #{accepts}")
      end

      private

      def command_name(klass) = klass.type.split('.').last
    end

    # Whether {#install!} creates the tables. True for a store built directly;
    # Sourced's +store+ component sets it from +store.install_tables+, false by
    # default, so booting doesn't create tables: apps install them with a
    # migration (see {#copy_migration_to}), and the store expects them there.
    def install_tables? = @install_tables

    # Create all required tables and indexes, and set the database to WAL, unless
    # {#install_tables?} is off. Idempotent. For scripts and specs: apps install
    # them with a migration (see {#copy_migration_to}), which does the same.
    # To use the store afterwards, compile its serializer: +message_codec.compile!+
    # (Sourced does it when it boots).
    # @return [Boolean] whether it installed
    def install!
      return false unless install_tables?

      installer.install
      true
    end

    # Refresh SQLite planner statistics (sqlite_stat1) where they're missing or
    # stale: `PRAGMA optimize` analyzes the tables never analyzed, and those whose
    # row counts changed by a large factor since, with a bounded row sample
    # (0x10002: every table, not just those this connection queried). A no-op
    # when little changed, so {StaleClaimReaper} runs it every tick.
    #
    # Claims and pending-work recomputes don't depend on statistics (see
    # {#pending_messages_sql}); other reads, ex. history and guards, are planned
    # by SQLite from them.
    #
    # @return [void]
    def optimize!
      db.run('PRAGMA optimize=0x10002')
    end

    # Drop all tables. Test-only guard.
    # @return [void]
    def uninstall
      installer.uninstall
    end

    # Render the migration to a file for use with the host app's Sequel::Migrator.
    # @see Installer#copy_migration_to
    def copy_migration_to(dir = nil, &block)
      installer.copy_migration_to(dir, &block)
    end

    # Run a block inside a store transaction. Callers (e.g. the Router grouping
    # an append + ack + delete) use this instead of reaching into the underlying
    # +db+, so the store stays the sole owner of database access.
    #
    # The transaction is +IMMEDIATE+: every write path in the store reads before
    # it writes, and under WAL a DEFERRED begin would pin a read snapshot and
    # then raise SQLITE_BUSY_SNAPSHOT if another connection commits before the
    # write. Taking the write lock up front makes concurrent writers wait (via
    # busy_timeout) instead. Nested calls become SAVEPOINTs, so this outer mode
    # governs the actual BEGIN.
    #
    # @yield executed within the transaction
    # @return the block's return value
    def transaction(&block)
      db.transaction(mode: :immediate, &block)
    end

    # Append messages to the store. Extracts and indexes key-value pairs
    # from each message's payload automatically.
    #
    # When a guard is provided, checks for conflicting messages before
    # inserting (optimistic concurrency).
    #
    # @param messages [Sourced::Message, Array<Sourced::Message>] one or more messages to append
    # @param guard [ConsistencyGuard, nil] optional guard for conflict detection
    # @param index_by [Symbol, nil] override for which message attributes to index as
    #   key_pairs: +:payload+ indexes the payload's references and tags; +:id+ indexes the message id.
    #   When nil (default), the basis is resolved per message from its consuming group
    #   (see {#register_consumer_group}) — id-partitioned types index by id, all else
    #   by payload — so every append path indexes consistently.
    # @return [Integer, nil] the last assigned position, or nil when nothing was
    #   appended to the log (no messages, or every message was future-dated and
    #   scheduled instead)
    # @raise [Sourced::ConcurrentAppendError] if conflicting messages found after guard position
    def append(messages, guard: nil, index_by: nil)
      messages = Array(messages)
      return nil if messages.empty?

      now = Time.now
      # Messages dated in the future are deferred to the scheduled_messages table
      # and promoted into the log when due (see {#update_schedule!}); the rest are
      # appended immediately. This makes #append the single write path — a
      # future-dated message (e.g. built with Message#at) is transparently
      # scheduled rather than appended for immediate consumption.
      to_schedule, to_append = messages.partition { |msg| msg.created_at > now }

      # Raises TagConflictError before touching the database (for scheduled
      # messages too, rather than on promotion).
      to_schedule.each(&:extracted_keys)
      indexed_keys = to_append.map { |msg| effective_keys(msg, index_by) }

      last_position = nil
      positions = []
      # The appended messages' key pair ids, by [name, value].
      kp_id_cache = {}

      # #transaction is IMMEDIATE: this reads (the guard conflict check) before
      # it writes (the inserts), which under WAL would otherwise risk
      # SQLITE_BUSY_SNAPSHOT (see #transaction).
      transaction do
        # Schedule + append commit atomically: a guard conflict below rolls back
        # the scheduled inserts too.
        schedule_messages(to_schedule) if to_schedule.any?

        unless to_append.empty?
          if guard && check_conflicts(guard)
            raise Sourced::ConcurrentAppendError, "Conflicting messages found after position #{guard.last_position}"
          end

          to_append.each_with_index do |msg, i|
            # The codec turns native Ruby values (Dates, Times, Symbols, …) into
            # JSON-native ones. Payload, metadata and tags are stored as JSON; the
            # rest of the envelope goes into columns.
            encoded = message_codec.encode(msg)
            payload_json = encoded['payload'] ? JSON.dump(encoded['payload']) : '{}'
            metadata_json = encoded['metadata'].empty? ? nil : JSON.dump(encoded['metadata'])
            tags_json = encoded['tags'].empty? ? nil : JSON.dump(encoded['tags'])

            # insert returns last_insert_rowid on SQLite — no need for a separate SELECT
            last_position = insert_row(static_statement(:insert_message) { <<~SQL }, {
              INSERT INTO #{@messages_table}
                (message_id, message_type, causation_id, correlation_id, payload, metadata, tags, created_at)
              VALUES (:message_id, :message_type, :causation_id, :correlation_id, :payload, :metadata, :tags, :created_at)
            SQL
              message_id: msg.id,
              message_type: msg.type,
              causation_id: msg.causation_id,
              correlation_id: msg.correlation_id,
              payload: payload_json,
              metadata: metadata_json,
              tags: tags_json,
              created_at: msg.created_at.iso8601(6)
            })
            positions << last_position

            indexed_keys[i].each do |name, value|
              kp_id = kp_id_cache[[name, value]] ||= key_pair_id(name, value)
              update_rows(static_statement(:insert_message_key_pair) { <<~SQL }, position: last_position, key_pair_id: kp_id)
                INSERT INTO #{@message_key_pairs_table} (message_position, key_pair_id) VALUES (:position, :key_pair_id)
              SQL
            end
          end

          # Only immediate messages create and mark offsets; scheduled ones do
          # when promoted (re-appended) by #update_schedule!.
          ensure_offsets_for_registered_groups(to_append.map(&:type), indexed_keys, positions, kp_id_cache)
        end

        # Announce once the messages are visible: after the *outermost*
        # transaction commits, which may be a caller's (the router appends
        # inside its claim/ack transaction). Announcing earlier would let a
        # listener poll before the rows exist, and a notifier that does IO
        # (a cross-process pubsub) would yield the fiber while this
        # connection still holds SQLite's write lock — other fibers then
        # block the thread in the busy handler waiting for a commit that
        # cannot happen until they yield. Nothing is announced on rollback.
        # Scheduled messages are announced when promoted, not now.
        if to_append.any?
          types = to_append.map(&:type).uniq
          db.after_commit { notifier.notify_new_messages(types) }
        end
      end

      last_position
    end

    # Persist future-dated messages for later promotion into the main log.
    # Each message's own +created_at+ is its availability time. Private: this is
    # an implementation detail of {#append} (which partitions future-dated
    # messages here) and always runs inside {#append}'s transaction.
    #
    # @param messages [Array<Sourced::Message>] future-dated messages to defer
    # @return [void]
    private def schedule_messages(messages)
      now = Time.now
      rows = messages.map do |message|
        # This table keeps the whole message as one document.
        data = message_codec.encode(message.with_metadata(scheduled_at: now.iso8601))
        {
          created_at: now.iso8601,
          available_at: message.created_at.iso8601,
          message: JSON.dump(data)
        }
      end

      db[@scheduled_messages_table].multi_insert(rows)
    end

    # Promote due scheduled messages into the main log.
    #
    # Appended messages are re-inserted through {#append} so they are indexed,
    # assigned fresh positions, and announced through the store notifier.
    #
    # @return [Integer] number of scheduled messages promoted
    def update_schedule!
      now = Time.now

      # #transaction is IMMEDIATE: reads due rows, then writes them into the log
      # via #append — a read-then-write transaction that would otherwise risk
      # BUSY_SNAPSHOT under WAL (see #transaction). The nested #append
      # transaction is a SAVEPOINT, so this outer mode governs the actual BEGIN.
      transaction do
        rows = db[@scheduled_messages_table]
          .where { available_at <= now.iso8601 }
          .order(:id)
          .limit(100)
          .all

        return 0 if rows.empty?

        messages = rows.map do |row|
          data = JSON.parse(row[:message])
          # Promotion re-dates the message to now, in the wire form the codec decodes.
          data['created_at'] = now.iso8601(6)
          message_codec.decode(data)
        end

        append(messages)

        row_ids = rows.map { |row| row[:id] }
        db[@scheduled_messages_table].where(id: row_ids).delete

        rows.size
      end
    end

    # Paginate the global event log in position order.
    #
    # @example First page
    #   messages = store.read_all(limit: 20)
    #
    # @example Next page (using the last position from the previous page)
    #   messages = store.read_all(from_position: 20, limit: 20)
    #
    # @example Only what a selector selects
    #   messages = store.read_all(Selector[DeviceRegistered].by(:device_id).bind(device_id: 'd1'), limit: 20)
    #
    # @param selector [Selector, nil] default: everything
    # @param from_position [Integer] return messages from this position, inclusive (default 0)
    # @param limit [Integer] max number of messages to return (default 50)
    # @param order [:asc, :desc]
    # @return [ReadAllResult] messages and last global position
    # @raise [Selector::UnboundKeyError] for a selector with unbound keys
    def read_all(selector = nil, from_position: nil, limit: 50, order: :asc)
      desc = order == :desc

      if selector
        selector.bound!
        after = !desc && from_position ? from_position - 1 : nil
        through = desc ? from_position : nil
        messages = select_messages(selector, after:, through:, limit:, order:)
      else
        ds = db[@messages_table]
        ds = desc ? ds.where { position <= from_position } : ds.where { position >= from_position } if from_position
        messages = ds.order(desc ? Sequel.desc(:position) : :position).limit(limit).map { |row| deserialize(row) }
      end

      fetcher = ->(pos) { read_all(selector, from_position: desc ? pos - 1 : pos + 1, limit:, order:) }
      ReadAllResult.new(messages:, last_position: latest_position, fetcher:)
    end

    # The messages +selector+ selects, in position order, and a guard over it
    # at the last message read (or +after_position+), so its conflict check
    # matches exactly what this read matched.
    #
    # @example Using the guard for optimistic concurrency on append
    #   selector = Selector[DeviceRegistered, DeviceBound].by(:device_id).bind(device_id: 'dev-1')
    #   result = store.read(selector)
    #   # ... build new events from result.messages ...
    #   store.append(new_events, guard: result.guard)
    #   # Raises Sourced::ConcurrentAppendError if conflicting writes occurred
    #
    # @param selector [Selector]
    # @param after_position [Integer, nil] exclusive
    # @param limit [Integer, nil]
    # @return [ReadResult]
    # @raise [Selector::UnboundKeyError] for a selector with unbound keys
    def read(selector, after_position: nil, limit: nil)
      selector.bound!
      messages = select_messages(selector, after: after_position, limit:)
      last_position = messages.empty? ? (after_position || 0) : messages.last.position
      ReadResult.new(messages:, guard: ConsistencyGuard.new(selector:, last_position:))
    end

    # The SQL {#read} runs for +selector+ (ex. for +EXPLAIN QUERY PLAN+), with
    # the key pair ids that exist now inlined as literals.
    #
    # @return [String, nil] nil when the read runs no query
    # @raise [Selector::UnboundKeyError] for a selector with unbound keys
    def read_sql(selector, after_position: nil, limit: nil)
      binds = {}
      sql = messages_sql(selector.bound!, binds, after: after_position, limit:)
      sql && inline_binds(sql, binds)
    end

    # Register a consumer group. Idempotent.
    # With a claim +selector+ (see {#claim_next}), {#append} creates offsets
    # eagerly for its partition keys from messages of its types, and an
    # id-partitioned group's types are indexed by message id.
    #
    # @param group_id [String] unique identifier for the consumer group
    # @param selector [Selector, nil]
    # @param label [String, nil] the name the group is shown under (its reactor's
    #   class name). Updated on every registration, so it follows a renamed class.
    # @param exclusive [Boolean] when true, the group exclusively owns its message
    #   types and uses queue (delete-on-ack) semantics
    # @param snapshot [#version, #type, nil] how the group snapshots its
    #   partitions (a {Sourced::Snapshots::Config}), if it does: its type's
    #   codec pair is compiled now, so {#read_snapshot} / {#write_snapshot} only
    #   look it up
    # @param start_from [Symbol, Time, Hash, #call] where a new group starts
    #   (see {#start_position_of}): a {Types::StartFrom}. Resolved once,
    #   when the group's row is created, into its +start_position+:
    #   offsets start there and {#reset_consumer_group} rewinds there. Ignored
    #   for a group that exists.
    # @return [void]
    # @raise [ArgumentError] for a selector that can't be claimed (see {#claim_next}),
    #   or a +start_from+ that names no position
    # @raise [Plumb::TypeError] for a snapshot type the codec can't encode
    def register_consumer_group(group_id, selector = nil, label: nil, exclusive: false, snapshot: nil,
                                start_from: :beginning)
      register_snapshots(group_id, snapshot) if snapshot
      partition_by_sorted = selector && !selector.none? ? claim_keys(selector) : nil
      partition_by_json = partition_by_sorted ? JSON.dump(partition_by_sorted) : nil
      rule = partition_by_sorted && ClaimRule.for(selector.type_names, partition_by_sorted)
      claim_types = rule && JSON.dump(rule.types)
      start_point = new_group_start_point(group_id, start_from)
      now = Time.now.iso8601
      db.transaction(mode: :immediate) do
        previous = db[@consumer_groups_table].where(group_id: group_id).select(:id, :claim_digest).first
        # Read in this write transaction, so no append lands between the
        # position read and the row that records it. An existing row keeps its own.
        start_position = previous ? 0 : start_position_of(start_point || :beginning)
        db.run(<<~SQL)
          INSERT INTO #{@consumer_groups_table} (group_id, label, status, partition_by, claim_digest, claim_types, start_position, discovery_position, created_at, updated_at)
          VALUES (#{db.literal(group_id)}, #{db.literal(label)}, '#{ACTIVE}', #{db.literal(partition_by_json)}, #{db.literal(rule&.digest)}, #{db.literal(claim_types)}, #{db.literal(start_position)}, #{db.literal(start_position)}, #{db.literal(now)}, #{db.literal(now)})
          ON CONFLICT(group_id) DO UPDATE SET label = #{db.literal(label)}, partition_by = #{db.literal(partition_by_json)},
            claim_types = CASE WHEN claim_digest IS NULL THEN #{db.literal(claim_types)} ELSE claim_types END,
            claim_digest = COALESCE(claim_digest, #{db.literal(rule&.digest)}), updated_at = #{db.literal(now)}
        SQL
        # A rule for a group that had none (an upgraded database): mark what's
        # pending under it.
        mark_pending_under(previous[:id], rule) if rule && previous && previous[:claim_digest].nil?
      end

      # id-partitioned groups (reserved "__id" key) must have their message types
      # indexed by id so they are claimable regardless of which code path appends
      # them (append, handle!, workflows, scheduled-message promotion).
      id_partitioned = partition_by_sorted ? selector.id_partitioned? : false
      selector.types.each { |t| @type_index_basis[t.type] = :id } if id_partitioned

      # Cache for hot-path use in append
      cg = db[@consumer_groups_table].where(group_id: group_id).first
      @registered_groups[group_id] = {
        cg_id: cg[:id], partition_by: partition_by_sorted, exclusive: exclusive, id_partitioned:,
        types: selector ? selector.type_names.to_set.freeze : Set.new.freeze, rule:
      }
      @pending_rules[group_id] = rule if rule
    end

    # Whether the consumer group exists and workers claim it: it's active or
    # retrying ({CLAIMABLE}).
    #
    # @param group_id [String, #group_id] identifier or object responding to +#group_id+
    # @return [Boolean]
    def consumer_group_active?(group_id)
      group_id = resolve_group_id(group_id)
      row = db[@consumer_groups_table].where(group_id: group_id).select(:status).first
      return false unless row

      CLAIMABLE.include?(row[:status])
    end

    # Stop an active, retrying or failed consumer group intentionally.
    # Stopped groups are skipped by {#claim_next}.
    #
    # @param group_id [String, #group_id] identifier or object responding to +#group_id+
    # @param message [String, nil] optional operator-supplied reason
    # @return [void]
    # @raise [InvalidConsumerGroupTransitionError] if the group is stopped already
    def stop_consumer_group(group_id, message = nil)
      group_id = resolve_group_id(group_id)
      updating_consumer_group(group_id) do |group|
        group.stop(message:)
      end
    end

    # Re-activate a stopped or failed consumer group, or a retrying one
    # without waiting for its retry, clearing its error context.
    #
    # @param group_id [String, #group_id] identifier or object responding to +#group_id+
    # @return [void]
    # @raise [InvalidConsumerGroupTransitionError] if the group is active
    def start_consumer_group(group_id)
      group_id = resolve_group_id(group_id)
      updating_consumer_group(group_id) do |group|
        group.start
        # As with appends: announce once the change is visible, never on rollback.
        db.after_commit { notifier.notify_reactor_resumed(group_id) }
      end
    end

    # Load a consumer group row and yield a {GroupUpdater}, which decides its
    # changes with {ConsumerGroupMachine}, then write them. Reading and
    # writing share one write transaction (+BEGIN IMMEDIATE+, or the
    # enclosing transaction), so what the updater reads can't change before
    # it writes, ex. a worker failing a group an operator is stopping.
    #
    # @param group_id [String]
    # @param offset_id [Integer, nil] the claim being processed, for {GroupUpdater#retry}
    # @yieldparam group [Sourced::GroupUpdater]
    # @return [void]
    # @raise [InvalidConsumerGroupTransitionError] from the updater's operator commands
    def updating_consumer_group(group_id, offset_id: nil)
      db.transaction(mode: :immediate) do
        row = consumer_group_row!(group_id)
        row[:error_context] = JSON.parse(row[:error_context]) if row[:error_context]

        group = Sourced::GroupUpdater.new(group_id, row, logger, offset_id:)
        yield group

        updates = group.updates
        db[@consumer_groups_table].where(id: row[:id]).update(updates) unless updates.empty?
      end
    end

    # Rewind every offset of a stopped or failed consumer group to the
    # group's +start_position+ (see {#register_consumer_group}), so it
    # processes its partitions again once it's started. Each
    # offset records where its cursor was as +replay_until+: claims up to there
    # are flagged +replaying+ (see {#claim_next}). Bumping each offset's version
    # makes acks for claims taken before the reset no-ops. It stays stopped or failed.
    #
    # @param group_id [String, #group_id] identifier or object responding to +#group_id+
    # @return [void]
    # @raise [InvalidConsumerGroupTransitionError] if the group is active or retrying
    def reset_consumer_group(group_id)
      group_id = resolve_group_id(group_id)
      cg = consumer_group_row!(group_id)

      # Exclusive (delete-on-ack) groups have nothing to replay — processed
      # messages were deleted. Resetting offsets would only orphan the partition
      # locks. Derived from the registered group (exclusivity isn't persisted).
      if @registered_groups[group_id]&.fetch(:exclusive, false)
        logger.warn "Sourced: reset_consumer_group is a no-op for exclusive group #{group_id} (messages are deleted on ack, nothing to replay)"
        return
      end

      updating_consumer_group(group_id) do |group|
        group.reset
        # Snapshots are caches of the history being replayed.
        db[@snapshots_table].where(offset_id: db[@offsets_table].where(consumer_group_id: cg[:id]).select(:id)).delete
        db[@offsets_table].where(consumer_group_id: cg[:id]).update(
          replay_until: Sequel.function(:max, :replay_until, :last_position),
          last_position: cg[:start_position],
          # Pending again from the start: a claim reads from the cursor either way.
          next_position: Sequel.case({ Sequel[:last_position] > cg[:start_position] => cg[:start_position] }, :next_position),
          version: Sequel[:version] + 1,
          claimed: 0,
          claimed_at: nil,
          claimed_by: nil
        )
      end
    end

    # Claim the next available partition for processing.
    #
    # +selector+ is unbound, all parts by the same partition keys, ex.
    # <tt>Selector[ItemAdded, OrderPlaced].by(:order_id)</tt>.
    #
    # Bootstraps partition offsets (discovering new partitions from messages with
    # ALL the partition keys), claims the unclaimed partition with the earliest
    # pending message, and fetches what +selector+ bound to it selects, with a
    # guard over that ({Selector::NONE} for id-partitioned queue claims).
    #
    # The +replaying+ flag indicates whether the returned messages have been
    # processed by this consumer group before: its messages are at or before
    # the partition's +replay_until+, where its cursor was when the group was
    # last reset. A batch that would cross it is cut there.
    #
    # @param group_id [String] consumer group identifier
    # @param selector [Selector]
    # @param worker_id [String] identifier for the claiming worker
    # @param batch_size [Integer, nil] max messages to fetch per claim (nil = unlimited)
    # @return [ClaimResult, nil] nil when there's nothing to claim, or for {Selector::NONE}
    # @raise [ArgumentError] unless every part of +selector+ has the same keys, none bound,
    #   and the group was registered with those keys (see {#register_consumer_group})
    def claim_next(group_id, selector, worker_id:, batch_size: nil)
      return nil if selector.none?

      partition_by = claim_keys(selector)
      rule = (@pending_rules[group_id] = ClaimRule.for(selector.type_names, partition_by))
      # retry_at is UTC (see GroupUpdater#updates): ISO 8601 strings compare
      # as times only in one offset, which local time changes at DST.
      row = select_first(static_statement(:claimable_group) { <<~SQL }, group_id:, now: Time.now.utc.iso8601)
        SELECT id, status, partition_by, claim_digest, error_context FROM #{@consumer_groups_table}
        WHERE group_id = :group_id AND status IN (#{CLAIMABLE.map { |s| db.literal(s) }.join(', ')})
          AND (retry_at IS NULL OR retry_at <= :now)
      SQL
      return nil unless row

      cg = %i[id status partition_by claim_digest error_context].zip(row).to_h

      registered_keys = cg[:partition_by] && JSON.parse(cg[:partition_by])
      unless registered_keys == partition_by
        raise ArgumentError,
              "consumer group #{group_id.inspect} is registered with partition keys #{registered_keys.inspect}, " \
              "not #{partition_by.inspect}: register it with the selector it claims"
      end

      # A worker whose reactor claims other types than the group's row (an
      # older or newer deploy) leaves the group to that deploy's workers.
      unless cg[:claim_digest] == rule.digest
        if @foreign_rule_groups.add?(group_id)
          logger.warn "Sourced: not claiming consumer group #{group_id}: it runs under other message types " \
                      "or partition keys (another deploy's workers?)"
        end
        return nil
      end
      @foreign_rule_groups.delete(group_id)

      # A claim that reads nothing (a false positive) clears its mark and
      # tries the next partition, so false positives don't hold real work up.
      # Partitions it read nothing from aren't tried again in this call.
      discovered = false
      tried = []
      EMPTY_CLAIMS_LIMIT.times do
        claimed = find_and_claim_partition(cg[:id], worker_id, skip: tried)
        unless claimed || discovered
          discovered = true
          discover_new_partitions(cg[:id], rule)
          claimed = find_and_claim_partition(cg[:id], worker_id, skip: tried)
        end
        return nil unless claimed

        result = read_claim(group_id, cg, claimed, selector, batch_size)
        return result if result

        tried << claimed[:offset_id]
      end
      nil
    end

    # Read a claimed partition's batch into a {ClaimResult}, or, when nothing
    # is pending after all, recompute its +next_position+, release it and
    # return nil.
    def read_claim(group_id, cg, claimed, selector, batch_size)
      key_pairs = select_rows(static_statement(:offset_key_pairs) { <<~SQL }, offset_id: claimed[:offset_id])
        SELECT id, name, value FROM #{@key_pairs_table}
        WHERE id IN (SELECT key_pair_id FROM #{@offset_key_pairs_table} WHERE offset_id = :offset_id)
      SQL
      key_pair_ids = key_pairs.map(&:first)
      partition_value = key_pairs.to_h { |_, name, value| [name, value] }

      selector = Selector.new(parts: selector.parts).bind(**partition_value)
      key_pair_index = key_pairs.to_h { |id, name, value| [[name, value], id] }
      messages = select_messages(selector, after: claimed[:last_position], limit: batch_size, key_pair_index:)
      # A batch is all replay or all new: cut one that crosses replay_until.
      replay_until = claimed[:replay_until]
      if messages.any? && messages.first.position <= replay_until && messages.last.position > replay_until
        messages = messages.take_while { |m| m.position <= replay_until }
      end

      if messages.empty?
        advance_claimed_offset(group_id, **claimed.slice(:offset_id, :version), position: claimed[:last_position])
        check_empty_claim_mark(group_id, claimed, selector, key_pair_index)
        return nil
      end

      # The guard covers the selector's types, so types not yet seen are
      # conflicts too. An id partition holds one message: nothing to guard.
      guard_selector = selector.id_partitioned? ? Selector::NONE : selector
      guard = ConsistencyGuard.new(selector: guard_selector, last_position: messages.last.position)

      ClaimResult.new(
        offset_id: claimed[:offset_id],
        offset_version: claimed[:version],
        key_pair_ids: key_pair_ids,
        partition_key: claimed[:partition_key],
        partition_value: partition_value,
        messages: messages,
        replaying: messages.last.position <= replay_until,
        guard: guard,
        retrying: retrying_claim?(cg, claimed[:offset_id])
      )
    end

    # After an empty claim's recompute: a mark the claim's read doesn't find
    # either is a message appended since the read, or the recompute
    # (+pending_messages_sql+) and the read (+select_messages+) disagree on
    # what's pending, which would leave the mark set for every claim to find
    # empty. Logs the disagreement. Runs only on empty claims.
    def check_empty_claim_mark(group_id, claimed, selector, key_pair_index)
      mark = db[@offsets_table].where(id: claimed[:offset_id]).get(:next_position)
      return if mark.nil? || mark <= claimed[:last_position]
      return if select_messages(selector, after: claimed[:last_position], limit: 1, key_pair_index:).any?

      logger.error "Sourced: consumer group #{group_id}'s partition #{claimed[:partition_key]} is marked " \
                   "pending at #{mark}, but a claim reads nothing after #{claimed[:last_position]}: " \
                   'its pending check and its read disagree (a bug)'
    end

    # Whether +offset_id+ is the claim a retrying group's failure was for.
    def retrying_claim?(cg, offset_id)
      return false unless cg[:status] == RETRYING && cg[:error_context]

      ConsumerGroupMachine.decode_context(JSON.parse(cg[:error_context]))[:offset_id] == offset_id
    end

    # Acknowledge processing: advance the offset to +position+ and release the claim.
    # A no-op once the offset has moved on from +version+ (claimed again, or reset).
    #
    # @param group_id [String] consumer group identifier
    # @param offset_id [Integer] offset ID from the claim result
    # @param version [Integer] the claim result's +offset_version+
    # @param position [Integer] position of the last processed message
    # @return [void]
    def ack(group_id, offset_id:, version:, position:)
      advance_claimed_offset(group_id, offset_id:, version:, position:)
    end

    # Acknowledge processing in queue (delete-on-ack) mode: delete the processed
    # message rows, then advance the offset and release the claim exactly like
    # {#ack}. Intended to run inside the caller's transaction so the deletes and
    # the ack commit atomically.
    #
    # The offset row is kept (it remains the per-partition claim/lock and a
    # progress high-water mark). Message link rows in the message_key_pairs table
    # are removed automatically via the foreign-key cascade. Shared key_pairs rows
    # are left in place.
    #
    # Like {#ack}, a no-op (deleting nothing) once the offset has moved on from +version+.
    #
    # @param group_id [String] consumer group identifier
    # @param offset_id [Integer] offset ID from the claim result
    # @param version [Integer] the claim result's +offset_version+
    # @param positions [Array<Integer>] positions of the processed messages to delete
    # @return [void]
    def ack_and_delete(group_id, offset_id:, version:, positions:)
      positions = Array(positions)
      return if positions.empty?

      acked = advance_claimed_offset(group_id, offset_id:, version:, position: positions.max)
      delete_messages(positions) unless acked.zero?
    end

    # Delete messages by position. Their message_key_pairs cascade away via the FK.
    # Does not touch offsets — the caller advances the cursor separately (e.g. via
    # {#ack}). Intended to run inside the caller's transaction.
    #
    # @param positions [Array<Integer>] positions to delete
    # @return [Integer] number of messages deleted
    def delete_messages(positions)
      update_rows(static_statement(:delete_messages) { <<~SQL }, positions: JSON.dump(Array(positions)))
        DELETE FROM #{@messages_table} WHERE position IN (SELECT value FROM json_each(:positions))
      SQL
    end

    # Release a claim without advancing the offset. Use for error recovery
    # so the partition can be re-claimed and retried.
    #
    # @param group_id [String] consumer group identifier
    # @param offset_id [Integer] offset ID from the claim result
    # @param version [Integer] the claim result's +offset_version+; a no-op once
    #   the offset has moved on from it
    # @return [void]
    def release(group_id, offset_id:, version:)
      update_rows(static_statement(:release) { <<~SQL }, group_id:, offset_id:, version:)
        UPDATE #{@offsets_table} SET claimed = 0, claimed_at = NULL, claimed_by = NULL
        WHERE id = :offset_id AND version = :version
          AND consumer_group_id = (SELECT id FROM #{@consumer_groups_table} WHERE group_id = :group_id)
      SQL
    end

    # Raised by {#read_snapshot} / {#write_snapshot} for a group that wasn't
    # registered with +snapshot:+ (see {#register_consumer_group}).
    SnapshotsNotRegisteredError = Class.new(Sourced::Error)

    # A snapshotting group's version, type and compiled codec pair.
    SnapshotCodec = Data.define(:version, :type, :decoder, :encoder)
    private_constant :SnapshotCodec

    # The snapshot stored for a group's offset (see {Sourced::Snapshots}), when
    # it was written at the group's snapshot version and still decodes against
    # its type; nil otherwise, so the caller reads the partition's whole history.
    #
    # @param group_id [String]
    # @param offset_id [Integer] a claim's +offset_id+
    # @return [Snapshot, nil]
    # @raise [SnapshotsNotRegisteredError]
    def read_snapshot(group_id, offset_id:)
      codec = snapshot_codec(group_id)
      row = db[@snapshots_table].where(offset_id:, version: codec.version).select(:position, :state).first
      return unless row

      json = row[:state]
      decoded = codec.decoder.resolve(JSON.parse(json))
      unless decoded.valid?
        logger.warn "Sourced: #{group_id} snapshot for offset #{offset_id} no longer decodes (#{decoded.errors}), ignoring it"
        return
      end

      Snapshot.new(position: row[:position], first: decoded.value) { codec.decoder.parse(JSON.parse(json)) }
    end

    # Store a group's snapshot for an offset, encoded through its type's codec
    # at its snapshot version, replacing any the offset had. Only while the
    # offset is at +offset_version+: a claim that was reaped and re-claimed, or
    # reset, writes nothing. Intended to run in the claim's ack transaction.
    #
    # @param group_id [String]
    # @param offset_id [Integer]
    # @param offset_version [Integer] the claim's +offset_version+
    # @param position [Integer] the last history message folded into +state+
    # @param state [Object] a value of the group's snapshot type
    # @return [void]
    # @raise [Plumb::ParseError] when +state+ doesn't fit the type
    # @raise [SnapshotsNotRegisteredError]
    def write_snapshot(group_id, offset_id:, offset_version:, position:, state:)
      codec = snapshot_codec(group_id)
      json = JSON.dump(codec.encoder.parse(state))
      db.run(<<~SQL)
        INSERT INTO #{@snapshots_table} (offset_id, position, version, state, created_at)
        SELECT id, #{db.literal(position)}, #{db.literal(codec.version)}, #{db.literal(json)}, #{db.literal(Time.now.iso8601)}
        FROM #{@offsets_table}
        WHERE id = #{db.literal(offset_id)} AND version = #{db.literal(offset_version)}
        ON CONFLICT (offset_id) DO UPDATE SET
          position = excluded.position, version = excluded.version,
          state = excluded.state, created_at = excluded.created_at
      SQL
    end

    # Upsert heartbeat timestamps for active workers.
    #
    # @param worker_ids [Array<String>] worker identifiers
    # @param at [Time] timestamp to record (default Time.now)
    # @return [Integer] number of workers heartbeated
    def worker_heartbeat(worker_ids, at: Time.now)
      ids = Array(worker_ids).uniq
      return 0 if ids.empty?

      now = at.iso8601
      ids.each do |id|
        db.run(<<~SQL)
          INSERT INTO #{@workers_table} (id, last_seen) VALUES (#{db.literal(id)}, #{db.literal(now)})
          ON CONFLICT(id) DO UPDATE SET last_seen = #{db.literal(now)}
        SQL
      end
      ids.size
    end

    # Release every claim +worker_id+ holds, ex. ones it was left holding when an
    # ack or release failed. For a worker processing nothing: its claims aren't
    # in flight. Their versions are unchanged, as for {#release}.
    #
    # @param worker_id [String]
    # @return [Integer] number of claims released
    def release_worker_claims(worker_id)
      db[@offsets_table]
        .where(claimed: 1, claimed_by: worker_id)
        .update(claimed: 0, claimed_at: nil, claimed_by: nil)
    end

    # Release claims held by workers that haven't heartbeated within ttl_seconds:
    # those whose heartbeat is older, and those older than ttl_seconds whose
    # worker has no heartbeat at all (ex. a process that died before its first).
    #
    # @param ttl_seconds [Integer] age threshold
    # @return [Integer] number of claims released
    def release_stale_claims(ttl_seconds: 120)
      cutoff = (Time.now - ttl_seconds).iso8601
      workers = db[@workers_table]
      live = workers.where(Sequel.lit('last_seen > ?', cutoff)).select(:id)
      stale = workers.where(Sequel.lit('last_seen <= ?', cutoff)).select(:id)

      db[@offsets_table]
        .where(claimed: 1)
        .exclude(claimed_by: live)
        .where(Sequel.|({ claimed_by: stale }, Sequel.lit('claimed_at <= ?', cutoff)))
        .update(claimed: 0, claimed_at: nil, claimed_by: nil)
    end

    # Housekeeping, run where workers run ({StaleClaimReaper}: its first tick
    # and every tick after): removes drained queue offsets and orphan key
    # pairs, takes this process's groups under its rules
    # ({#reclaim_consumer_groups}), and refreshes planner statistics
    # ({#optimize!}). Logs what it changed.
    #
    # @return [void]
    def maintain
      reaped = release_drained_offsets
      logger.info "Sourced::Store: reaped #{reaped} drained offsets" if reaped > 0

      pruned = prune_orphan_key_pairs
      logger.info "Sourced::Store: pruned #{pruned} orphan key_pairs" if pruned && pruned > 0

      taken = reclaim_consumer_groups
      logger.warn "Sourced::Store: took consumer groups #{taken.join(', ')} under this process's message types" if taken.any?

      sweep_pending.each do |group_id, marked|
        logger.warn "Sourced::Store: marked #{marked} partitions of #{group_id} with pending work nothing had marked " \
                    '(appended by a process that doesn\'t register the group?)'
      end

      optimize!
    end

    # A backstop for +next_position+'s invariant (a partition with a pending
    # message has it set): marks again what the messages appended since the
    # last sweep would have marked, up to +limit+ positions further each
    # call, for each group this store registered and whose row has its rule.
    # Only unclaimed offsets without a mark whose cursor is before the message
    # (see {#mark_pending}). Appends mark what they write, so this finds only
    # what they didn't: messages appended by a process that doesn't register
    # the group, or a bug, which then costs a delay instead of work that's
    # never claimed. Costs what appending those messages did: it follows the
    # log, not the group's offsets. Starts at the log's end on its first
    # call.
    #
    # @param limit [Integer] positions per call
    # @return [Hash{String => Integer}] partitions marked, by group id, for groups with any
    def sweep_pending(limit: SWEEP_POSITIONS)
      latest = latest_position
      @registered_groups.each_with_object({}) do |(group_id, group), marked|
        rule = group[:rule] or next
        after = @sweep_positions[group_id] ||= latest
        upper = [after + limit, latest].min
        next if upper <= after
        next unless db[@consumer_groups_table].where(id: group[:cg_id]).get(:claim_digest) == rule.digest

        rows = db.fetch(<<~SQL).all
          SELECT m.position, m.message_type, kp.id AS kp_id, kp.name, kp.value
          FROM #{@messages_table} m
          JOIN #{@message_key_pairs_table} mkp ON mkp.message_position = m.position
          JOIN #{@key_pairs_table} kp ON kp.id = mkp.key_pair_id
          WHERE m.position > #{db.literal(after)} AND m.position <= #{db.literal(upper)}
            AND m.message_type IN (#{rule.types.map { |t| db.literal(t) }.join(', ')})
            AND kp.name IN (#{rule.partition_by.map { |n| db.literal(n) }.join(', ')})
          ORDER BY m.position
        SQL
        @sweep_positions[group_id] = upper

        by_position = rows.group_by { _1[:position] }
        positions = by_position.keys
        types = by_position.values.map { _1.first[:message_type] }
        indexed_keys = by_position.values.map { |rs| rs.map { [_1[:name], _1[:value]] } }
        kp_id_cache = rows.to_h { [[_1[:name], _1[:value]], _1[:kp_id]] }
        # One transaction: one write lock for the partitions it marks, one UPDATE each.
        count = transaction do
          mark_pending(group[:cg_id], rule.partition_by, rule.types.to_set, types, indexed_keys, positions,
                       kp_id_cache, sweep: true)
        end
        marked[group_id] = count if count.positive?
      end
    end

    # Take each group this store registered under its rule, where the
    # group's row has another, and mark what's pending under it (ex. messages
    # of a type the group didn't claim, already in the log). The row's rule
    # is the one claims and recomputes run under (see {#claim_next}).
    # Registration sets a rule only on a group without one, so a rule
    # changes hands here: {#maintain} calls it, on the reaper's first tick and
    # every tick after, where workers run. While two deploys' workers run,
    # the group passes between them.
    #
    # Warns about each type the new rule claims that the row's didn't and
    # that has messages after the group's +start_position+: those after
    # each partition's cursor are processed now, which is neither the whole
    # history nor only what comes next (ex. a reaction added to an existing
    # reactor, for events it emitted before).
    #
    # @return [Array<String>] the group ids taken
    def reclaim_consumer_groups
      @registered_groups.filter_map do |group_id, group|
        rule = group[:rule] or next

        db.transaction(mode: :immediate) do
          row = db[@consumer_groups_table].where(group_id:)
            .select(:id, :claim_digest, :claim_types, :start_position).first
          next if row.nil? || row[:claim_digest] == rule.digest

          db[@consumer_groups_table].where(id: row[:id]).update(
            claim_digest: rule.digest, claim_types: JSON.dump(rule.types), partition_by: JSON.dump(rule.partition_by),
            updated_at: Time.now.iso8601
          )
          warn_claimed_types_in_log(group_id, row, rule)
          mark_pending_under(row[:id], rule)
          group_id
        end
      end
    end

    # Delete drained partition offsets — offsets whose partition has no remaining
    # messages, which only happens once a reactor has deleted them on ack
    # (regardless of delivery mode: any reactor may delete via a +delete: true+
    # action).
    #
    # An offset is drained when it is currently unclaimed, it has at least one
    # partition key (only partitioned offsets are reaped — a non-partitioned
    # group's single offset is kept), and no remaining message carries any of
    # its key pairs. This over-keeps offsets whose remaining messages belong to
    # other partitions sharing a value: an exact check would scan every message
    # sharing a low-cardinality value. A retain (non-deleting) reactor's
    # partitions always have messages, so they are never matched here.
    #
    # The reap race is benign: if a new message arrives for a just-reaped
    # partition, {#claim_next} re-discovers and recreates the offset on the next
    # cycle. Deleting the offset cascades to offset_key_pairs.
    #
    # @return [Integer] number of offsets deleted
    def release_drained_offsets
      drained_ids = db.fetch(<<~SQL).map { |r| r[:id] }
        SELECT o.id
        FROM #{@offsets_table} o
        WHERE o.claimed = 0
          AND EXISTS (
            SELECT 1 FROM #{@offset_key_pairs_table} WHERE offset_id = o.id
          )
          AND NOT EXISTS (
            SELECT 1
            FROM #{@offset_key_pairs_table} okp
            JOIN #{@message_key_pairs_table} mkp ON okp.key_pair_id = mkp.key_pair_id
            WHERE okp.offset_id = o.id
          )
      SQL

      return 0 if drained_ids.empty?

      db[@offsets_table].where(id: drained_ids).delete
    end

    # Delete key_pairs no longer referenced by any message or offset.
    #
    # id-partitioned queue consumers index a unique key_pair per message
    # (name='id'). When the message is deleted its message_key_pairs cascade away,
    # but the key_pairs row lingers — high cardinality, so it must be pruned or it
    # leaks. Payload key_pairs are low-cardinality and typically stay referenced.
    # The offset_key_pairs guard keeps a partition's key while its (briefly still
    # present) drained offset references it.
    #
    # @return [Integer] number of key_pairs deleted
    def prune_orphan_key_pairs
      db[@key_pairs_table]
        .exclude(id: db[@message_key_pairs_table].select(:key_pair_id))
        .exclude(id: db[@offset_key_pairs_table].select(:key_pair_id))
        .delete
    end

    # Advance a consumer group's offset for a specific partition to at least +position+.
    # Bootstraps the offset row if it doesn't exist yet.
    # Unlike {#ack}, this does not require a prior claim.
    #
    # With +pending:+, a claim selector, the offset advances only while it's
    # caught up: unclaimed, with nothing +pending+ selects in the partition
    # between its cursor and +position+, so no unprocessed message is skipped.
    #
    # @param group_id [String] consumer group identifier
    # @param partition [Hash{String => String}] partition attribute names and values
    # @param position [Integer] advance offset to at least this position
    # @param pending [Selector, nil] unbound, by the partition's keys
    # @return [Boolean] whether the consumer group exists. Advancing is a no-op
    #   for an unknown group, a partition with no messages, a cursor already past
    #   +position+, or one that isn't caught up with +pending+
    def advance_offset(group_id, partition:, position:, pending: nil)
      cg = db[@consumer_groups_table].where(group_id: group_id).first
      return false unless cg

      offset_id = ensure_offset_for_partition(cg[:id], partition, group_id:)
      return true unless offset_id

      offset = db[@offsets_table].where(id: offset_id).first
      return true if offset[:last_position] >= position
      return true if pending && !caught_up?(offset, pending.bind(**partition.transform_keys(&:to_sym)), position)

      db[@offsets_table].where(id: offset_id).update(
        last_position: position,
        next_position: next_position_after(group_id, position)
      )
      true
    end

    # System-wide diagnostics for monitoring and debugging.
    #
    # @example
    #   stats = store.stats
    #   stats.max_position  # => 42
    #   stats.groups
    #   # => [
    #   #   {
    #   #     group_id: "my_decider",
    #   #     label: "MyDecider",
    #   #     status: "active",
    #   #     retry_at: nil,
    #   #     error_context: { retry_count: 0 },
    #   #     oldest_processed: 10,
    #   #     newest_processed: 42,
    #   #     partition_count: 3
    #   #   },
    #   #   {
    #   #     group_id: "failing_decider",
    #   #     label: "FailingDecider",
    #   #     status: "failed",
    #   #     retry_at: nil,
    #   #     error_context: { retry_count: 0, exception_class: "RuntimeError", exception_message: "boom", exception_backtrace: [...] },
    #   #     oldest_processed: 5,
    #   #     newest_processed: 30,
    #   #     partition_count: 2
    #   #   }
    #   # ]
    #
    # @return [Sourced::Stats] max_position and per-group processing state
    def stats
      groups = db.fetch(<<~SQL).all
        SELECT
          cg.group_id,
          cg.label,
          cg.status,
          cg.retry_at,
          cg.error_context,
          COALESCE(MIN(CASE WHEN o.last_position > cg.start_position THEN o.last_position END), 0) AS oldest_processed,
          COALESCE(MAX(CASE WHEN o.last_position > cg.start_position THEN o.last_position END), 0) AS newest_processed,
          COUNT(o.id) AS partition_count
        FROM #{@consumer_groups_table} cg
        LEFT JOIN #{@offsets_table} o ON o.consumer_group_id = cg.id
        GROUP BY cg.id, cg.group_id, cg.label, cg.status, cg.retry_at, cg.error_context
        ORDER BY cg.group_id
      SQL

      groups.each do |g|
        g[:retry_at] = Time.parse(g[:retry_at]) if g[:retry_at]
        g[:error_context] = ConsumerGroupMachine.decode_context(g[:error_context] ? JSON.parse(g[:error_context]) : {})
      end

      Stats.new(max_position: latest_position, groups: groups)
    end

    # List offsets with optional group filtering and cursor-based pagination.
    #
    # @param group_id [String, nil] filter by consumer group (nil = all groups)
    # @param limit [Integer] max offsets per page (default 50)
    # @param from_id [Integer, nil] cursor — return offsets with id >= from_id (inclusive)
    # @return [Sourced::OffsetsResult] paginated offsets with total_count and fetcher for auto-pagination
    def read_offsets(group_id: nil, limit: 50, from_id: nil)
      dataset = db[@offsets_table].join(@consumer_groups_table, id: :consumer_group_id)
        .select(
          Sequel[@offsets_table][:id],
          Sequel[@consumer_groups_table][:group_id].as(:group_name),
          Sequel[@consumer_groups_table][:status].as(:group_status),
          Sequel[@offsets_table][:partition_key],
          Sequel[@offsets_table][:last_position],
          Sequel[@offsets_table][:next_position],
          Sequel[@offsets_table][:claimed],
          Sequel[@offsets_table][:claimed_at],
          Sequel[@offsets_table][:claimed_by]
        )
        .order(Sequel[@offsets_table][:id])

      count_dataset = db[@offsets_table].join(@consumer_groups_table, id: :consumer_group_id)

      if group_id
        dataset = dataset.where(Sequel[@consumer_groups_table][:group_id] => group_id)
        count_dataset = count_dataset.where(Sequel[@consumer_groups_table][:group_id] => group_id)
      end

      if from_id
        dataset = dataset.where(Sequel[@offsets_table][:id] >= from_id)
      end

      total_count = count_dataset.count
      offsets = dataset.limit(limit).all

      offsets.each do |o|
        o[:claimed] = o[:claimed] == 1
      end

      fetcher = ->(next_from_id) { read_offsets(group_id: group_id, limit: limit, from_id: next_from_id) }

      OffsetsResult.new(offsets: offsets, total_count: total_count, fetcher: fetcher)
    end

    # Fetch all messages sharing the same correlation_id as the given message.
    # Useful for tracing causal chains (command -> events -> reactions).
    #
    # @param message_id [String] UUID of any message in the correlation chain
    # @return [Array<PositionedMessage>] correlated messages ordered by position, or [] if not found
    def read_correlation_batch(message_id)
      correlation_id = db[@messages_table]
        .where(message_id: message_id)
        .get(:correlation_id)
      return [] unless correlation_id

      db[@messages_table]
        .where(correlation_id: correlation_id)
        .order(:position)
        .map { |row| deserialize(row) }
    end

    # Current max position in the message log.
    #
    # @return [Integer] max position, or 0 if the store is empty
    def latest_position
      select_first(static_statement(:latest_position) { "SELECT MAX(position) FROM #{@messages_table}" })[0] || 0
    end

    # The {Types::StartPoint} a group that doesn't exist yet starts from:
    # +start_from+, or what it returns when it's a callable, called now
    # (outside the registration's write transaction, and only for a new
    # group). nil for a group that exists: it keeps its start position.
    # +start_from+ is checked either way.
    #
    # @param start_from [Symbol, Time, Hash, #call] a {Types::StartFrom}
    # @return [Symbol, Time, Hash, nil]
    # @raise [ArgumentError] for a value that isn't a {Types::StartFrom}, or
    #   a callable's result that isn't a {Types::StartPoint}
    def new_group_start_point(group_id, start_from)
      start_from = checked_start(Types::StartFrom, start_from, start_from)
      return if db[@consumer_groups_table].where(group_id:).get(1)
      return start_from unless start_from.respond_to?(:call)

      checked_start(Types::StartPoint, start_from.call, start_from)
    end

    def checked_start(type, value, declared)
      result = type.resolve(value)
      raise ArgumentError, "invalid start_from #{declared.inspect}: #{result.errors}" unless result.valid?

      result.value
    end

    # The position a new consumer group starts after.
    #
    # - +:beginning+: 0, the whole log
    # - +:now+: the log's last position
    # - +{ position: n }+: +n+
    # - a +Time+: just before the first message (by position) created at or
    #   after it, else the log's last position. Approximate where +created_at+
    #   isn't in position order (messages appended with an earlier +created_at+)
    #
    # @param point [Symbol, Time, Hash] a {Types::StartPoint}
    # @return [Integer]
    def start_position_of(point)
      case point
      in :beginning then 0
      in :now then latest_position
      in { position: } then position
      in Time => time
        # MIN(position), not the earliest created_at: with messages out of
        # time order, that could start after a message created after +time+.
        # +0 keeps SQLite from walking the log by position for MIN: it reads
        # the created_at index's range instead. The instant has millisecond
        # precision, so the Time is floored to its millisecond.
        first = db[@messages_table]
          .where(Sequel.lit("#{CREATED_AT_INSTANT} >= ?", (time.to_r * 1000).floor / 1000.0))
          .get(Sequel.lit('MIN(position + 0)'))
        first ? first - 1 : latest_position
      end
    end
    private :new_group_start_point, :checked_start, :start_position_of

    # Delete all data from all tables and reset autoincrement. For testing only.
    #
    # @return [void]
    def clear!
      db[@snapshots_table].delete
      db[@offset_key_pairs_table].delete
      db[@offsets_table].delete
      db[@consumer_groups_table].delete
      db[@message_key_pairs_table].delete
      db[@key_pairs_table].delete
      db[@messages_table].delete
      db[@scheduled_messages_table].delete
      db[@workers_table].delete
      db.run('DELETE FROM sqlite_sequence') if db.table_exists?(:sqlite_sequence)
    end

    private

    # Compile a snapshotting group's codec pair. The codecs are a closed set
    # that claims only read: each registration replaces the frozen Hash with a
    # new one (registrations happen on start, or on a registry change with the
    # dispatcher stopped), so a reader sees one or the other, whatever runs
    # concurrently.
    def register_snapshots(group_id, config)
      current = @snapshot_codecs[group_id]
      return if current && current.version == config.version && current.type.equal?(config.type)

      decoder, encoder = Plumb::Codec::JSON.for(config.type)
      codec = SnapshotCodec.new(version: config.version, type: config.type, decoder:, encoder:)
      @snapshot_codecs = @snapshot_codecs.merge(group_id => codec).freeze
    end

    def snapshot_codec(group_id)
      @snapshot_codecs.fetch(group_id) do
        raise SnapshotsNotRegisteredError,
              "consumer group #{group_id.inspect} wasn't registered with snapshot: in this store, so it has no snapshots"
      end
    end

    # The consumer group's row, for the lifecycle methods
    # @raise [UnknownConsumerGroupError]
    def consumer_group_row!(group_id)
      db[@consumer_groups_table].where(group_id: group_id).first ||
        raise(UnknownConsumerGroupError.new(group_id, db[@consumer_groups_table].select_map(:group_id)))
    end


    # Resolve a group_id argument that is either a String
    # or an object responding to +#group_id+.
    #
    # @param group_id [String, #group_id]
    # @return [String]
    def resolve_group_id(group_id)
      group_id.respond_to?(:group_id) ? group_id.group_id : group_id
    end

    # The [name, value] key pairs to index for a message, per +index_by+.
    # +:id+ indexes the message id under the reserved key name "__id" (chosen to
    # not collide with a payload attribute); +:payload+ (default) indexes the
    # payload's references and tags ({Message#extracted_keys}).
    #
    # The +__id+ key is *always* indexed, even on the payload path. An
    # id-partitioned reactor (+partition_by ['__id']+) can only discover a message
    # through its +__id+ key pair, and +index_by+ is resolved from the appending
    # process's registered groups (+@type_index_basis+). A process that appends
    # without having registered that group — e.g. a CLI or console dispatching a
    # command into a running app — would otherwise index by payload only, leaving
    # the message permanently invisible to the reactor's discovery scan. Indexing
    # +__id+ unconditionally makes id-partitioned claim work regardless of which
    # process (and thus which registration state) performed the append.
    #
    # @param msg [Sourced::Message]
    # @param index_by [Symbol, nil] +:payload+ or +:id+; nil resolves it from the owning group
    # @return [Enumerable<Array(String, String)>]
    def effective_keys(msg, index_by = nil)
      case index_by || @type_index_basis[msg.type] || :payload
      in :id
        msg.extracted_keys unless msg.tags.empty? # raises on a tag conflict, though tags aren't indexed
        [[IdPartition::KEY, msg.id]]
      in :payload then [[IdPartition::KEY, msg.id], *msg.extracted_keys]
      end
    end

    # Create offsets eagerly for all registered consumer groups, for each
    # appended message of a group's types that carries all of its partition keys
    # (the partitions {#discover_new_partitions} finds).
    # Called inside the append transaction after messages and key_pairs are inserted.
    #
    # @param types [Array<String>] each appended message's type
    # @param indexed_keys [Array<Array<Array(String, String)>>] each appended
    #   message's {#effective_keys}, as indexed
    # @param kp_id_cache [Hash{Array(String, String) => Integer}] their key pair ids, by [name, value]
    # @return [void]
    def ensure_offsets_for_registered_groups(types, indexed_keys, positions, kp_id_cache)
      return if @registered_groups.empty?

      # id-partitioned (queue) groups are excluded: id is high-cardinality, so
      # they use lazy discovery in claim_next instead of eager per-message offsets.
      eager_groups = @registered_groups.each_value.reject do |gi|
        gi[:partition_by].nil? || gi[:partition_by].empty? || gi[:id_partitioned]
      end
      return if eager_groups.empty?

      eager_groups.each do |group_info|
        partition_by = group_info[:partition_by]

        cg_id = group_info[:cg_id]
        group_types = group_info[:types]
        seen = Set.new

        indexed_keys.each_with_index do |pairs, i|
          next unless group_info[:types].include?(types[i])

          keys = pairs.to_h  # {"__id"=>"…", "device_id"=>"dev-1", "name"=>"A"}
          next unless partition_by.all? { |attr| keys.key?(attr) }

          values = partition_by.to_h { |attr| [attr, keys[attr]] }
          pk = build_partition_key(partition_by, values)
          next if seen.include?(pk)
          seen << pk

          kp_ids = partition_by.map do |attr|
            kp_id_cache.fetch([attr, values[attr]]) { raise KeyError, "key pair #{attr}:#{values[attr]} was not indexed" }
          end

          create_offset_with_key_pairs(cg_id, partition_by, values, kp_ids)
        end

        mark_pending(cg_id, partition_by, group_types, types, indexed_keys, positions, kp_id_cache)
      end
    end

    # Set +next_position+ on the offsets of one group that appended messages
    # are in, where it isn't set, at each one's first position (positions
    # only grow, so a set +next_position+ is already at or before the
    # message). A message carrying every partition key is in one partition,
    # marked by its partition key (the offsets' unique index). One
    # carrying some is in every partition whose offset has the key pairs it
    # carries: one UPDATE per distinct set of them, where the unary + keeps
    # consumer_group_id off the offsets indexes, so SQLite looks offsets up by
    # id from the offset_key_pairs(key_pair_id, offset_id) subquery instead of
    # walking every offset of the group.
    #
    # With +sweep+ (see {#sweep_pending}), only unclaimed offsets whose cursor
    # is before the message: one that has processed it, or is processing it,
    # isn't pending for it.
    #
    # @param kp_id_cache [Hash{Array(String, String) => Integer}] key pair ids, by [name, value]
    # @param sweep [Boolean]
    # @return [Integer] offsets marked
    def mark_pending(cg_id, partition_by, group_types, types, indexed_keys, positions, kp_id_cache, sweep: false)
      first_by_key = {}
      first_by_pairs = {}
      indexed_keys.each_with_index do |pairs, i|
        next unless group_types.include?(types[i])

        values = pairs.to_h.slice(*partition_by)
        if values.size == partition_by.size
          first_by_key[build_partition_key(partition_by, values)] ||= positions[i]
        elsif values.any?
          kp_ids = values.map { |name, value| kp_id_cache[[name, value]] }.compact
          first_by_pairs[kp_ids.sort] ||= positions[i] if kp_ids.any?
        end
      end

      swept = sweep ? 'AND claimed = 0 AND last_position < :position' : ''
      marked = 0
      by_key_sql = static_statement([:mark_pending_by_key, sweep]) { <<~SQL }
        UPDATE #{@offsets_table} SET next_position = :position
        WHERE consumer_group_id = :cg_id AND partition_key = :partition_key
          AND next_position IS NULL
          #{swept}
      SQL
      first_by_key.each do |partition_key, position|
        marked += update_rows(by_key_sql, cg_id:, partition_key:, position:)
      end

      first_by_pairs.each do |kp_ids, position|
        args = { cg_id:, position:, kp_ids: JSON.dump(kp_ids), count: kp_ids.size }
        marked += update_rows(static_statement([:mark_pending_by_pairs, sweep]) { <<~SQL }, args)
          UPDATE #{@offsets_table} SET next_position = :position
          WHERE +consumer_group_id = :cg_id
            AND next_position IS NULL
            #{swept}
            AND id IN (
              SELECT offset_id FROM #{@offset_key_pairs_table}
              WHERE key_pair_id IN (SELECT value FROM json_each(:kp_ids))
              GROUP BY offset_id
              HAVING COUNT(*) = :count
            )
        SQL
      end
      marked
    end

    # Build canonical partition key string from attribute names and values.
    # Sorted by attribute name for deterministic uniqueness.
    #
    # @param partition_by [Array<String>] attribute names
    # @param values [Hash{String => String}] attribute values keyed by name
    # @return [String] e.g. "course_name:Algebra|user_id:joe"
    def build_partition_key(partition_by, values)
      partition_by.sort.map { |attr| "#{attr}:#{values[attr]}" }.join('|')
    end

    # Scan a bounded window of messages forward from the consumer group's
    # discovery_position watermark, find new partition tuples, create offsets
    # for them, then advance the watermark.
    #
    # The watermark only passes messages whose partitions have offsets. A full
    # batch (partitions ordered by first position) stops just before the last
    # partition's first message: any partition left out starts at or after it.
    # Otherwise the scan reached +upper+, read before scanning so a message
    # appended meanwhile is left for the next call rather than skipped.
    #
    # @param cg_id [Integer] consumer group internal ID
    # @param rule [ClaimRule] the group's types and partition keys
    # @return [void]
    def discover_new_partitions(cg_id, rule)
      partition_by = rule.partition_by
      discovery_pos = select_first(static_statement(:discovery_position) { <<~SQL }, cg_id:)[0]
        SELECT discovery_position FROM #{@consumer_groups_table} WHERE id = :cg_id
      SQL
      upper = latest_position
      return if upper <= discovery_pos

      # Each row: kp_id_0, val_0, kp_id_1, val_1, …, min_pos
      rows = select_rows(static_statement([:discover, rule.digest]) { discovery_sql(rule) }, after: discovery_pos, upper:)

      if rows.any?
        db.transaction do
          rows.each do |row|
            values = {}
            kp_ids = []
            partition_by.each_with_index do |attr, i|
              kp_ids << row[2 * i]
              values[attr] = row[(2 * i) + 1]
            end

            # INSERT OR IGNORE handles duplicates — no need to pre-filter.
            # At most DISCOVERY_BATCH_SIZE (100) tuples per call, so the
            # cost of re-attempting known offsets is bounded.
            create_offset_with_key_pairs(cg_id, partition_by, values, kp_ids, rule:)
          end
        end
      end

      new_watermark = rows.size < DISCOVERY_BATCH_SIZE ? upper : rows.last.last - 1

      if new_watermark > discovery_pos
        db[@consumer_groups_table].where(id: cg_id).update(
          discovery_position: new_watermark,
          updated_at: Time.now.iso8601
        )
      end
    end

    # The discovery query under +rule+: each partition's key pairs and
    # values, and its first position, among messages of the rule's types
    # between +:after+ and +:upper+.
    #
    # @return [String]
    def discovery_sql(rule)
      partition_by = rule.partition_by
      types_list = rule.types.map { |t| db.literal(t) }.join(', ')

      # CTE per partition attribute: pre-joins message_key_pairs with key_pairs
      # so the main query only self-joins on the CTEs (N joins instead of 2N).
      ctes = []
      selects = []
      joins = []
      partition_by.each_with_index do |attr, i|
        ctes << <<~CTE
          attr#{i} AS (
            SELECT mkp.message_position, kp.id AS kp_id, kp.value AS val
            FROM #{@message_key_pairs_table} mkp
            JOIN #{@key_pairs_table} kp ON mkp.key_pair_id = kp.id AND kp.name = #{db.literal(attr)}
          )
        CTE
        selects << "a#{i}.kp_id AS kp_id_#{i}, a#{i}.val AS val_#{i}"
        joins << "JOIN attr#{i} a#{i} ON m.position = a#{i}.message_position"
      end

      group_by = partition_by.each_index.map { |i| "a#{i}.kp_id" }.join(', ')

      # Discover all partition tuples in the window (no NOT EXISTS — fast).
      # Duplicates are filtered in Ruby against known partition_keys, and
      # INSERT OR IGNORE handles any remaining races.
      <<~SQL
        WITH #{ctes.join(",\n")}
        SELECT #{selects.join(', ')},
               MIN(m.position) AS min_pos
        FROM #{@messages_table} m
        #{joins.join("\n")}
        WHERE m.message_type IN (#{types_list})
          AND m.position > :after
          AND m.position <= :upper
        GROUP BY #{group_by}
        ORDER BY min_pos ASC
        LIMIT #{DISCOVERY_BATCH_SIZE}
      SQL
    end

    # Ensure an offset row exists for a specific partition (by attribute values).
    # Resolves key_pair IDs from the key_pairs table; returns nil if any
    # partition attribute has no corresponding key_pair (meaning no messages
    # with that attribute value exist yet).
    #
    # @param cg_id [Integer] consumer group internal ID
    # @param partition [Hash{String => String}] attribute names and values
    # @return [Integer, nil] offset ID, or nil if key_pairs not found
    def ensure_offset_for_partition(cg_id, partition, group_id:)
      partition_by = partition.keys.sort
      kp_ids = []
      partition_by.each do |attr|
        kp_id = find_key_pair_id(attr, partition[attr].to_s)
        return nil unless kp_id

        kp_ids << kp_id
      end

      create_offset_with_key_pairs(cg_id, partition_by, partition, kp_ids, rule: @pending_rules[group_id])
    end

    # Create an offset row and its key_pair associations, its cursor at the
    # group's +start_position+. Idempotent via INSERT OR IGNORE.
    #
    # @param cg_id [Integer] consumer group internal ID
    # @param partition_by [Array<String>] sorted attribute names
    # @param values [Hash{String => String}] attribute values keyed by name
    # @param kp_ids [Array<Integer>] key_pair IDs
    # @param rule [ClaimRule, nil] the group's: set +next_position+ on an offset
    #   without one. Appends
    #   mark the offsets they create themselves.
    # @return [Integer] offset ID
    def create_offset_with_key_pairs(cg_id, partition_by, values, kp_ids, rule: nil)
      partition_key = build_partition_key(partition_by, values)

      update_rows(static_statement(:insert_offset) { <<~SQL }, cg_id:, partition_key:)
        INSERT OR IGNORE INTO #{@offsets_table} (consumer_group_id, partition_key, last_position, claimed)
        VALUES (:cg_id, :partition_key, (SELECT start_position FROM #{@consumer_groups_table} WHERE id = :cg_id), 0)
      SQL

      offset_id = select_first(static_statement(:offset_id) { <<~SQL }, cg_id:, partition_key:)[0]
        SELECT id FROM #{@offsets_table} WHERE consumer_group_id = :cg_id AND partition_key = :partition_key
      SQL

      kp_ids.each do |key_pair_id|
        update_rows(static_statement(:insert_offset_key_pair) { <<~SQL }, offset_id:, key_pair_id:)
          INSERT OR IGNORE INTO #{@offset_key_pairs_table} (offset_id, key_pair_id) VALUES (:offset_id, :key_pair_id)
        SQL
      end

      if rule
        update_rows(static_statement([:mark_new_offset, rule.digest]) { <<~SQL }, offset_id:)
          UPDATE #{@offsets_table}
          SET next_position = #{pending_position_sql(rule, "#{@offsets_table}.last_position")}
          WHERE id = :offset_id AND next_position IS NULL
        SQL
      end

      offset_id
    end

    # Whether +offset+ is unclaimed, with nothing +selector+ selects after its
    # cursor and before +position+.
    def caught_up?(offset, selector, position)
      return false unless offset[:claimed].zero?

      binds = {}
      candidates, filter = selector_sql(selector, binds, after: offset[:last_position], through: position - 1)
      return true unless candidates

      select_first(statement(<<~SQL), binds).nil?
        SELECT 1 FROM (#{candidates}) pk
        JOIN #{@messages_table} m ON m.position = pk.position
        WHERE #{filter}
        LIMIT 1
      SQL
    end

    # FROM/WHERE of the messages pending for an offset, by the partition rule
    # (see {#partition_filter_sql}): of +types+, after +after+, carrying one
    # of the offset's key pairs and none of +partition_by+ with another value.
    # Driven from the offset's key pairs (CROSS JOIN fixes SQLite's join order):
    # offset_key_pairs PK, then a range of message_key_pairs(key_pair_id,
    # message_position) after +after+, then messages by position. Left to the
    # planner, it walks every message of +types+ after +after+ instead.
    #
    # @param offset [String] SQL for the offset's id, ex. +"o.id"+
    # @param after [String, Integer] SQL for the position pending messages follow
    # @param types [Enumerable<String>] message types
    # @param partition_by [Enumerable<String>] partition key names
    # @return [String]
    def pending_messages_sql(offset, after, types, partition_by)
      types_list = types.map { |t| db.literal(t) }.join(', ')
      names_list = partition_by.map { |n| db.literal(n) }.join(', ')
      <<~SQL
        FROM #{@offset_key_pairs_table} okp
        CROSS JOIN #{@message_key_pairs_table} mkp ON okp.key_pair_id = mkp.key_pair_id
        CROSS JOIN #{@messages_table} m ON mkp.message_position = m.position
        WHERE okp.offset_id = #{offset}
          AND mkp.message_position > #{after}
          AND m.message_type IN (#{types_list})
          AND NOT EXISTS (
            SELECT 1
            FROM #{@message_key_pairs_table} other
            JOIN #{@key_pairs_table} kp ON kp.id = other.key_pair_id
            WHERE other.message_position = m.position
              AND kp.name IN (#{names_list})
              AND NOT EXISTS (
                SELECT 1 FROM #{@offset_key_pairs_table} own
                WHERE own.offset_id = #{offset} AND own.key_pair_id = other.key_pair_id
              )
          )
      SQL
    end

    # The value an offset's +next_position+ takes when its cursor moves to
    # +after+, as an expression for an UPDATE of the offsets table: its first
    # pending message's position, or NULL. Evaluated by the UPDATE, under the
    # write lock, so a message appended since the claim was read is seen.
    #
    # Only under the rule the group is registered with: otherwise (this
    # store's rule is another deploy's, or it has none) +after+ itself,
    # pending at an unknown position, which a claim under the group's rule
    # resolves.
    #
    # @param group_id [String]
    # @param after [Integer]
    # @return [Sequel::LiteralString]
    def next_position_after(group_id, after)
      Sequel.lit(next_position_sql(@pending_rules[group_id], db.literal(after)))
    end

    # {#next_position_after} as SQL, under +rule+ (the store's for the group,
    # if it has one).
    #
    # @param rule [ClaimRule, nil]
    # @param after [String] SQL for the position, ex. a placeholder
    # @return [String]
    def next_position_sql(rule, after)
      return after unless rule

      <<~SQL.chomp
        CASE WHEN (SELECT claim_digest FROM #{@consumer_groups_table} cg WHERE cg.id = #{@offsets_table}.consumer_group_id) = #{db.literal(rule.digest)}
        THEN #{pending_position_sql(rule, after)} ELSE #{after} END
      SQL
    end

    # Move a claimed offset's cursor to +position+ and release it: what
    # {#ack} and {#ack_and_delete} do. Nothing once the offset has moved on
    # from +version+, or for a group that isn't registered.
    #
    # @return [Integer] offsets updated (0 or 1)
    def advance_claimed_offset(group_id, offset_id:, version:, position:)
      rule = @pending_rules[group_id]
      update_rows(static_statement([:ack, rule&.digest]) { <<~SQL }, group_id:, offset_id:, version:, position:)
        UPDATE #{@offsets_table}
        SET last_position = :position, next_position = #{next_position_sql(rule, ':position')},
            claimed = 0, claimed_at = NULL, claimed_by = NULL
        WHERE id = :offset_id AND version = :version
          AND consumer_group_id = (SELECT id FROM #{@consumer_groups_table} WHERE group_id = :group_id)
      SQL
    end

    # Log each type +rule+ claims that +row+'s previous rule didn't, with
    # messages after the group's +start_position+ (see
    # {#reclaim_consumer_groups}). Nothing for a row with no previous types.
    def warn_claimed_types_in_log(group_id, row, rule)
      return unless row[:claim_types]

      (rule.types - JSON.parse(row[:claim_types])).each do |type|
        next unless db[@messages_table].where(message_type: type)
          .where { position > row[:start_position] }.get(1)

        logger.warn "Sourced: consumer group #{group_id} now claims #{type}, which has messages in the log " \
                    "already: those after each partition's cursor will be processed. For a new reaction " \
                    'with side effects, use a new reactor with start_from :now; for a projector, reset ' \
                    'the group to apply the handler to all history.'
      end
    end

    # Mark a group's unmarked offsets with what's pending under +rule+, a
    # rule the group just took (ex. with a type it didn't claim): messages of
    # new types already in the log included.
    def mark_pending_under(cg_id, rule)
      db[@offsets_table].where(consumer_group_id: cg_id, next_position: nil)
        .update(next_position: pending_position_sql(rule, "#{@offsets_table}.last_position"))
    end

    # @param rule [ClaimRule]
    # @param after [String] SQL for the position
    # @return [Sequel::LiteralString] the first pending message's position for
    #   the offsets row being updated, or NULL
    def pending_position_sql(rule, after)
      Sequel.lit(
        "(SELECT MIN(mkp.message_position) " \
        "#{pending_messages_sql("#{@offsets_table}.id", after, rule.types, rule.partition_by)})"
      )
    end

    # Claim the unclaimed partition with the earliest pending message
    # (+next_position+), one probe of the partial pending index.
    #
    # @param cg_id [Integer] consumer group internal ID
    # @param worker_id [String] claiming worker identifier
    # @param skip [Array<Integer>] offset ids not to claim
    # @return [Hash, nil] +{ offset_id:, partition_key:, last_position:, replay_until:, version: }+ or nil
    def find_and_claim_partition(cg_id, worker_id, skip: [])
      # The skipped ids are one JSON array, so the statement is the same for any number.
      binds = skip.empty? ? { cg_id: } : { cg_id:, skip: JSON.dump(skip) }
      row = select_first(static_statement([:next_claimable_offset, skip.empty?]) { <<~SQL }, binds)
        SELECT id, partition_key, last_position, replay_until, version
        FROM #{@offsets_table}
        WHERE consumer_group_id = :cg_id
          AND claimed = 0
          AND next_position IS NOT NULL
          #{'AND id NOT IN (SELECT value FROM json_each(:skip))' unless skip.empty?}
        ORDER BY next_position
        LIMIT 1
      SQL

      return nil unless row

      offset_id, partition_key, last_position, replay_until, version = row
      updated = update_rows(static_statement(:claim_offset) { <<~SQL }, offset_id:, version:, now: Time.now.iso8601, worker_id:)
        UPDATE #{@offsets_table} SET claimed = 1, claimed_at = :now, claimed_by = :worker_id, version = :version + 1
        WHERE id = :offset_id AND claimed = 0 AND version = :version
      SQL

      # Lost the race to a sibling worker between SELECT and UPDATE.
      return nil if updated == 0

      { offset_id:, partition_key:, last_position:, replay_until:, version: version + 1 }
    end

    # A claim selector's partition keys: one offset per tuple of their values.
    #
    # @return [Array<String>] sorted
    def claim_keys(selector)
      keys = selector.parts.map(&:keys).uniq
      if keys.size > 1
        raise ArgumentError, "#{selector.inspect} can't be claimed: its parts must all have the same partition keys"
      end
      raise ArgumentError, "#{selector.inspect} can't be claimed: it has no partition keys" if keys.first.empty?
      unless selector.parts.all? { |p| p.values.empty? }
        raise ArgumentError, "#{selector.inspect} can't be claimed: claims bind its keys to each partition's values"
      end

      keys.first.map(&:to_s)
    end

    # The messages +selector+ selects, in position order.
    #
    # @param selector [Selector] bound
    # @param after [Integer, nil] exclusive
    # @param through [Integer, nil] inclusive
    # @return [Array<PositionedMessage>]
    def select_messages(selector, after: nil, through: nil, limit: nil, order: :asc, key_pair_index: nil)
      binds = {}
      sql = messages_sql(selector, binds, after:, through:, limit:, order:, key_pair_index:)
      return Plumb::BLANK_ARRAY unless sql

      select_rows(statement(sql), binds).map { |row| deserialize_values(*row) }
    end

    # The query {#select_messages} runs, or nil when the selector can select
    # nothing. Adds its values to +binds+.
    def messages_sql(selector, binds, after: nil, through: nil, limit: nil, order: :asc, key_pair_index: nil)
      candidates, filter = selector_sql(selector, binds, after:, through:, key_pair_index:, limit:, order:)
      return unless candidates

      sql = <<~SQL
        SELECT #{MESSAGE_COLUMNS}
        FROM #{@messages_table} m
        WHERE m.position IN (#{candidates})
          AND (#{filter})
        ORDER BY m.position #{order == :desc ? 'DESC' : 'ASC'}
      SQL
      sql += " LIMIT #{bind(binds, limit)}" if limit
      sql
    end

    # SQL for what +selector+ selects within a position range: the union of
    # each part's candidate positions, and the OR of each part's condition over
    # candidate messages +m+. Candidates are pooled, so each condition must hold
    # only for messages its part selects.
    #
    # Keyed parts' candidates come from the (key_pair_id, message_position)
    # index, so a read costs the partition's messages, not the log's. Keyless
    # parts' come from the message_type index and are their matches, so they
    # take +limit+.
    #
    # Values (key pair ids, positions, the limit) are placeholders, added to
    # +binds+ (see {#bind}): the SQL is the same for every read of the same
    # shape, so it's prepared once. Types and key names are part of the SQL.
    #
    # @param binds [Hash{Symbol => Object}]
    # @param key_pair_index [Hash{Array(String, String) => Integer}, nil] ids by
    #   [name, value]; looked up when nil
    # @return [Array(String, String), nil] candidates and condition, or nil when
    #   the selector can select nothing
    def selector_sql(selector, binds, after: nil, through: nil, key_pair_index: nil, limit: nil, order: :asc)
      key_pair_index ||= key_pair_index_for(selector)
      candidates = []
      conditions = []

      selector.parts.each do |part|
        types_list = part.type_names.map { |t| db.literal(t) }.join(', ')

        if part.keys.empty?
          sql = <<~SQL
            SELECT position FROM #{@messages_table}
            WHERE message_type IN (#{types_list})#{position_range_sql('position', after, through, binds)}
          SQL
          if limit
            sql = "SELECT position FROM (#{sql} ORDER BY position #{order == :desc ? 'DESC' : 'ASC'} LIMIT #{bind(binds, limit)})"
          end
          candidates << sql
          conditions << "m.message_type IN (#{types_list})"
          next
        end

        kp_ids = part.values.filter_map { |name, value| key_pair_index[[name.to_s, value]] }
        next if kp_ids.empty?

        kp_ids_list = kp_ids.map { |id| bind(binds, id) }.join(', ')
        candidates << <<~SQL
          SELECT message_position AS position FROM #{@message_key_pairs_table}
          WHERE key_pair_id IN (#{kp_ids_list})#{position_range_sql('message_position', after, through, binds)}
        SQL
        conditions << partition_filter_sql(kp_ids_list, part.keys, part.type_names, own_candidates: selector.parts.size == 1)
      end

      return nil if candidates.empty?

      [candidates.join(' UNION ALL '), conditions.map { |c| "(#{c})" }.join(' OR ')]
    end

    # Add +value+ to +binds+ under the next free name.
    #
    # @return [String] its placeholder, ex. +":b0"+
    def bind(binds, value)
      name = :"b#{binds.size}"
      binds[name] = value
      ":#{name}"
    end

    # +sql+ with its placeholders replaced by the literals of +binds+' values
    # (quoted strings left as they are), ex. for +EXPLAIN QUERY PLAN+.
    #
    # @return [String]
    def inline_binds(sql, binds)
      sql.gsub(/'(?:[^']|'')*'|:(\w+)/) { Regexp.last_match(1) ? db.literal(binds.fetch(Regexp.last_match(1).to_sym)) : Regexp.last_match(0) }
    end

    # @return [String] an AND clause bounding +column+, or an empty string
    def position_range_sql(column, after, through, binds)
      sql = +''
      sql << " AND #{column} > #{bind(binds, after)}" if after
      sql << " AND #{column} <= #{bind(binds, through)}" if through
      sql
    end

    # Ids of the key_pairs a selector's parts are bound to that exist, in one query.
    #
    # @return [Hash{Array(String, String) => Integer}] ids by [name, value]
    def key_pair_index_for(selector)
      pairs = selector.parts.flat_map { |p| p.values.map { |name, value| [name.to_s, value] } }.uniq
      return {} if pairs.empty?

      binds = {}
      or_clauses = pairs.map { |n, v| "(name = #{bind(binds, n)} AND value = #{bind(binds, v)})" }
      select_rows(statement("SELECT id, name, value FROM #{@key_pairs_table} WHERE #{or_clauses.join(' OR ')}"), binds)
        .to_h { |id, name, value| [[name, value], id] }
    end

    # A keyed part's condition, over candidate messages +m+: the message
    # carries at least one of the part's key_pairs, and none of its keys with
    # another value (including one whose key_pair didn't exist when the ids
    # were resolved). With +own_candidates+ (every candidate is the part's, so
    # carries one of its key_pairs) the first half is left out.
    #
    # @param kp_ids_list [String] SQL for the part's key_pairs that exist
    # @param attr_names [Array<Symbol, String>] all the part's keys
    def partition_filter_sql(kp_ids_list, attr_names, handled_types, own_candidates: false)
      names_list = attr_names.map { |n| db.literal(n.to_s) }.join(', ')
      types_list = handled_types.map { |t| db.literal(t) }.join(', ')
      carries = own_candidates ? '' : <<~SQL
        AND EXISTS (
          SELECT 1 FROM #{@message_key_pairs_table} own
          WHERE own.message_position = m.position AND own.key_pair_id IN (#{kp_ids_list})
        )
      SQL

      <<~SQL
        m.message_type IN (#{types_list})
          #{carries}
          AND NOT EXISTS (
            SELECT 1 FROM #{@message_key_pairs_table} mkp
            JOIN #{@key_pairs_table} kp ON kp.id = mkp.key_pair_id
            WHERE mkp.message_position = m.position
              AND kp.name IN (#{names_list})
              AND mkp.key_pair_id NOT IN (#{kp_ids_list})
          )
      SQL
    end

    # Whether a message the guard's selector selects was appended after its
    # +last_position+.
    #
    # @param guard [ConsistencyGuard]
    # @return [Boolean]
    # @raise [Selector::UnboundKeyError] for a selector with unbound keys
    def check_conflicts(guard)
      guard.selector.bound!
      binds = {}
      candidates, filter = selector_sql(guard.selector, binds, after: guard.last_position)
      return false unless candidates

      # Joined rather than IN, so the scan stops at the first match instead of
      # collecting every candidate position first.
      sql = <<~SQL
        SELECT 1 FROM (#{candidates}) pk
        JOIN #{@messages_table} m ON m.position = pk.position
        WHERE #{filter}
        LIMIT 1
      SQL
      !select_first(statement(sql), binds).nil?
    end

    # Deserialize a database row into a {PositionedMessage}.
    # The codec resolves the message class from the registry and decodes the
    # whole message: columns and JSON blobs alike.
    #
    # @param row [Hash] database row with :position, :message_id, :message_type, :causation_id, :correlation_id, :payload, :metadata, :tags, :created_at
    # @return [PositionedMessage]
    # @raise [Sourced::Message::UnknownMessageError] if the row's message type isn't registered
    # @raise [MessageCodec::DecodeError] if the stored message no longer satisfies its schema
    def deserialize(row)
      deserialize_values(
        row[:position], row[:message_id], row[:message_type], row[:causation_id], row[:correlation_id],
        row[:payload], row[:metadata], row[:tags], row[:created_at]
      )
    end

    # {#deserialize} for a row of {MESSAGE_COLUMNS}' values, in order.
    def deserialize_values(position, message_id, message_type, causation_id, correlation_id, payload, metadata, tags, created_at)
      # Compacted: a NULL column is an absent attribute, which the message defaults,
      # not a nil the decoder would reject.
      msg = message_codec.decode({
        id: message_id,
        type: message_type,
        causation_id: causation_id,
        correlation_id: correlation_id,
        created_at: created_at,
        metadata: metadata ? JSON.parse(metadata) : nil,
        tags: tags ? JSON.parse(tags) : nil,
        payload: JSON.parse(payload)
      }.compact)

      PositionedMessage.new(msg, position)
    end

    # The name +sql+ runs under as a prepared statement: registered with the
    # database on first use (named by the store's prefix and the SQL's digest,
    # as the database may be shared), prepared by Sequel's SQLite adapter once
    # per connection and reused, with its +:name+ placeholders bound on each
    # execution. Sequel closes a connection's statements on DDL and when it
    # disconnects.
    #
    # Registered as a {PreparedSQL}: Sequel's +Dataset#prepare+ takes datasets,
    # not literal SQL with named placeholders.
    #
    # Called holding @statements_lock.
    #
    # @param sql [String] with +:name+ placeholders for its values
    # @return [Symbol]
    def prepare(sql)
      @statements[sql] ||= begin
        name = :"#{@prefix}_#{Digest::SHA256.hexdigest(sql)[0, 24]}"
        db.set_prepared_statement(name, PreparedSQL.new(prepared_sql: sql))
        name
      end
    end

    # A statement for SQL built per call (shaped by a selector): {#prepare}d
    # while the store holds fewer than {STATEMENTS_LIMIT}, else +sql+ itself,
    # which runs unprepared.
    #
    # @param sql [String] with +:name+ placeholders for its values
    # @return [Symbol, String]
    def statement(sql)
      warn = false
      prepared = @statements_lock.synchronize do
        next prepare(sql) if @statements.size < STATEMENTS_LIMIT || @statements.key?(sql)

        warn = !@statements_limit_warned
        @statements_limit_warned = true
        nil
      end
      logger.warn "Sourced::Store: #{STATEMENTS_LIMIT} statements prepared; running the rest unprepared" if warn
      prepared || sql
    end

    # The {#prepare}d statement for SQL built once, by +key+: for statements
    # whose text depends only on the store (its tables) and +key+. A bounded
    # set, so never past {STATEMENTS_LIMIT}.
    #
    # The SQL is built outside the lock, so the lock is held only while the
    # caches are read or written.
    #
    # @yieldreturn [String]
    # @return [Symbol]
    def static_statement(key)
      @statements_lock.synchronize { @static_statements[key] } || begin
        sql = yield.freeze
        @statements_lock.synchronize { @static_statements[key] ||= prepare(sql) }
      end
    end

    # Rows a SELECT returns, as Arrays of column values, without type
    # conversion. Its statement is reset after the read, also when the read
    # raises (ex. a busy error, or its task stopped in the busy handler's
    # wait): resetting ends its implicit read transaction, which a cached
    # statement left mid-step keeps, blocking checkpoints, until it next runs.
    #
    # @param stmt [Symbol, String] a statement's name, or SQL that runs
    #   unprepared (see {#statement})
    # @param binds [Hash{Symbol => Object}] values by placeholder name
    # @return [Array<Array>]
    def select_rows(stmt, binds = {})
      rows = nil
      db.execute(stmt, arguments: text_binds(binds)) do |result|
        rows = result.to_a
      ensure
        result.reset
      end
      rows
    end

    # @return [Array, nil] the first row of {#select_rows}
    def select_first(stmt, binds = {}) = select_rows(stmt, binds).first

    # Run an UPDATE, DELETE or INSERT (see {#select_rows}), in its turn among
    # the database's writes.
    #
    # @return [Integer] rows changed
    def update_rows(stmt, binds) = db.execute_dui(stmt, arguments: text_binds(binds))

    # Run an INSERT (see {#select_rows}), in its turn among the database's
    # writes.
    #
    # @return [Integer] the inserted row's id
    def insert_row(stmt, binds) = db.execute_insert(stmt, arguments: text_binds(binds))

    # +binds+ with binary (ASCII-8BIT) Strings as UTF-8. SQLite binds a
    # binary String as a BLOB, which never equals the TEXT the store holds,
    # and Ruby gives binary Strings for input read as bytes (ex. Rack's path
    # params). The store binds no BLOBs.
    #
    # @param binds [Hash{Symbol => Object}]
    # @return [Hash{Symbol => Object}] +binds+ itself when it holds none
    def text_binds(binds)
      return binds unless binds.any? { |_, v| String === v && v.encoding == Encoding::BINARY }

      binds.transform_values { |v| String === v && v.encoding == Encoding::BINARY ? v.dup.force_encoding(Encoding::UTF_8) : v }
    end

    # The id of the key pair +name+ = +value+, or nil when there's none.
    #
    # @return [Integer, nil]
    def find_key_pair_id(name, value)
      select_first(static_statement(:key_pair_id) { <<~SQL }, name:, value:)&.first
        SELECT id FROM #{@key_pairs_table} WHERE name = :name AND value = :value
      SQL
    end

    # The id of the key pair +name+ = +value+, inserted if it's new. Inside a
    # write transaction, so no other writer inserts it in between.
    #
    # @return [Integer]
    def key_pair_id(name, value)
      find_key_pair_id(name, value) || insert_row(static_statement(:insert_key_pair) { <<~SQL }, name:, value:)
        INSERT INTO #{@key_pairs_table} (name, value) VALUES (:name, :value)
      SQL
    end
  end
end
