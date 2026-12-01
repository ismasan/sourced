# frozen_string_literal: true

require 'json'
require 'time'

module Sourced
  class Store
    # Read-only queries for finding messages in a store's log, for tools like
    # an admin dashboard. They read what's stored (key pairs, message types),
    # never what message classes declare: tags, and types whose classes are
    # gone, are only known to the store.
    #
    # Not part of {Config::StoreInterface}: the runtime doesn't use it.
    #
    # @example
    #   store.search.key_names                       # => ["document_id", "user_id"]
    #   store.search.key_values('document_id', prefix: 'd1')
    #   # => [#<data KeyValue name="document_id", value="d1", count=12, …>, …]
    #   store.search.locate('d1')                    # what is "d1"?
    class Search
      # Messages counted per key value, run or cause, at most: a count of the
      # cap with +count_capped+ reads as "1000+".
      COUNT_CAP = 1000

      # {#key_values} ranks values by recency only when a prefix matches at
      # most this many: each candidate costs an index probe.
      RECENT_CANDIDATES_CAP = 5000

      ORDERS = %i[value recent].freeze

      # Sorts after any character a value can hold, so a prefix's values are
      # those from the prefix up to the prefix followed by it.
      PREFIX_END = "\u{10FFFF}"

      # What a message's class can't be found or decode from raises: such a
      # row is still a result, with no +message+.
      UNDECODABLE = [
        Sourced::Message::UnknownMessageError,
        Sourced::Message::Codec::DecodeError,
        Sourced::Message::Codec::UnregisteredTypeError
      ].freeze

      ROW_COLUMNS = 'position, message_id, message_type, causation_id, correlation_id, payload, metadata, tags, created_at'

      # A key's value, with how many messages carry it (up to {COUNT_CAP}) and
      # the position of the newest one.
      KeyValue = Data.define(:name, :value, :count, :count_capped, :last_position)

      # A stored message as stored: +payload+, +metadata+ and +tags+ parsed
      # from JSON (String keys), +created_at+ a Time. +message+ is the decoded
      # {PositionedMessage}, or nil when its type isn't registered in this
      # process or it no longer fits its class.
      Row = Data.define(
        :position, :message_id, :message_type, :causation_id, :correlation_id,
        :payload, :metadata, :tags, :created_at, :message
      )

      # How many messages matched (up to {COUNT_CAP}), and the first and last
      # positions among them.
      Matches = Data.define(:count, :count_capped, :first_position, :last_position)

      # What {#locate} found for a string, each nil (or empty) when nothing
      # matched:
      # - +message+: the message with that id ({Row})
      # - +at_position+: the message at that position, for a number ({Row})
      # - +run+: the messages correlated under that id ({Matches})
      # - +caused+: the messages +message+ caused ({Matches})
      # - +keys+: the keys holding that value ({KeyValue}s)
      # - +message_type+: the string, when messages of that type exist
      Location = Data.define(:query, :message, :at_position, :run, :caused, :keys, :message_type) do
        def empty? = [message, at_position, run, caused, message_type].none? && keys.empty?
      end

      # @param db [Sequel::Database]
      # @param tables [#messages_table, #key_pairs_table, #message_key_pairs_table]
      #   the store's table names (its {Installer})
      # @param decode [#call] a stored row's message (see {Store#deserialize})
      def initialize(db, tables, decode:)
        @db = db
        @messages_table = tables.messages_table
        @key_pairs_table = tables.key_pairs_table
        @message_key_pairs_table = tables.message_key_pairs_table
        @decode = decode
      end

      # The names of the keys messages are indexed by (references and tags),
      # in order. Leaves out the reserved message id key. A name is listed
      # while its key pairs exist, which can outlive their messages until
      # the store's housekeeping prunes them.
      #
      # @return [Array<String>]
      def key_names
        @db.fetch(distinct_sql(@key_pairs_table, :name)).map { |row| row[:value] }.reject { |name| name == IdPartition::KEY }
      end

      # The types of the messages in the log, in order.
      #
      # @return [Array<String>]
      def message_types
        @db.fetch(distinct_sql(@messages_table, :message_type)).map { |row| row[:value] }
      end

      # Values of the key +name+ starting with +prefix+ (case-sensitive), each
      # with its message count and newest position. Values whose messages
      # were all deleted are left out.
      #
      # With +order: :value+, in value order (so an exact match comes first).
      # With +order: :recent+, newest first, when the prefix matches at most
      # {RECENT_CANDIDATES_CAP} values; in value order otherwise (a longer
      # prefix narrows it down).
      #
      # @param name [String, Symbol]
      # @param prefix [String]
      # @param limit [Integer]
      # @param order [Symbol] +:value+ or +:recent+
      # @return [Array<KeyValue>]
      # @raise [ArgumentError] for an unknown order
      def key_values(name, prefix: '', limit: 10, order: :value)
        raise ArgumentError, "order must be one of #{ORDERS.inspect}, got #{order.inspect}" unless ORDERS.include?(order)

        params = { name: name.to_s, prefix: prefix.to_s, prefix_end: "#{prefix}#{PREFIX_END}", limit: }
        recent = order == :recent && candidates_within?(params, RECENT_CANDIDATES_CAP)
        order_by = recent ? 'last_position DESC' : 'value'

        key_value_rows(<<~SQL, order_by, params)
          SELECT kp.id, kp.name, kp.value, #{last_position_sql('kp.id')} AS last_position
          FROM #{@key_pairs_table} kp
          WHERE #{candidates_condition(params)} AND last_position IS NOT NULL
          ORDER BY #{order_by}
          LIMIT :limit
        SQL
      end

      # What a pasted string is, without knowing what kind of id it is: a
      # message id, a position, a correlation id, a value under any key, or
      # a message type (see {Location}). Whitespace around it is ignored.
      #
      # What a message caused is found in its run after it (+correlate+ copies
      # the correlation id), so a message given a causation id by hand,
      # without +correlate+, or appended before its cause, isn't found.
      #
      # @param string [String]
      # @return [Location]
      def locate(string)
        query = string.to_s.strip
        if query.empty?
          return Location.new(query:, message: nil, at_position: nil, run: nil, caused: nil, keys: [], message_type: nil)
        end

        message = row_where('message_id = ?', query)
        Location.new(
          query:,
          message:,
          at_position: query.match?(/\A\d+\z/) ? row_where('position = ?', Integer(query, 10)) : nil,
          run: run(query),
          caused: message && caused(message),
          keys: keys_holding(query),
          message_type: @db.fetch("SELECT 1 FROM #{@messages_table} WHERE message_type = ? LIMIT 1", query).first && query
        )
      end

      private

      # Distinct values of a column, one index probe each (a loose index
      # scan: +SELECT DISTINCT+ reads every index entry), as +value+.
      def distinct_sql(table, column)
        <<~SQL
          WITH RECURSIVE found(value) AS (
            SELECT MIN(#{column}) FROM #{table}
            UNION ALL
            SELECT (SELECT MIN(#{column}) FROM #{table} WHERE #{column} > found.value)
            FROM found WHERE found.value IS NOT NULL
          )
          SELECT value FROM found WHERE value IS NOT NULL
        SQL
      end

      # The newest position carrying a key pair, nil once its messages are gone.
      def last_position_sql(key_pair_id)
        "(SELECT MAX(message_position) FROM #{@message_key_pairs_table} WHERE key_pair_id = #{key_pair_id})"
      end

      # {KeyValue}s for the key pairs +top_sql+ selects (+id+, +name+,
      # +value+, +last_position+). They're chosen first (MATERIALIZED), so
      # only those are counted: flattened, SQLite counts every candidate
      # before sorting.
      def key_value_rows(top_sql, order_by, params, with: nil)
        sql = <<~SQL
          WITH #{"RECURSIVE #{with}, " if with}top AS MATERIALIZED (#{top_sql})
          SELECT top.name, top.value, top.last_position,
            (SELECT COUNT(*) FROM (
              SELECT 1 FROM #{@message_key_pairs_table} WHERE key_pair_id = top.id LIMIT #{COUNT_CAP + 1}
            )) AS count
          FROM top
          ORDER BY #{order_by}
        SQL

        @db.fetch(sql, params).map do |row|
          KeyValue.new(
            name: row[:name],
            value: row[:value],
            count: [row[:count], COUNT_CAP].min,
            count_capped: row[:count] > COUNT_CAP,
            last_position: row[:last_position]
          )
        end
      end

      # The key pairs {#key_values} considers: the name's, within the prefix's
      # range (a range, not +LIKE+, so +%+ and +_+ are plain characters).
      def candidates_condition(params)
        params[:prefix].empty? ? 'kp.name = :name' : 'kp.name = :name AND kp.value >= :prefix AND kp.value < :prefix_end'
      end

      def candidates_within?(params, cap)
        sql = <<~SQL
          SELECT COUNT(*) AS count FROM (
            SELECT 1 FROM #{@key_pairs_table} kp WHERE #{candidates_condition(params)} LIMIT #{Integer(cap) + 1}
          )
        SQL
        @db.fetch(sql, params).get(:count) <= cap
      end

      # Every key holding +value+, one (name, value) index probe per key name.
      def keys_holding(value)
        names = <<~SQL.chomp
          names(value) AS (
            SELECT MIN(name) FROM #{@key_pairs_table}
            UNION ALL
            SELECT (SELECT MIN(name) FROM #{@key_pairs_table} WHERE name > names.value)
            FROM names WHERE names.value IS NOT NULL
          )
        SQL
        key_value_rows(<<~SQL, 'name', { value:, id_key: IdPartition::KEY }, with: names)
          SELECT kp.id, kp.name, kp.value, #{last_position_sql('kp.id')} AS last_position
          FROM #{@key_pairs_table} kp
          WHERE kp.name IN (SELECT value FROM names WHERE value IS NOT NULL AND value <> :id_key)
            AND kp.value = :value
            AND last_position IS NOT NULL
        SQL
      end

      # The messages correlated under +correlation_id+, from its index.
      def run(correlation_id)
        matches(<<~SQL, id: correlation_id)
          SELECT
            (SELECT COUNT(*) FROM (
              SELECT 1 FROM #{@messages_table} WHERE correlation_id = :id LIMIT #{COUNT_CAP + 1}
            )) AS count,
            (SELECT MIN(position) FROM #{@messages_table} WHERE correlation_id = :id) AS first_position,
            (SELECT MAX(position) FROM #{@messages_table} WHERE correlation_id = :id) AS last_position
        SQL
      end

      # The messages +row+ caused, read from its run after it (they're
      # appended after their cause), in one pass up to the cap: each
      # candidate's causation_id is read from its row. The last position
      # takes a second pass only when the count is capped.
      def caused(row)
        caused_by = 'correlation_id = :correlation_id AND position > :position AND causation_id = :id'
        params = { id: row.message_id, correlation_id: row.correlation_id, position: row.position }
        found = @db.fetch(<<~SQL, params).first
          SELECT COUNT(*) AS count, MIN(position) AS first_position, MAX(position) AS last_position FROM (
            SELECT position FROM #{@messages_table} WHERE #{caused_by} ORDER BY position LIMIT #{COUNT_CAP + 1}
          )
        SQL
        if found[:count] > COUNT_CAP
          found[:last_position] = @db.fetch("SELECT MAX(position) AS last FROM #{@messages_table} WHERE #{caused_by}", params).get(:last)
        end
        to_matches(found)
      end

      def matches(sql, params) = to_matches(@db.fetch(sql, params).first)

      def to_matches(row)
        return if row[:count].zero?

        Matches.new(
          count: [row[:count], COUNT_CAP].min,
          count_capped: row[:count] > COUNT_CAP,
          first_position: row[:first_position],
          last_position: row[:last_position]
        )
      end

      def row_where(condition, value)
        row = @db.fetch("SELECT #{ROW_COLUMNS} FROM #{@messages_table} WHERE #{condition} LIMIT 1", value).first
        row && to_row(row)
      end

      def to_row(row)
        Row.new(
          position: row[:position],
          message_id: row[:message_id],
          message_type: row[:message_type],
          causation_id: row[:causation_id],
          correlation_id: row[:correlation_id],
          payload: JSON.parse(row[:payload]),
          metadata: row[:metadata] ? JSON.parse(row[:metadata]) : {},
          tags: row[:tags] ? JSON.parse(row[:tags]) : {},
          created_at: Time.iso8601(row[:created_at]),
          message: decode(row)
        )
      end

      def decode(row)
        @decode.call(row)
      rescue *UNDECODABLE
        nil
      end
    end
  end
end
