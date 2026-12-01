# frozen_string_literal: true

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
    class Search
      # Messages counted per key value, at most: a count of the cap with
      # +count_capped+ reads as "1000+".
      VALUE_COUNT_CAP = 1000

      # {#key_values} ranks values by recency only when a prefix matches at
      # most this many: each candidate costs an index probe.
      RECENT_CANDIDATES_CAP = 5000

      ORDERS = %i[value recent].freeze

      # Sorts after any character a value can hold, so a prefix's values are
      # those from the prefix up to the prefix followed by it.
      PREFIX_END = "\u{10FFFF}"

      # A key's value, with how many messages carry it (up to
      # {VALUE_COUNT_CAP}) and the position of the newest one.
      KeyValue = Data.define(:name, :value, :count, :count_capped, :last_position)

      # @param db [Sequel::Database]
      # @param tables [#messages_table, #key_pairs_table, #message_key_pairs_table]
      #   the store's table names (its {Installer})
      def initialize(db, tables)
        @db = db
        @messages_table = tables.messages_table
        @key_pairs_table = tables.key_pairs_table
        @message_key_pairs_table = tables.message_key_pairs_table
      end

      # The names of the keys messages are indexed by (references and tags),
      # in order. Leaves out the reserved message id key. A name is listed
      # while its key pairs exist, which can outlive their messages until
      # the store's housekeeping prunes them.
      #
      # @return [Array<String>]
      def key_names
        distinct(@key_pairs_table, :name).reject { |name| name == IdPartition::KEY }
      end

      # The types of the messages in the log, in order.
      #
      # @return [Array<String>]
      def message_types
        distinct(@messages_table, :message_type)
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

        params = { name: name.to_s, prefix: prefix.to_s, prefix_end: "#{prefix}#{PREFIX_END}", limit:, cap: VALUE_COUNT_CAP }
        recent = order == :recent && candidates_within?(params, RECENT_CANDIDATES_CAP)

        order_by = recent ? 'last_position DESC' : 'value'
        # The values are chosen first (MATERIALIZED), so only those returned
        # are counted: flattened, SQLite counts every candidate before sorting.
        sql = <<~SQL
          WITH top AS MATERIALIZED (
            SELECT kp.id, kp.value,
              (SELECT MAX(message_position) FROM #{@message_key_pairs_table} WHERE key_pair_id = kp.id) AS last_position
            FROM #{@key_pairs_table} kp
            WHERE #{candidates_condition(params)} AND last_position IS NOT NULL
            ORDER BY #{order_by}
            LIMIT :limit
          )
          SELECT top.value, top.last_position,
            (SELECT COUNT(*) FROM (
              SELECT 1 FROM #{@message_key_pairs_table} WHERE key_pair_id = top.id LIMIT :cap + 1
            )) AS count
          FROM top
          ORDER BY #{order_by}
        SQL

        @db.fetch(sql, params).map do |row|
          KeyValue.new(
            name: params[:name],
            value: row[:value],
            count: [row[:count], VALUE_COUNT_CAP].min,
            count_capped: row[:count] > VALUE_COUNT_CAP,
            last_position: row[:last_position]
          )
        end
      end

      private

      # A column's distinct values, one index probe each (a loose index scan:
      # +SELECT DISTINCT+ reads every index entry).
      def distinct(table, column)
        sql = <<~SQL
          WITH RECURSIVE found(value) AS (
            SELECT MIN(#{column}) FROM #{table}
            UNION ALL
            SELECT (SELECT MIN(#{column}) FROM #{table} WHERE #{column} > found.value)
            FROM found WHERE found.value IS NOT NULL
          )
          SELECT value FROM found WHERE value IS NOT NULL
        SQL
        @db.fetch(sql).map { |row| row[:value] }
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
    end
  end
end
