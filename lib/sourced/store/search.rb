# frozen_string_literal: true

require 'json'
require 'time'
require 'sourced/store/search/query'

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

      # A group's matches are read from its smallest condition (a key pair,
      # its run or its types) and sorted by time when that condition has at
      # most this many messages. Otherwise they're looked for among the
      # newest {TIME_WINDOW} messages (by the created_at index), which holds
      # enough of them when they're dense; when it doesn't (ex. a big import
      # dated long ago), the smallest condition's messages are sorted anyway.
      DRIVER_SORT_CAP = 2000

      # How many of the newest messages a group with only big conditions is
      # first looked for in (see {DRIVER_SORT_CAP}).
      TIME_WINDOW = 20_000

      # A group's conditions are compared by their message counts up to this
      # many (an index count, ~0.5 ms each), to pick the one to read from.
      CONDITION_COUNT_CAP = 20_000

      # Matches counted by {#count}, at most: a count of the cap with
      # +capped+ reads as "10,000+".
      RESULT_COUNT_CAP = 10_000

      # {#facets} counts within the newest this many matches.
      FACET_WINDOW = 5000

      # A message's created_at instant, as the created_at index has it.
      CREATED_AT = "unixepoch(m.created_at, 'subsec')"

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
      # from JSON (String keys), +created_at+ a Time, +keys+ the key names and
      # values it's indexed under (references and tags, whatever its class
      # declares now; without the message id key), in name order. +message+
      # is the decoded {PositionedMessage}, or nil when its type isn't
      # registered in this process or it no longer fits its class.
      Row = Data.define(
        :position, :message_id, :message_type, :causation_id, :correlation_id,
        :payload, :metadata, :tags, :created_at, :keys, :message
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
        @created_at_index = "idx_#{tables.prefix}_ccc_created_at"
        @correlation_index = "idx_#{tables.prefix}_ccc_correlation_id"
        @message_type_index = "idx_#{tables.prefix}_ccc_message_type"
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

      # A page of the messages +query+ matches, newest first by created_at,
      # then position. With +before:+, the page older than a cursor or
      # time; with +after:+, the page newer than it (still newest first).
      # Jump to a time with +before: time+.
      #
      # @param query [Query]
      # @param before [Cursor, Time, nil]
      # @param after [Cursor, Time, nil]
      # @param limit [Integer]
      # @return [Page]
      # @raise [ArgumentError] for an invalid query, or both +before:+ and +after:+
      def page(query, before: nil, after: nil, limit: 50)
        raise ArgumentError, "invalid query: #{query.errors.inspect}" unless query.valid?
        raise ArgumentError, 'pass before: or after:, not both' if before && after

        groups = plan_groups(query).compact
        cursor = to_cursor(before || after)
        direction = after ? :asc : :desc
        found = matching(groups, query, cursor:, direction:, limit: limit + 1)
        more = found.size > limit
        found = found.first(limit)
        found.reverse! if direction == :asc

        newest = found.first && Cursor.new(at_ms: found.first[:at_ms], position: found.first[:position])
        oldest = found.last && Cursor.new(at_ms: found.last[:at_ms], position: found.last[:position])
        # The side the page was read towards is known from the extra row; the
        # other side is probed, except for the first page (nothing is newer).
        older = if direction == :desc
                  oldest if more
                else
                  from = oldest || cursor
                  from if any?(groups, query, from, :desc)
                end
        newer = if direction == :asc
                  newest if more
                elsif cursor
                  from = newest || cursor
                  from if any?(groups, query, from, :asc)
                end

        Page.new(rows: rows_at(found.map { |f| f[:position] }), older:, newer:)
      end

      # How many messages +query+ matches, and each of its groups on its own
      # (in order), each up to {RESULT_COUNT_CAP}. A group costs at most its
      # smallest condition's messages, or the query's time range's when
      # that's smaller.
      #
      # @param query [Query]
      # @return [Count]
      # @raise [ArgumentError] for an invalid query
      def count(query)
        raise ArgumentError, "invalid query: #{query.errors.inspect}" unless query.valid?

        range = range_count(query)
        sqls = plan_groups(query).map { |plan| plan && group_count_sql(plan, query, range) }
        counts = sqls.map { |sql| sql ? to_count(@db.fetch("SELECT COUNT(*) AS count FROM (#{sql})").get(:count)) : to_count(0) }
        live = sqls.compact
        total = case live.size
                when 0 then to_count(0)
                when 1 then counts[sqls.index(live.first)]
                else
                  # Exact unless a group is capped, and then the union is
                  # over the cap too.
                  union = live.map { |sql| "SELECT * FROM (#{sql})" }.join(' UNION ')
                  to_count(@db.fetch("SELECT COUNT(*) AS count FROM (#{union})").get(:count))
                end

        Count.new(count: total.count, capped: total.capped, groups: query.groups.empty? ? [] : counts)
      end

      # Counts per message type (+by: :type+) or per value of a key (+by:+
      # its name) among up to {FACET_WINDOW} of the newest messages +query+
      # matches (newest by position, read along an index with no sort by
      # time), most first. +sampled+ when it matches more than that.
      #
      # @param query [Query]
      # @param by [:type, String, Symbol]
      # @param limit [Integer] values listed
      # @return [Facets]
      # @raise [ArgumentError] for an invalid query
      def facets(query, by:, limit: 10)
        raise ArgumentError, "invalid query: #{query.errors.inspect}" unless query.valid?

        found = sample(plan_groups(query).compact, query, FACET_WINDOW + 1)
        positions = found.first(FACET_WINDOW)
        Facets.new(
          by:,
          counts: positions.empty? ? [] : facet_counts(positions, by, limit),
          window: positions.size,
          sampled: found.size > FACET_WINDOW
        )
      end

      private

      # A group's plan: its key pair ids, and the condition with the fewest
      # messages (+driver+, nil for a group with no conditions), their count
      # (up to {CONDITION_COUNT_CAP} + 1) and whether it's at most
      # {DRIVER_SORT_CAP} (+small+).
      GroupPlan = Data.define(:key_pair_ids, :types, :correlation_id, :driver, :driver_count, :small)

      # A plan per group, in order, nil for a group that can't match anything
      # (one with a key pair that was never indexed). No groups is one group
      # matching everything.
      def plan_groups(query)
        groups = query.groups.empty? ? [Group.new] : query.groups
        pairs = groups.flat_map { |g| g.keys.map { |name, value| [name.to_s, value.to_s] } }.uniq
        ids = key_pair_ids(pairs)

        groups.map do |group|
          kp_ids = group.keys.map { |name, value| ids[[name.to_s, value.to_s]] }
          next if kp_ids.include?(nil)

          plan = GroupPlan.new(key_pair_ids: kp_ids.uniq, types: group.types, correlation_id: group.correlation_id, driver: nil, driver_count: nil, small: false)
          driver, count = smallest_condition(plan)
          plan.with(driver:, driver_count: count, small: !driver.nil? && count <= DRIVER_SORT_CAP)
        end
      end

      def key_pair_ids(pairs)
        return {} if pairs.empty?

        clauses = pairs.map { |name, value| "(name = #{@db.literal(name)} AND value = #{@db.literal(value)})" }
        @db.fetch("SELECT id, name, value FROM #{@key_pairs_table} WHERE #{clauses.join(' OR ')}")
          .to_h { |row| [[row[:name], row[:value]], row[:id]] }
      end

      # The group's condition with the fewest messages, and their count (up
      # to {CONDITION_COUNT_CAP} + 1), in one query; nil without conditions.
      def smallest_condition(plan)
        candidates = plan.key_pair_ids.map { |id| [[:key_pair, id], "SELECT 1 FROM #{@message_key_pairs_table} WHERE key_pair_id = #{@db.literal(id)}"] }
        if plan.correlation_id
          candidates << [[:correlation], "SELECT 1 FROM #{@messages_table} WHERE correlation_id = #{@db.literal(plan.correlation_id)}"]
        end
        candidates << [[:types], "SELECT 1 FROM #{@messages_table} WHERE message_type IN #{@db.literal(plan.types)}"] if plan.types.any?
        return if candidates.empty?

        sql = candidates.map.with_index do |(_, rows), i|
          "SELECT #{i} AS i, (SELECT COUNT(*) FROM (#{rows} LIMIT #{Integer(CONDITION_COUNT_CAP) + 1})) AS count"
        end.join(' UNION ALL ')
        best = @db.fetch(sql).min_by { |row| row[:count] }
        [candidates[best[:i]].first, best[:count]]
      end

      def to_cursor(value)
        case value
        in nil | Cursor then value
        in Time
          at_ms = @db.get(Sequel.lit("CAST(round(unixepoch(?, 'subsec') * 1000) AS INTEGER)", value.iso8601(6)))
          Cursor.new(at_ms:, position: nil)
        else
          raise ArgumentError, "expected a Cursor or a Time, got #{value.inspect} (see Cursor.parse)"
        end
      end

      # +{position:, ts:}+ of the first +limit+ matches past +cursor+ in
      # +direction+ (+:desc+: older, newest first; +:asc+: newer, oldest
      # first). Each group is read and limited on its own, then merged.
      def matching(groups, query, cursor:, direction:, limit:)
        dir = direction == :desc ? 'DESC' : 'ASC'
        found = groups.flat_map { |plan| group_matches(plan, query, cursor, dir, limit) }.uniq { |f| f[:position] }
        found.sort_by! { |f| [f[:ts], f[:position]] }
        found.reverse! if direction == :desc
        found.first(limit)
      end

      def any?(groups, query, cursor, direction) = matching(groups, query, cursor:, direction:, limit: 1).any?

      # A group's first +limit+ matches: read from its small condition, or
      # looked for among the newest {TIME_WINDOW} messages and, when that
      # doesn't fill the limit, read from its smallest condition anyway.
      def group_matches(plan, query, cursor, dir, limit)
        return fetch_matches(group_sql(plan, query, cursor, dir, limit, driver: plan.driver)) if plan.driver.nil? || plan.small

        windowed = fetch_matches(group_sql(plan, query, cursor, dir, limit, driver: nil, window: TIME_WINDOW))
        return windowed if windowed.size >= limit || window_covers_all?(query, cursor, dir)

        fetch_matches(group_sql(plan, query, cursor, dir, limit, driver: plan.driver))
      end

      # Whether the window held every message within the time bounds past
      # the cursor (ex. near either end), so its matches are all there are.
      def window_covers_all?(query, cursor, dir)
        sql = <<~SQL
          SELECT COUNT(*) AS count FROM (
            SELECT 1 FROM #{@messages_table} m INDEXED BY #{@created_at_index}
            #{where(time_bounds(query, cursor, dir))}
            LIMIT #{Integer(TIME_WINDOW) + 1}
          )
        SQL
        @db.fetch(sql).get(:count) <= TIME_WINDOW
      end

      def time_bounds(query, cursor, dir)
        bounds = []
        bounds << "#{CREATED_AT} >= unixepoch(#{@db.literal(query.from.iso8601(6))}, 'subsec')" if query.from
        bounds << "#{CREATED_AT} < unixepoch(#{@db.literal(query.to.iso8601(6))}, 'subsec')" if query.to
        bounds << cursor_sql(cursor, dir) if cursor
        bounds
      end

      # +ts+ is the instant SQLite computes, a whole number of milliseconds
      # over 1000.0, so +at_ms+ recovers that number exactly.
      def fetch_matches(sql)
        @db.fetch(sql).map { |row| { position: row[:position], ts: row[:ts], at_ms: (row[:ts] * 1000).round } }
      end

      # SQL for a group's matches, read from +driver+ (nil: the created_at
      # index), or from the newest +window+ messages past the cursor.
      def group_sql(plan, query, cursor, dir, limit, driver:, window: nil)
        bounds = time_bounds(query, cursor, dir)
        conditions = group_conditions(plan, driver)

        if window
          return <<~SQL
            SELECT w.position AS position, w.ts AS ts FROM (
              SELECT m.position AS position, #{CREATED_AT} AS ts FROM #{@messages_table} m INDEXED BY #{@created_at_index}
              #{where(bounds)}
              ORDER BY #{CREATED_AT} #{dir}, m.position #{dir}
              LIMIT #{Integer(window)}
            ) w CROSS JOIN #{@messages_table} m ON m.position = w.position
            #{where(conditions)}
            ORDER BY w.ts #{dir}, w.position #{dir}
            LIMIT #{Integer(limit)}
          SQL
        end

        from, driven = driver_source(driver)
        <<~SQL
          SELECT m.position AS position, #{CREATED_AT} AS ts FROM #{from}
          #{where(driven + bounds + conditions)}
          ORDER BY #{CREATED_AT} #{dir}, m.position #{dir}
          LIMIT #{Integer(limit)}
        SQL
      end

      # The group's conditions on messages +m+, but for the one read from.
      def group_conditions(plan, driver)
        conditions = []
        conditions << "m.message_type IN #{@db.literal(plan.types)}" if plan.types.any?
        conditions << "m.correlation_id = #{@db.literal(plan.correlation_id)}" if plan.correlation_id
        plan.key_pair_ids.each do |id|
          next if driver == [:key_pair, id]

          conditions << <<~SQL.chomp
            EXISTS (SELECT 1 FROM #{@message_key_pairs_table} x WHERE x.message_position = m.position AND x.key_pair_id = #{@db.literal(id)})
          SQL
        end
        conditions
      end

      # Where a group's messages +m+ are read from (+driver+, nil for the
      # created_at index), and the condition selecting a key pair's.
      def driver_source(driver)
        case driver
        in [:key_pair, id]
          ["#{@message_key_pairs_table} d CROSS JOIN #{@messages_table} m ON m.position = d.message_position",
           ["d.key_pair_id = #{@db.literal(id)}"]]
        in [:correlation] then ["#{@messages_table} m INDEXED BY #{@correlation_index}", []]
        in [:types] then ["#{@messages_table} m INDEXED BY #{@message_type_index}", []]
        in nil then ["#{@messages_table} m INDEXED BY #{@created_at_index}", []]
        end
      end

      # SQL for up to {RESULT_COUNT_CAP} + 1 of a group's matches' positions,
      # in no order, read from the smaller of its smallest condition and the
      # query's time range (+range+, see {#range_count}), so the count costs
      # at most that many messages.
      def group_count_sql(plan, query, range)
        positions_sql(plan, query, reads_range?(plan, range) ? nil : plan.driver, limit: RESULT_COUNT_CAP + 1)
      end

      # How many messages the query's time range holds, up to
      # {CONDITION_COUNT_CAP} + 1, from the created_at index; nil without one.
      def range_count(query)
        return unless query.from || query.to

        @db.fetch(<<~SQL).get(:count)
          SELECT COUNT(*) AS count FROM (
            SELECT 1 FROM #{@messages_table} m INDEXED BY #{@created_at_index}
            #{where(time_bounds(query, nil, 'DESC'))}
            LIMIT #{Integer(CONDITION_COUNT_CAP) + 1}
          )
        SQL
      end

      # Whether a group is read from the created_at index: it has no
      # conditions, or the time range holds fewer messages than its
      # smallest condition.
      def reads_range?(plan, range) = plan.driver.nil? || (!range.nil? && range < plan.driver_count)

      # SQL for up to +limit+ of a group's matches' positions, read from
      # +driver+, in its index's order or newest position first. A group of
      # key pairs alone, with no time range, is read from key pairs only.
      def positions_sql(plan, query, driver, limit:, newest_first: false)
        bounds = time_bounds(query, nil, 'DESC')
        if driver in [:key_pair, id]
          if bounds.empty? && plan.types.empty? && plan.correlation_id.nil?
            others = (plan.key_pair_ids - [id]).map do |other|
              "EXISTS (SELECT 1 FROM #{@message_key_pairs_table} x WHERE x.message_position = d.message_position " \
                "AND x.key_pair_id = #{@db.literal(other)})"
            end
            return <<~SQL
              SELECT d.message_position AS position FROM #{@message_key_pairs_table} d
              #{where(["d.key_pair_id = #{@db.literal(id)}", *others])}
              #{'ORDER BY d.message_position DESC' if newest_first}
              LIMIT #{Integer(limit)}
            SQL
          end
        end

        from, driven = driver_source(driver)
        order = (driver in [:key_pair, _]) ? 'd.message_position' : 'm.position'
        <<~SQL
          SELECT m.position AS position FROM #{from}
          #{where(driven + bounds + group_conditions(plan, driver))}
          #{"ORDER BY #{order} DESC" if newest_first}
          LIMIT #{Integer(limit)}
        SQL
      end

      # Positions of up to +limit+ of the newest matches, a sample to count
      # facets in: along each group's smallest condition's index, newest
      # position first, or along the created_at index when the group has no
      # conditions or the time range is smaller, with no sort.
      def sample(groups, query, limit)
        range = range_count(query)
        groups.flat_map do |plan|
          sql = if reads_range?(plan, range)
                  group_sql(plan, query, nil, 'DESC', limit, driver: nil)
                else
                  positions_sql(plan, query, plan.driver, limit:, newest_first: true)
                end
          @db.fetch(sql).map { |row| row[:position] }
        end.uniq.sort.reverse.first(limit)
      end

      def to_count(count) = GroupCount.new(count: [count, RESULT_COUNT_CAP].min, capped: count > RESULT_COUNT_CAP)

      # Counts over the positions found (a JSON array, read with json_each),
      # per type or per value of the key +name+, most first.
      def facet_counts(positions, by, limit)
        json = @db.literal(JSON.dump(positions))
        sql = if by == :type
                <<~SQL
                  SELECT m.message_type AS value, COUNT(*) AS count
                  FROM json_each(#{json}) j CROSS JOIN #{@messages_table} m ON m.position = j.value
                  GROUP BY m.message_type
                SQL
              else
                <<~SQL
                  SELECT kp.value AS value, COUNT(*) AS count
                  FROM json_each(#{json}) j
                  CROSS JOIN #{@message_key_pairs_table} mkp ON mkp.message_position = j.value
                  CROSS JOIN #{@key_pairs_table} kp ON kp.id = mkp.key_pair_id
                  WHERE kp.name = #{@db.literal(by.to_s)}
                  GROUP BY kp.value
                SQL
              end
        @db.fetch("#{sql} ORDER BY count DESC, value LIMIT #{Integer(limit)}").map do |row|
          FacetCount.new(value: row[:value], count: row[:count])
        end
      end

      def where(conditions) = conditions.empty? ? '' : "WHERE #{conditions.join(' AND ')}"

      # Past +cursor+ in +dir+. The bare bound on the instant comes first so
      # the created_at index starts its range there. A cursor without a
      # position (a time) excludes its instant going back and includes it
      # going forward.
      def cursor_sql(cursor, dir)
        # The division SQLite makes for the index expression, so equal
        # instants compare equal (no decimal literal parsed back to a double).
        at = "(#{Integer(cursor.at_ms)} / 1000.0)"
        if cursor.position.nil?
          return dir == 'DESC' ? "#{CREATED_AT} < #{at}" : "#{CREATED_AT} >= #{at}"
        end

        position = @db.literal(cursor.position)
        if dir == 'DESC'
          "#{CREATED_AT} <= #{at} AND (#{CREATED_AT} < #{at} OR m.position < #{position})"
        else
          "#{CREATED_AT} >= #{at} AND (#{CREATED_AT} > #{at} OR m.position > #{position})"
        end
      end

      def rows_at(positions)
        return [] if positions.empty?

        keys = keys_at(positions)
        by_position = @db.fetch("SELECT #{ROW_COLUMNS} FROM #{@messages_table} WHERE position IN #{@db.literal(positions)}")
                         .to_h { |row| [row[:position], to_row(row, keys[row[:position]])] }
        # A message deleted since its position was read (ex. by a queue) is left out.
        positions.filter_map { |position| by_position[position] }
      end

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
        row && to_row(row, keys_at([row[:position]])[row[:position]])
      end

      # The key pairs each position is indexed under, by position, in one
      # query: each message's pairs by the (message_position, key_pair_id)
      # primary key, each pair by id.
      def keys_at(positions)
        sql = <<~SQL
          SELECT mkp.message_position AS position, kp.name AS name, kp.value AS value
          FROM json_each(#{@db.literal(JSON.dump(positions))}) j
          CROSS JOIN #{@message_key_pairs_table} mkp ON mkp.message_position = j.value
          CROSS JOIN #{@key_pairs_table} kp ON kp.id = mkp.key_pair_id
          WHERE kp.name <> #{@db.literal(IdPartition::KEY)}
        SQL
        @db.fetch(sql).all.group_by { |row| row[:position] }.transform_values do |rows|
          rows.sort_by { |row| row[:name] }.to_h { |row| [row[:name], row[:value]] }
        end
      end

      def to_row(row, keys)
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
          keys: keys || {},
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
