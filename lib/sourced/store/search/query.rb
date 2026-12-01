# frozen_string_literal: true

module Sourced
  class Store
    class Search
      # What a group matches: messages carrying every one of its key pairs,
      # of one of its types (when it has any), in its run (when it has a
      # correlation id). A group with none of them matches every message.
      class Group < Types::Data
        # Key names to values, as indexed (references and tags).
        attribute :keys, Types::Hash[Types::Symbol | Types::String, Types::String | Types::Integer].default { {} }
        # Message type strings.
        attribute :types, Types::Array[Types::String].default { [] }
        attribute? :correlation_id, Types::String
      end

      # Messages matching any of its groups (all messages without groups),
      # created at or after +from+ and before +to+ (each optional; compared
      # at millisecond precision). Plain data: decode a JSON or form
      # representation with +Plumb::Codec::JSON.for(Query)+ or
      # +Plumb::Codec::Forms.for(Query)+.
      #
      # @example
      #   Query.new(
      #     groups: [
      #       { keys: { document_id: 'd1' }, types: %w[docs.uploaded docs.approved] },
      #       { keys: { user_id: 'u5', tenant_id: 't0' } }
      #     ],
      #     from: Time.utc(2026, 11, 1)
      #   )
      class Query < Types::Data
        attribute :groups, Types::Array[Group].default { [] }
        attribute? :from, Types::Time
        attribute? :to, Types::Time
      end

      # A place in search results, which are ordered by when messages were
      # created (+at_ms+, the instant SQLite reads from created_at, in whole
      # milliseconds since the epoch) then by position. {Search#page} takes
      # one as +before:+ / +after:+, as does a Time (a cursor with no
      # position: before it excludes the instant, after it includes it).
      # +to_s+ / {.parse} round-trip it through a URL.
      Cursor = Data.define(:at_ms, :position) do
        # @param string [String] as written by {#to_s}
        # @return [Cursor]
        # @raise [ArgumentError] for anything else
        def self.parse(string)
          at_ms, position = string.to_s.split(':', 2)
          new(at_ms: Integer(at_ms, 10), position: position.nil? || position.empty? ? nil : Integer(position, 10))
        rescue TypeError
          raise ArgumentError, "invalid cursor: #{string.inspect}"
        end

        def to_s = "#{at_ms}:#{position}"
      end

      # A page of {Row}s, newest first, with a cursor to the page on either
      # side, nil when nothing is there.
      Page = Data.define(:rows, :older, :newer)

      # A number of matches, up to {RESULT_COUNT_CAP} (+capped+ when more).
      GroupCount = Data.define(:count, :capped)

      # What {Search#count} found: the query's matches, and each group's
      # ({GroupCount}s, in the query's order; empty without groups). +capped+
      # when the query or any group has more than {RESULT_COUNT_CAP}.
      Count = Data.define(:count, :capped, :groups)

      # What {Search#facets} found: +counts+ ({FacetCount}s, most first)
      # among the newest +window+ matches, +sampled+ when there are more.
      Facets = Data.define(:by, :counts, :window, :sampled)

      FacetCount = Data.define(:value, :count)
    end
  end
end
