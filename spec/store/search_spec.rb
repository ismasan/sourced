# frozen_string_literal: true

require 'spec_helper'
require 'sourced'
require 'sequel'

module SearchSpecMessages
  DocumentUploaded = Sourced::Event.define('search_spec.document.uploaded') do
    reference :document_id, String
    reference :user_id, String
    attribute :title, String
  end

  DocumentApproved = Sourced::Event.define('search_spec.document.approved') do
    reference :document_id, String
  end

  OrderPlaced = Sourced::Event.define('search_spec.order.placed') do
    reference :order_number, Integer
  end
end

RSpec.describe Sourced::Store::Search do
  let(:db) { Sequel.sqlite }
  let(:store) { Sourced::Store.new(db) }
  let(:search) { store.search }

  before { store.install! }

  def uploaded(document_id, user_id = 'u1', title: 'A')
    SearchSpecMessages::DocumentUploaded.new(payload: { document_id:, user_id:, title: })
  end

  def approved(document_id)
    SearchSpecMessages::DocumentApproved.new(payload: { document_id: })
  end

  def plan(sql, params = {})
    db.fetch("EXPLAIN QUERY PLAN #{sql}", params).map { |row| row[:detail] }.join("\n")
  end

  # The SQL a block sends to the database, for checking query plans.
  def queries
    sqls = []
    allow(db).to receive(:fetch).and_wrap_original do |original, sql, *args|
      sqls << [sql, *args]
      original.call(sql, *args)
    end
    yield
    allow(db).to receive(:fetch).and_call_original
    sqls
  end

  it 'is the same object each time' do
    expect(store.search).to be(store.search)
  end

  describe '#key_names' do
    it 'lists the indexed key names in order, without the message id key' do
      store.append([uploaded('d1'), approved('d1')])

      expect(search.key_names).to eq(%w[document_id user_id])
    end

    it 'lists tag keys, which no message class declares' do
      store.append(approved('d1').with_tags(region: 'eu'))

      expect(search.key_names).to eq(%w[document_id region])
    end

    it 'is empty for an empty log' do
      expect(search.key_names).to eq([])
    end

    it 'jumps between names in the (name, value) index rather than reading it all' do
      store.append([uploaded('d1'), uploaded('d2', 'u2')])
      (sql, *), = queries { search.key_names }

      expect(plan(sql)).to include('USING COVERING INDEX idx_sourced_ccc_key_pair_nv (name>?)')
      expect(plan(sql)).not_to match(/SCAN \S*key_pairs/)
    end
  end

  describe '#message_types' do
    it 'lists the types of the messages in the log, in order' do
      store.append([approved('d1'), uploaded('d1'), approved('d2')])

      expect(search.message_types).to eq(%w[search_spec.document.approved search_spec.document.uploaded])
    end

    it 'is empty for an empty log' do
      expect(search.message_types).to eq([])
    end

    it 'jumps between types in the message_type index' do
      store.append([approved('d1'), uploaded('d1')])
      (sql, *), = queries { search.message_types }

      expect(plan(sql)).to include('USING COVERING INDEX idx_sourced_ccc_message_type (message_type>?)')
    end
  end

  describe '#key_values' do
    before do
      store.append([uploaded('d1'), approved('d1'), uploaded('d10'), uploaded('d2'), uploaded('e1')])
    end

    it 'lists the values starting with a prefix, in value order, with counts and newest positions' do
      values = search.key_values('document_id', prefix: 'd1')

      expect(values).to eq([
        described_class::KeyValue.new(name: 'document_id', value: 'd1', count: 2, count_capped: false, last_position: 2),
        described_class::KeyValue.new(name: 'document_id', value: 'd10', count: 1, count_capped: false, last_position: 3)
      ])
    end

    it 'lists every value without a prefix, up to the limit' do
      expect(search.key_values(:document_id, limit: 3).map(&:value)).to eq(%w[d1 d10 d2])
    end

    it 'is empty for a name nothing is indexed under' do
      expect(search.key_values('nope')).to eq([])
    end

    it 'matches the prefix exactly: no character after it is skipped or wrapped' do
      store.append([uploaded('d9'), uploaded('da'), uploaded('e')])

      expect(search.key_values('document_id', prefix: 'd9').map(&:value)).to eq(%w[d9])
    end

    it 'treats LIKE wildcards in the prefix as plain characters' do
      store.append([uploaded('a%b'), uploaded('a_c'), uploaded('axb')])

      expect(search.key_values('document_id', prefix: 'a%').map(&:value)).to eq(%w[a%b])
      expect(search.key_values('document_id', prefix: 'a_').map(&:value)).to eq(%w[a_c])
    end

    it 'leaves out values whose messages were all deleted' do
      store.delete_messages([4]) # the only d2

      expect(search.key_values('document_id', prefix: 'd').map(&:value)).to eq(%w[d1 d10])
    end

    it 'caps counts' do
      stub_const("#{described_class}::COUNT_CAP", 1)

      d1, d10 = search.key_values('document_id', prefix: 'd1')
      expect([d1.count, d1.count_capped]).to eq([1, true])
      expect([d10.count, d10.count_capped]).to eq([1, false])
    end

    it 'lists newest first with order: :recent' do
      store.append(approved('d10'))

      expect(search.key_values('document_id', prefix: 'd', order: :recent).map(&:value)).to eq(%w[d10 d2 d1])
    end

    it 'lists in value order with order: :recent when the prefix matches too many values to rank' do
      stub_const("#{described_class}::RECENT_CANDIDATES_CAP", 2)
      store.append(approved('d10'))

      expect(search.key_values('document_id', prefix: 'd', order: :recent).map(&:value)).to eq(%w[d1 d10 d2])
      expect(search.key_values('document_id', prefix: 'd1', order: :recent).map(&:value)).to eq(%w[d10 d1])
    end

    it 'raises for an unknown order' do
      expect { search.key_values('document_id', order: :count) }.to raise_error(ArgumentError, /order/)
    end

    it 'reads a range of the (name, value) index in its order, and counts from (key_pair_id, message_position)' do
      (sql, params), = queries { search.key_values('document_id', prefix: 'd1') }

      expect(plan(sql, params)).to include('USING COVERING INDEX idx_sourced_ccc_key_pair_nv (name=? AND value>? AND value<?)')
      expect(plan(sql, params)).to include('USING COVERING INDEX idx_sourced_ccc_mkp_key (key_pair_id=?)')
      expect(plan(sql, params)).not_to include('TEMP B-TREE')
    end

    it 'chooses the values before counting, so only those returned are counted' do
      sql, params = queries { search.key_values('document_id', prefix: 'd', order: :recent) }.last

      expect(plan(sql, params)).to include('MATERIALIZE top')
    end
  end

  describe '#locate' do
    it 'finds a message by id, with the run it starts and what it caused' do
      cmd = uploaded('d1')
      evt = cmd.correlate(approved('d1'))
      reaction = evt.correlate(approved('d1'))
      store.append([cmd, evt, reaction, uploaded('d2')])

      location = search.locate(cmd.id)

      expect(location.message).to have_attributes(
        position: 1, message_id: cmd.id, message_type: 'search_spec.document.uploaded',
        causation_id: cmd.id, correlation_id: cmd.id,
        payload: { 'document_id' => 'd1', 'user_id' => 'u1', 'title' => 'A' },
        metadata: {}, tags: {}
      )
      expect(location.message.created_at).to eq(cmd.created_at)
      expect(location.message.message).to eq(cmd)
      expect(location.run).to eq(described_class::Matches.new(count: 3, count_capped: false, first_position: 1, last_position: 3))
      # directly caused only: the reaction was caused by evt
      expect(location.caused).to eq(described_class::Matches.new(count: 1, count_capped: false, first_position: 2, last_position: 2))
      expect(location.keys).to eq([]) # the message id key isn't listed
      expect(location).not_to be_empty
    end

    it 'finds what a message in the middle of a run caused' do
      cmd = uploaded('d1')
      evt = cmd.correlate(approved('d1'))
      reactions = [evt.correlate(approved('d1')), evt.correlate(approved('d1'))]
      store.append([cmd, evt, *reactions])

      location = search.locate(evt.id)

      expect(location.message.position).to eq(2)
      expect(location.run).to be_nil # evt's id isn't a correlation id
      expect(location.caused).to have_attributes(count: 2, first_position: 3, last_position: 4)
    end

    it 'finds the keys holding a value, across key names, with counts' do
      store.append([uploaded('x1', 'x1'), uploaded('x1', 'u2'), uploaded('d2', 'x1'), uploaded('d3', 'u3')])

      expect(search.locate('x1').keys).to eq([
        described_class::KeyValue.new(name: 'document_id', value: 'x1', count: 2, count_capped: false, last_position: 2),
        described_class::KeyValue.new(name: 'user_id', value: 'x1', count: 2, count_capped: false, last_position: 3)
      ])
    end

    it 'finds tag values' do
      store.append(approved('d1').with_tags(region: 'eu'))

      expect(search.locate('eu').keys.map(&:name)).to eq(%w[region])
    end

    it 'leaves out keys whose messages were all deleted' do
      store.append([uploaded('x1'), uploaded('d2')])
      store.delete_messages([1])

      expect(search.locate('x1').keys).to eq([])
    end

    it 'finds the message at a position, for a number' do
      store.append([uploaded('d1'), uploaded('d2')])

      location = search.locate(' 2 ')
      expect(location.query).to eq('2')
      expect(location.at_position.payload['document_id']).to eq('d2')
      expect(location.message).to be_nil
    end

    it 'finds a message type' do
      store.append(uploaded('d1'))

      expect(search.locate('search_spec.document.uploaded').message_type).to eq('search_spec.document.uploaded')
      expect(search.locate('search_spec.document.approved').message_type).to be_nil
    end

    it 'caps counts' do
      stub_const("#{described_class}::COUNT_CAP", 1)
      cmd = uploaded('d1')
      evt = cmd.correlate(approved('d1'))
      store.append([cmd, evt, cmd.correlate(approved('d1'))])

      location = search.locate(cmd.id)
      expect(location.run).to have_attributes(count: 1, count_capped: true, first_position: 1, last_position: 3)
      expect(location.caused).to have_attributes(count: 1, count_capped: true, first_position: 2, last_position: 3)
      expect(search.locate('d1').keys.first).to have_attributes(count: 1, count_capped: true)
    end

    it 'is empty when nothing matches, or for a blank string' do
      store.append(uploaded('d1'))

      expect(search.locate('nope')).to be_empty
      expect(search.locate('  ')).to be_empty
    end

    it 'returns rows whose type has no registered class, without a message' do
      db[:sourced_messages].insert(
        message_id: 'gone-1', message_type: 'search_spec.gone', causation_id: 'gone-1', correlation_id: 'gone-1',
        payload: '{"a":1}', created_at: Time.now.iso8601(6)
      )

      row = search.locate('gone-1').message
      expect(row).to have_attributes(message_type: 'search_spec.gone', payload: { 'a' => 1 }, message: nil)
    end

    it "gives a row the keys it's indexed under, without a class to read them from" do
      position = db[:sourced_messages].insert(
        message_id: 'gone-2', message_type: 'search_spec.gone', causation_id: 'gone-2', correlation_id: 'gone-2',
        payload: '{"a":1}', created_at: Time.now.iso8601(6)
      )
      key_pair = db[:sourced_key_pairs].insert(name: 'legacy_id', value: 'l1')
      db[:sourced_message_key_pairs].insert(message_position: position, key_pair_id: key_pair)

      expect(search.locate('gone-2').message.keys).to eq('legacy_id' => 'l1')
    end

    it "gives the located message's row its keys" do
      msg = uploaded('d1', 'u1')
      store.append(msg)

      expect(search.locate(msg.id).message.keys).to eq('document_id' => 'd1', 'user_id' => 'u1')
    end

    it 'looks every kind of id up by an index' do
      cmd = uploaded('d1')
      store.append([cmd, cmd.correlate(approved('d1'))])

      plans = queries { search.locate(cmd.id) }.map { |sql, *args| plan(sql, *args) }.join("\n")
      expect(plans).not_to match(/^SCAN (?!CONSTANT ROW|j VIRTUAL TABLE|names|found|\(|top)/)
      expect(plans).to include('sqlite_autoindex_sourced_messages_1 (message_id=?)')
      expect(plans).to include('idx_sourced_ccc_correlation_id (correlation_id=?)')
      expect(plans).to include('idx_sourced_ccc_key_pair_nv (name=? AND value=?)')
      expect(plans).to include('idx_sourced_ccc_message_type (message_type=?)')
    end
  end

  describe '#page' do
    let(:t0) { Time.utc(2026, 11, 1, 12) }

    def at(seconds, message) = message.with(created_at: t0 + seconds)

    def query(**attrs)
      described_class::Query.new(**attrs).tap { |q| expect(q).to be_valid }
    end

    def doc_ids(page) = page.rows.map { |row| row.payload['document_id'] }

    it 'lists every message without groups, newest first by created_at, then position' do
      store.append([at(10, uploaded('a')), at(30, uploaded('b')), at(20, uploaded('c')), at(30, uploaded('d'))])
      store.append(at(-86_400, uploaded('backfilled'))) # appended last, dated a day earlier

      page = search.page(query)
      expect(doc_ids(page)).to eq(%w[d b c a backfilled])
      expect(page.rows.first).to be_a(described_class::Row)
      expect(page.rows.first.message).to be_a(SearchSpecMessages::DocumentUploaded)
      expect([page.older, page.newer]).to eq([nil, nil])
    end

    it "gives each row the keys it's indexed under, tags included, in name order, in one indexed query" do
      store.append([at(1, uploaded('d1', 'u1')), at(2, approved('d2').with_tags(region: 'eu'))])

      sqls = queries { @page = search.page(query) }
      expect(@page.rows.map(&:keys)).to eq([{ 'document_id' => 'd2', 'region' => 'eu' }, { 'document_id' => 'd1', 'user_id' => 'u1' }])

      keys_sql = sqls.map(&:first).select { |sql| sql.include?('json_each') }
      expect(keys_sql.size).to eq(1)
      expect(plan(keys_sql.first)).to include('SEARCH mkp USING COVERING INDEX sqlite_autoindex_sourced_message_key_pairs_1 (message_position=?)')
      expect(plan(keys_sql.first)).to include('SEARCH kp USING INTEGER PRIMARY KEY (rowid=?)')
    end

    it 'matches messages carrying every key pair of a group' do
      store.append([at(1, uploaded('d1', 'u1')), at(2, uploaded('d1', 'u2')), at(3, uploaded('d2', 'u1')), at(4, approved('d1'))])

      expect(doc_ids(search.page(query(groups: [{ keys: { document_id: 'd1', user_id: 'u1' } }])))).to eq(%w[d1])
      expect(search.page(query(groups: [{ keys: { document_id: 'd1' } }])).rows.map(&:position)).to eq([4, 2, 1])
    end

    it 'matches by type and by run' do
      cmd = at(1, uploaded('d1'))
      store.append([cmd, at(2, cmd.correlate(approved('d1'))), at(3, uploaded('d2')), at(4, approved('d2'))])

      expect(search.page(query(groups: [{ types: ['search_spec.document.approved'] }])).rows.map(&:position)).to eq([4, 2])
      expect(search.page(query(groups: [{ correlation_id: cmd.id }])).rows.map(&:position)).to eq([2, 1])
      expect(search.page(query(groups: [{ correlation_id: cmd.id, types: ['search_spec.document.uploaded'] }])).rows.map(&:position)).to eq([1])
    end

    it 'matches messages matching any group, each once' do
      store.append([at(1, uploaded('d1', 'u1')), at(2, uploaded('d2', 'u2')), at(3, uploaded('d3', 'u1'))])

      page = search.page(query(groups: [{ keys: { user_id: 'u1' } }, { keys: { document_id: 'd2' } }, { keys: { document_id: 'd1' } }]))
      expect(doc_ids(page)).to eq(%w[d3 d2 d1])
    end

    it 'matches nothing for a key value that was never indexed' do
      store.append(at(1, uploaded('d1')))

      expect(search.page(query(groups: [{ keys: { document_id: 'nope' } }])).rows).to eq([])
      expect(doc_ids(search.page(query(groups: [{ keys: { document_id: 'nope' } }, { keys: { document_id: 'd1' } }])))).to eq(%w[d1])
    end

    it 'takes integer key values as indexed (their strings)' do
      store.append(SearchSpecMessages::OrderPlaced.new(payload: { order_number: 42 }))

      expect(search.page(query(groups: [{ keys: { order_number: 42 } }])).rows.size).to eq(1)
    end

    it 'filters by created_at, from inclusive and to exclusive, across UTC offsets' do
      store.append([at(0, uploaded('a')), at(60, uploaded('b')), at(120, uploaded('c'))])

      page = search.page(query(from: (t0 + 60).getlocal('+05:00'), to: t0 + 120))
      expect(doc_ids(page)).to eq(%w[b])
    end

    it 'pages back and forth with cursors' do
      store.append((1..5).map { |i| at(i, uploaded("d#{i}")) })

      first = search.page(query, limit: 2)
      expect(doc_ids(first)).to eq(%w[d5 d4])
      expect(first.newer).to be_nil

      second = search.page(query, before: described_class::Cursor.parse(first.older.to_s), limit: 2)
      expect(doc_ids(second)).to eq(%w[d3 d2])

      last = search.page(query, before: second.older, limit: 2)
      expect(doc_ids(last)).to eq(%w[d1])
      expect(last.older).to be_nil

      back = search.page(query, after: last.newer, limit: 2)
      expect(doc_ids(back)).to eq(%w[d3 d2])
      expect(doc_ids(search.page(query, after: back.newer, limit: 2))).to eq(%w[d5 d4])
    end

    it 'pages through messages created at the same instant by position' do
      store.append((1..4).map { |i| at(0, uploaded("d#{i}")) })

      first = search.page(query, limit: 3)
      expect(doc_ids(first)).to eq(%w[d4 d3 d2])
      expect(doc_ids(search.page(query, before: first.older, limit: 3))).to eq(%w[d1])
    end

    it 'jumps to a time: before it excludes the instant, after it includes it' do
      store.append((1..4).map { |i| at(i, uploaded("d#{i}")) })

      page = search.page(query, before: t0 + 3)
      expect(doc_ids(page)).to eq(%w[d2 d1])
      expect(page.older).to be_nil
      expect(doc_ids(search.page(query, after: page.newer))).to eq(%w[d4 d3])
      expect(doc_ids(search.page(query, after: t0 + 3))).to eq(%w[d4 d3])
    end

    it 'gives an empty page a cursor back to where the results are' do
      store.append((1..2).map { |i| at(i, uploaded("d#{i}")) })

      empty = search.page(query, after: t0 + 10)
      expect(empty.rows).to eq([])
      expect(empty.newer).to be_nil
      expect(doc_ids(search.page(query, before: empty.older))).to eq(%w[d2 d1])
    end

    it 'raises for an invalid query, or both before: and after:' do
      expect { search.page(described_class::Query.new(groups: [{ keys: { a: [1] } }])) }.to raise_error(ArgumentError, /invalid query/)
      expect { search.page(query, before: t0, after: t0) }.to raise_error(ArgumentError, /not both/)
    end

    it 'decodes queries from JSON' do
      decoder, = Plumb::Codec::JSON.for(described_class::Query)
      decoded = decoder.parse('groups' => [{ 'keys' => { 'document_id' => 'd1' } }], 'from' => '2026-11-01T12:00:00Z')

      expect(decoded.groups.first.keys).to eq(document_id: 'd1')
      expect(decoded.from).to eq(t0)
    end

    it 'parses cursors written by Cursor#to_s, and refuses anything else' do
      cursor = described_class::Cursor.new(at_ms: 1_795_617_000_123, position: 312_345)

      expect(cursor.to_s).to eq('1795617000123:312345')
      expect(described_class::Cursor.parse(cursor.to_s)).to eq(cursor)
      expect(described_class::Cursor.parse('1795617000500:')).to eq(described_class::Cursor.new(at_ms: 1_795_617_000_500, position: nil))
      expect { described_class::Cursor.parse('nope') }.to raise_error(ArgumentError)
      expect { described_class::Cursor.parse('1795617000.5:1') }.to raise_error(ArgumentError)
    end

    it 'pages one by one through messages created at the same fractional instant, both ways' do
      instant = Time.utc(2026, 11, 1, 12, 0, 0, 123_456) # .123s: no exact double
      store.append((1..4).map { |i| uploaded("d#{i}").with(created_at: instant) })
      store.append(uploaded('later').with(created_at: instant + 0.001))

      pages = [search.page(query, limit: 1)]
      pages << search.page(query, before: described_class::Cursor.parse(pages.last.older.to_s), limit: 1) while pages.last.older
      expect(pages.flat_map { |page| doc_ids(page) }).to eq(%w[later d4 d3 d2 d1])

      back = [search.page(query, after: described_class::Cursor.parse(pages.last.newer.to_s), limit: 1)]
      back << search.page(query, after: described_class::Cursor.parse(back.last.newer.to_s), limit: 1) while back.last.newer
      expect(back.flat_map { |page| doc_ids(page) }).to eq(%w[d2 d3 d4 later])
    end

    it 'leaves out a message deleted between finding it and reading it' do
      store.append((1..3).map { |i| at(i, uploaded("d#{i}")) })
      allow(db).to receive(:fetch).and_wrap_original do |original, sql, *args|
        store.delete_messages([3]) if sql.start_with?("SELECT #{described_class::ROW_COLUMNS}")
        original.call(sql, *args)
      end

      expect(doc_ids(search.page(query))).to eq(%w[d2 d1])
    end

    it 'raises for a cursor that is neither a Cursor nor a Time' do
      expect { search.page(query, before: '1795617000123:1') }.to raise_error(ArgumentError, /Cursor\.parse/)
    end

    it 'decodes queries from form parameters' do
      decoder, = Plumb::Codec::Forms.for(described_class::Query)
      decoded = decoder.parse(
        'groups' => [{ 'keys' => { 'document_id' => 'd1' }, 'types' => ['search_spec.document.uploaded'] }],
        'from' => '2026-11-01T12:00:00Z'
      )

      expect(decoded.groups.first.types).to eq(['search_spec.document.uploaded'])
      expect(decoded.from).to eq(t0)
    end

    describe 'query plans' do
      before do
        store.append((1..6).map { |i| at(i, uploaded("d#{i % 2}", "u#{i % 3}")) })
      end

      def plans_for(q, **opts)
        queries { search.page(q, **opts) }.map { |sql, *args| plan(sql, *args) }.join("\n")
      end

      it 'walks every message by the created_at index, without sorting, for a group with no conditions' do
        plans = plans_for(query(from: t0), before: t0 + 5)

        expect(plans).to include('idx_sourced_ccc_created_at (<expr>>? AND <expr><?)')
        expect(plans).not_to include('TEMP B-TREE')
      end

      it 'starts the created_at index range at a position cursor' do
        cursor = search.page(query, limit: 2).older
        plans = plans_for(query, before: cursor)

        expect(plans).to include('idx_sourced_ccc_created_at (<expr><?)')
        expect(plans).not_to include('TEMP B-TREE')
      end

      it 'looks for big conditions among the newest messages, without sorting them' do
        stub_const("#{described_class}::DRIVER_SORT_CAP", 1)
        plans = plans_for(query(groups: [{ keys: { document_id: 'd1' } }]), limit: 2)

        expect(plans).to include('CO-ROUTINE w')
        expect(plans).to include('m USING COVERING INDEX idx_sourced_ccc_created_at')
        expect(plans).not_to include('SEARCH d USING COVERING INDEX idx_sourced_ccc_mkp_key') # the window filled the page
        expect(plans).not_to include('TEMP B-TREE')
      end

      it "reads the smallest condition anyway when the newest messages don't fill the page" do
        stub_const("#{described_class}::DRIVER_SORT_CAP", 1)
        stub_const("#{described_class}::TIME_WINDOW", 2)
        plans = plans_for(query(groups: [{ keys: { document_id: 'd1' } }]), limit: 2)

        expect(plans).to include('CO-ROUTINE w')
        expect(plans).to include('SEARCH d USING COVERING INDEX idx_sourced_ccc_mkp_key (key_pair_id=?)')
      end

      it 'finds the same pages whichever way groups are read' do
        store.append((7..40).map { |i| at(i % 9, uploaded("d#{i % 2}", "u#{i % 3}")) }) # created_at out of position order
        q = query(groups: [{ keys: { document_id: 'd1', user_id: 'u1' } }, { keys: { user_id: 'u2' } }], from: t0 + 2)
        walk = lambda do |limit|
          pages = [search.page(q, limit:)]
          pages << search.page(q, before: pages.last.older, limit:) while pages.last.older
          back = [search.page(q, after: pages.last.newer, limit:)]
          back << search.page(q, after: back.last.newer, limit:) while back.last.newer
          [pages, back].map { |list| list.map { |page| page.rows.map(&:position) } }
        end

        expected = walk.(3)
        down, up = expected
        expect(down.flatten.size).to be > 10
        # back up from the last page: pages oldest first, each newest first
        expect(up.reverse.flatten).to eq(down[0...-1].flatten)
        [[1, 100], [1, 2], [1, 0]].each do |cap, window|
          stub_const("#{described_class}::DRIVER_SORT_CAP", cap)
          stub_const("#{described_class}::TIME_WINDOW", window)
          expect(walk.(3)).to eq(expected), "DRIVER_SORT_CAP=#{cap}, TIME_WINDOW=#{window}"
        end
      end

      it 'reads a small key pair from its index and sorts its messages' do
        plans = plans_for(query(groups: [{ keys: { document_id: 'd1', user_id: 'u1' } }]))

        expect(plans).to include('USING COVERING INDEX idx_sourced_ccc_mkp_key (key_pair_id=?)')
        expect(plans).to include('sqlite_autoindex_sourced_message_key_pairs_1 (message_position=? AND key_pair_id=?)')
      end

      it 'reads a small run or type from its index' do
        expect(plans_for(query(groups: [{ correlation_id: 'x' }]))).to include('idx_sourced_ccc_correlation_id (correlation_id=?)')
        expect(plans_for(query(groups: [{ types: ['search_spec.document.uploaded'] }]))).to include('idx_sourced_ccc_message_type (message_type=?)')
      end
    end
  end

  describe '#count' do
    let(:t0) { Time.utc(2026, 11, 1, 12) }

    def at(seconds, message) = message.with(created_at: t0 + seconds)
    def query(**attrs) = described_class::Query.new(**attrs)
    def counted(count, capped = false) = described_class::GroupCount.new(count:, capped:)

    before do
      store.append([
        at(1, uploaded('d1', 'u1')), at(2, uploaded('d1', 'u2')), at(3, approved('d1')),
        at(4, uploaded('d2', 'u1')), at(5, approved('d2'))
      ])
    end

    it 'counts every message without groups' do
      expect(search.count(query)).to eq(described_class::Count.new(count: 5, capped: false, groups: []))
    end

    it 'counts the matches of the query and of each group, in order' do
      result = search.count(query(groups: [
        { keys: { user_id: 'u1' } },
        { keys: { document_id: 'd1' }, types: ['search_spec.document.approved'] },
        { keys: { document_id: 'nope' } },
        { keys: { document_id: 'd1' } }
      ]))

      expect(result.groups).to eq([counted(2), counted(1), counted(0), counted(3)])
      expect([result.count, result.capped]).to eq([4, false]) # positions 1, 2, 3, 4
    end

    it 'counts within the time range' do
      expect(search.count(query(from: t0 + 2, to: t0 + 5)).count).to eq(3)
      expect(search.count(query(groups: [{ keys: { document_id: 'd1' } }], from: t0 + 2)).count).to eq(2)
    end

    it 'caps counts' do
      stub_const("#{described_class}::RESULT_COUNT_CAP", 2)

      result = search.count(query(groups: [{ keys: { document_id: 'd1' } }, { keys: { document_id: 'd2' } }]))
      expect(result.groups).to eq([counted(2, true), counted(2, false)])
      expect([result.count, result.capped]).to eq([2, true])
    end

    it 'counts what pages list, whichever way groups are read' do
      store.append((6..40).map { |i| at(i % 9, uploaded("d#{i % 2}", "u#{i % 3}")) })
      queries = [
        query,
        query(groups: [{ keys: { document_id: 'd1', user_id: 'u1' } }, { keys: { user_id: 'u2' } }]),
        query(groups: [{ types: ['search_spec.document.approved'] }, { keys: { user_id: 'u0' } }], from: t0 + 3, to: t0 + 7)
      ]
      listed = queries.map { |q| search.page(q, limit: 1000).rows.size }

      [[2000, 20_000], [1, 20_000], [1, 0]].each do |cap, window|
        stub_const("#{described_class}::DRIVER_SORT_CAP", cap)
        stub_const("#{described_class}::TIME_WINDOW", window)
        expect(queries.map { |q| search.count(q).count }).to eq(listed), "DRIVER_SORT_CAP=#{cap}, TIME_WINDOW=#{window}"
      end
    end

    it "reads a group's smallest condition" do
      plans = queries { search.count(query(groups: [{ keys: { document_id: 'd1', user_id: 'u1' } }])) }
              .map { |sql, *args| plan(sql, *args) }.join("\n")

      expect(plans).to include('SEARCH d USING COVERING INDEX idx_sourced_ccc_mkp_key (key_pair_id=?)')
      expect(plans).not_to match(/^SCAN (?!CONSTANT ROW|\()/)
    end
  end

  describe '#facets' do
    let(:t0) { Time.utc(2026, 11, 1, 12) }

    def at(seconds, message) = message.with(created_at: t0 + seconds)
    def query(**attrs) = described_class::Query.new(**attrs)
    def counts(facets) = facets.counts.map { |c| [c.value, c.count] }

    before do
      store.append([
        at(1, uploaded('d1', 'u1')), at(2, uploaded('d1', 'u2')), at(3, approved('d1')),
        at(4, uploaded('d2', 'u1')), at(5, approved('d2').with_tags(region: 'eu'))
      ])
    end

    it 'counts the matches per type, most first' do
      facets = search.facets(query(groups: [{ keys: { document_id: 'd1' } }]), by: :type)

      expect(counts(facets)).to eq([['search_spec.document.uploaded', 2], ['search_spec.document.approved', 1]])
      expect([facets.by, facets.window, facets.sampled]).to eq([:type, 3, false])
    end

    it "counts the matches per value of a key, tags included, and leaves out those that don't carry it" do
      expect(counts(search.facets(query, by: 'user_id'))).to eq([['u1', 2], ['u2', 1]])
      expect(counts(search.facets(query, by: :region))).to eq([['eu', 1]])
    end

    it 'lists up to the limit' do
      expect(counts(search.facets(query, by: :document_id, limit: 1))).to eq([['d1', 3]])
    end

    it 'counts among the newest matches only, saying so' do
      stub_const("#{described_class}::FACET_WINDOW", 2)

      facets = search.facets(query, by: :document_id)
      expect(counts(facets)).to eq([['d2', 2]])
      expect([facets.window, facets.sampled]).to eq([2, true])
    end

    it 'is empty when nothing matches' do
      facets = search.facets(query(groups: [{ keys: { document_id: 'nope' } }]), by: :type)

      expect([facets.counts, facets.window, facets.sampled]).to eq([[], 0, false])
    end

    it "reads each match's key pairs by primary key, never scanning a key's pairs" do
      plans = queries { search.facets(query, by: 'user_id') }.map { |sql, *args| plan(sql, *args) }.join("\n")

      expect(plans).to include('SEARCH mkp USING COVERING INDEX sqlite_autoindex_sourced_message_key_pairs_1 (message_position=?)')
      expect(plans).to include('SEARCH kp USING INTEGER PRIMARY KEY (rowid=?)')
    end
  end
end
