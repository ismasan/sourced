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

    it 'looks every kind of id up by an index' do
      cmd = uploaded('d1')
      store.append([cmd, cmd.correlate(approved('d1'))])

      plans = queries { search.locate(cmd.id) }.map { |sql, *args| plan(sql, *args) }.join("\n")
      expect(plans).not_to match(/^SCAN (?!CONSTANT ROW|names|found|\(|top)/)
      expect(plans).to include('sqlite_autoindex_sourced_messages_1 (message_id=?)')
      expect(plans).to include('idx_sourced_ccc_correlation_id (correlation_id=?)')
      expect(plans).to include('idx_sourced_ccc_key_pair_nv (name=? AND value=?)')
      expect(plans).to include('idx_sourced_ccc_message_type (message_type=?)')
    end
  end
end
