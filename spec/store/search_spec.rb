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
      stub_const("#{described_class}::VALUE_COUNT_CAP", 1)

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
end
