# frozen_string_literal: true

require 'spec_helper'
require 'sourced'
require 'sequel'
require 'logger'
require 'stringio'
require 'tmpdir'
require_relative '../support/write_lock_helpers'

module PreparedStatementsMessages
  Placed = Sourced::Message.define('prepared_statements.placed') do
    reference :order_id, String
    attribute :amount, Integer
  end

  Paid = Sourced::Message.define('prepared_statements.paid') do
    reference :order_id, String
  end

  Noted = Sourced::Message.define('prepared_statements.noted') do
    attribute :text, String
  end
end

RSpec.describe Sourced::Store, 'prepared statements' do
  let(:selector) { Sourced::Selector[PreparedStatementsMessages::Placed, PreparedStatementsMessages::Paid].by(:order_id) }

  def placed(order_id, amount = 1) = PreparedStatementsMessages::Placed.new(payload: { order_id:, amount: })

  around do |example|
    Dir.mktmpdir do |dir|
      @path = File.join(dir, 'prepared.db')
      example.run
    end
  end

  def file_store(timeout: 5000, prefix: 'sourced')
    db = Sourced::Store::BusyHandler.apply(Sequel.sqlite(@path, timeout:))
    described_class.new(db, prefix:).tap(&:install!)
  end

  # Claim, ack and read every partition with messages, appending to each first.
  def cycle(store, order_ids)
    order_ids.each { |id| store.append(placed(id)) }
    while (claim = store.claim_next('orders', selector, worker_id: 'w-1', batch_size: 10))
      store.read(selector.bind(order_id: claim.partition_value['order_id']))
      store.transaction do
        store.ack('orders', offset_id: claim.offset_id, version: claim.offset_version, position: claim.messages.last.position)
      end
    end
  end

  it 'prepares the statements of appends, claims, acks and reads once, for any values' do
    db = Sequel.sqlite
    store = described_class.new(db).tap(&:install!)
    store.register_consumer_group('orders', selector)
    cycle(store, %w[o-1 o-2])

    log = StringIO.new
    db.loggers << Logger.new(log)
    cycle(store, %w[o-3 o-4 o-5])

    expect(log.string).to include('EXECUTE')
    expect(log.string).not_to include('PREPARE')
    expect(store.read_offsets(group_id: 'orders').offsets.map { |o| [o[:partition_key], o[:next_position]] })
      .to eq((1..5).map { |i| ["order_id:o-#{i}", nil] })
  end

  it "runs selector-shaped statements unprepared, with their values bound, past #{described_class}::STATEMENTS_LIMIT" do
    stub_const('Sourced::Store::STATEMENTS_LIMIT', 0)
    db = Sequel.sqlite
    store = described_class.new(db).tap(&:install!)
    store.register_consumer_group('orders', selector)

    log = StringIO.new
    db.loggers << Logger.new(log)
    cycle(store, %w[o-1 o-2])
    store.append(placed('o-1', 2), guard: store.read(selector.bind(order_id: 'o-1')).guard)

    expect(log.string).to include('mkp.key_pair_id NOT IN (:b0)')
    expect(log.string).to include('EXECUTE')
    expect(store.read(selector.bind(order_id: 'o-1')).messages.map { |m| m.payload.amount }).to eq([1, 2])
    expect(store.read_offsets(group_id: 'orders').offsets.map { |o| [o[:partition_key], o[:last_position], o[:next_position]] })
      .to eq([['order_id:o-1', 1, 3], ['order_id:o-2', 2, nil]])
  end

  it 'indexes each key pair of one append under its own name and value, however they join' do
    store = file_store
    first = PreparedStatementsMessages::Noted.new(payload: { text: 'first' }).with_tags('a:b': 'c')
    second = PreparedStatementsMessages::Noted.new(payload: { text: 'second' }).with_tags(a: 'b:c')
    store.append([first, second])

    read = ->(key, value) { store.read(Sourced::Selector[PreparedStatementsMessages::Noted].by(key => value)).messages.map(&:id) }
    expect(read.(:'a:b', 'c')).to eq([first.id])
    expect(read.(:a, 'b:c')).to eq([second.id])
  end

  it 'keeps the statements of stores with different prefixes on one database apart' do
    orders = file_store(prefix: 'orders')
    billing = file_store(prefix: 'billing')

    orders.append(placed('o-1', 1))
    billing.append([placed('o-1', 2), placed('o-1', 3)])

    expect(orders.read(selector.bind(order_id: 'o-1')).messages.map { |m| m.payload.amount }).to eq([1])
    expect(billing.read(selector.bind(order_id: 'o-1')).messages.map { |m| m.payload.amount }).to eq([2, 3])
  end

  it 'reads what other connections committed after its last read' do
    store = file_store
    other = file_store
    store.append(placed('o-1'))

    guard = store.read(selector.bind(order_id: 'o-1')).guard
    other.append(placed('o-1', 2))

    expect(store.read(selector.bind(order_id: 'o-1')).messages.map { |m| m.payload.amount }).to eq([1, 2])
    expect { store.append(placed('o-1', 3), guard:) }.to raise_error(Sourced::ConcurrentAppendError)
    expect { store.append(PreparedStatementsMessages::Paid.new(payload: { order_id: 'o-1' }), guard: store.read(selector.bind(order_id: 'o-1')).guard) }
      .not_to raise_error
  end

  it 'ends the read transaction of a read that raises mid-read' do
    store = file_store
    store.append([placed('o-1', 1), placed('o-1', 2)])
    failed = false
    allow_any_instance_of(SQLite3::ResultSet).to receive(:to_a).and_wrap_original do |original|
      next original.call if failed

      failed = true
      original.receiver.next
      raise Sourced::Store::BusyError, 'stepping failed'
    end
    expect { store.read(selector.bind(order_id: 'o-1')) }.to raise_error(Sourced::Store::BusyError)

    other = Sequel.sqlite(@path)
    other[:sourced_workers].insert(id: 'other', last_seen: Time.now.iso8601)
    expect(other.fetch('PRAGMA wal_checkpoint(TRUNCATE)').first).to include(busy: 0, log: 0)
    expect(store.read(selector.bind(order_id: 'o-1')).messages.map { |m| m.payload.amount }).to eq([1, 2])
  ensure
    other&.disconnect
  end

  it 'prepares statements for threads sharing a store' do
    store = file_store
    store.register_consumer_group('orders', selector)
    threads = 6.times.map do |t|
      Thread.new do
        5.times do |i|
          store.append(placed("o-#{t}", i))
          # A shape per thread: the partition's types differ.
          types = [PreparedStatementsMessages::Placed, PreparedStatementsMessages::Paid, PreparedStatementsMessages::Noted].take(1 + (t % 3))
          store.read(Sourced::Selector[*types].by(order_id: "o-#{t}"))
        end
      end
    end
    threads.each(&:join)

    expect((0...6).map { |t| store.read(selector.bind(order_id: "o-#{t}")).messages.map { |m| m.payload.amount } })
      .to all(eq([0, 1, 2, 3, 4]))
  end

  describe 'a prepared write waiting for the lock another connection holds' do
    include WriteLockHelpers

    def claimed(store)
      store.register_consumer_group('orders', selector)
      store.append(placed('o-1'))
      store.claim_next('orders', selector, worker_id: 'w-1')
    end

    # The statement that failed, and the connection it ran on, keep working.
    def expect_writes_after(store, claim)
      store.release('orders', offset_id: claim.offset_id, version: claim.offset_version)
      store.append(placed('o-1', 2))

      expect(file_store.read(selector.bind(order_id: 'o-1')).messages.map { |m| m.payload.amount }).to eq([1, 2])
      expect(store.claim_next('orders', selector, worker_id: 'w-2').messages.map { |m| m.payload.amount }).to eq([1, 2])
    end

    it 'raises Store::BusyError when the wait times out' do
      store = file_store(timeout: 50)
      claim = claimed(store)

      holding_write_lock(@path) do
        expect { store.release('orders', offset_id: claim.offset_id, version: claim.offset_version) }
          .to raise_error(Sourced::Store::BusyError)
      end
      expect_writes_after(store, claim)
    end

    it 'stops waiting when its task is stopped', :async do
      store = file_store(timeout: 5000)
      claim = claimed(store)

      holding_write_lock(@path) do
        waiter = Async { store.release('orders', offset_id: claim.offset_id, version: claim.offset_version) }
        sleep 0.05
        expect(waiter).to be_running
        waiter.stop
        expect(waiter).to be_stopped
      end
      expect_writes_after(store, claim)
    end
  end

  it 'claims, acks and appends from fibers on connections of their own', :async do
    store = file_store
    store.register_consumer_group('orders', selector)
    appended = 4.times.map { |i| store.append(20.times.map { |j| placed("o-#{j}", i) }) }
    processed = []

    appender = Async do
      5.times do |i|
        sleep 0
        store.append(20.times.map { |j| placed("o-#{j}", 10 + i) })
      end
    end
    workers = 4.times.map do |w|
      Async do
        idle = 0
        while idle < 3
          claim = store.claim_next('orders', selector, worker_id: "w-#{w}", batch_size: 3)
          unless claim
            idle += 1
            sleep 0.01
            next
          end

          idle = 0
          store.transaction do
            store.ack('orders', offset_id: claim.offset_id, version: claim.offset_version, position: claim.messages.last.position)
            sleep 0 # holding this connection, so other fibers claim on their own
          end
          processed.concat(claim.messages.map(&:position))
        end
      end
    end
    appender.wait
    workers.each(&:wait)

    expect(appended.size).to eq(4)
    expect(store.db.pool.size).to be > 1
    expect(processed.sort).to eq(store.read_all(limit: 1_000).messages.map(&:position))
  end
end
