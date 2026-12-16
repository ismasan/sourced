# frozen_string_literal: true

require 'spec_helper'
require 'sourced'
require 'sourced/store'
require 'sequel'
require 'tmpdir'
require 'bigdecimal'
require 'date'

# Define test messages for store specs (namespaced to avoid collisions)
module StoreTestMessages
  DeviceRegistered = Sourced::Message.define('store_test.device.registered') do
    reference :device_id, String
    attribute :name, String
  end

  AssetRegistered = Sourced::Message.define('store_test.asset.registered') do
    reference :asset_id, String
    attribute :label, String
  end

  DeviceBound = Sourced::Message.define('store_test.device.bound') do
    reference :device_id, String
    reference :asset_id, String
  end

  # Course/user messages for composite partition tests
  CourseCreated = Sourced::Message.define('store_test.course.created') do
    reference :course_name, String
  end

  UserRegistered = Sourced::Message.define('store_test.user.registered') do
    reference :user_id, String
    attribute :name, String
  end

  UserJoinedCourse = Sourced::Message.define('store_test.user.joined_course') do
    reference :course_name, String
    reference :user_id, String
  end

  CourseClosed = Sourced::Message.define('store_test.course.closed') do
    reference :course_name, String
  end

  # Declares no partition key: it reaches a partition only through tags.
  NoteAdded = Sourced::Message.define('store_test.note.added') do
    attribute :text, String
  end

  # Carries order_id in its payload; tenant_id comes as a tag.
  SomethingHappened = Sourced::Message.define('store_test.something.happened') do
    reference :order_id, String
    attribute :note, String
  end

  # A foreign event: carries only order_id, so it's read into every (order_id, *) partition.
  OrderTouched = Sourced::Message.define('store_test.order.touched') do
    reference :order_id, String
  end

  # Native Ruby types, carried through the JSON payload column by the codec.
  Booking = Sourced::Message.define('store_test.booking') do
    reference :booking_id, String
    attribute :starts_on, Date
    attribute :booked_at, Time
    attribute :status, Sourced::Types::Symbol
    attribute :price, Sourced::Types::Decimal
    attribute :seats, Sourced::Types::Array do
      attribute :row, String
      attribute :reserved_on, Sourced::Types::Date.nullable
    end
  end

  # An app value type, and a format scoped to this spec that can encode it.
  Point = Data.define(:x, :y)

  class PointEncoder < Plumb::Encoder[Sourced::Types::String[/\A\d+,\d+\z/] => Sourced::Types::Any[Point]]
    def encode(point) = "#{point.x},#{point.y}"
    def decode(str) = Point.new(*str.split(',').map(&:to_i))
  end

  class StoreCodec < Plumb::Codec::JSON
    encoder PointEncoder
  end

  # Unregistered: only StoreCodec can serialize it, and every boot in the
  # suite compiles the global registry.
  PointPlotted = CodecSpecHelpers.unregistered_message('store_test.point.plotted') do
    reference :plot_id, String
    attribute :point, Sourced::Types::Any[Point]
  end
end

RSpec.describe Sourced::Store do
  let(:db) { Sequel.sqlite }
  let(:store) { Sourced::Store.new(db) }

  # Claims and acks until there's nothing left to claim.
  # @return [Array<Sourced::ClaimResult>] the claims, in order
  def claim_and_ack_all(store, group_id, selector)
    claims = []
    while (claim = store.claim_next(group_id, selector, worker_id: 'w-1'))
      claims << claim
      store.ack(group_id, offset_id: claim.offset_id, version: claim.offset_version, position: claim.messages.last.position)
    end
    claims
  end

  before do
    store.install!
  end

  describe '.new' do
    it "doesn't touch the database" do
      fresh_db = Sequel.sqlite
      expect(fresh_db).not_to receive(:run)

      Sourced::Store.new(fresh_db)
    end
  end

  describe '#installed?' do
    it 'returns true after install!' do
      expect(store.installed?).to be true
    end

    it 'returns false before install!' do
      fresh_db = Sequel.sqlite
      fresh_store = Sourced::Store.new(fresh_db)
      expect(fresh_store.installed?).to be false
    end
  end

  describe '#install!' do
    it 'creates the tables' do
      expect(db.table_exists?(:sourced_messages)).to be true
      expect(db.table_exists?(:sourced_key_pairs)).to be true
      expect(db.table_exists?(:sourced_message_key_pairs)).to be true
      expect(db.table_exists?(:sourced_scheduled_messages)).to be true
      expect(db.table_exists?(:sourced_consumer_groups)).to be true
      expect(db.table_exists?(:sourced_offsets)).to be true
      expect(db.table_exists?(:sourced_offset_key_pairs)).to be true
      expect(db.table_exists?(:sourced_workers)).to be true
    end

    it 'is idempotent' do
      expect { store.install! }.not_to raise_error
    end

    it 'indexes messages by the instant they were created at, across UTC offsets' do
      at = ->(iso) { StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }, created_at: Time.iso8601(iso)) }
      store.append([
        at.('2026-12-01T14:30:00+01:00'), # 13:30Z
        at.('2026-12-01T13:45:00+00:00'), # 13:45Z
        at.('2026-12-01T13:00:00-01:00')  # 14:00Z
      ])
      instant = Sourced::Store::CREATED_AT_INSTANT
      by_time = "SELECT position FROM sourced_messages WHERE #{instant} >= ? ORDER BY #{instant}"
      from = Time.iso8601('2026-12-01T13:40:00Z').to_f

      plan = db.fetch("EXPLAIN QUERY PLAN #{by_time}", from).map { |row| row[:detail] }
      expect(plan.join("\n")).to include('USING COVERING INDEX idx_sourced_ccc_created_at')
      expect(db.fetch(by_time, from).map { |row| row[:position] }).to eq([2, 3])
    end

    it 'is a no-op for a store built with install_tables: false' do
      fresh_db = Sequel.sqlite
      fresh_store = Sourced::Store.new(fresh_db, install_tables: false)

      expect(fresh_store.install!).to be(false)
      expect(fresh_store.installed?).to be(false)
    end

    it 'sets a file database to WAL' do
      path = File.join(Dir.mktmpdir, 'install.db')
      file_db = Sequel.sqlite(path)
      expect(file_db.fetch('PRAGMA journal_mode').first.values.first).to eq('delete')

      Sourced::Store.new(file_db).install!

      expect(file_db.fetch('PRAGMA journal_mode').first.values.first).to eq('wal')
    ensure
      file_db&.disconnect
    end
  end

  describe '#message_codec' do
    it 'is the serializer shared by every store in the process' do
      expect(Sourced::Store.new(Sequel.sqlite).message_codec).to be(Sourced::Store::MessageCodec.default)
    end
  end

  describe '#maintain' do
    let(:logger) { instance_double('Logger', info: nil, warn: nil, debug: nil) }
    let(:store) { described_class.new(db, logger:) }
    let(:selector) { Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id) }

    it 'refreshes planner statistics' do
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

      store.maintain
      expect(db[:sqlite_stat1].count).to be > 0
    end

    it "takes this store's groups under its rules, and says so" do
      store.register_consumer_group('maintained', selector)
      db[:sourced_consumer_groups].update(claim_digest: 'another-deploy')

      store.maintain
      store.maintain

      expect(logger).to have_received(:warn).with(/took consumer groups maintained/).once
      expect(db[:sourced_consumer_groups].get(:claim_digest)).not_to eq('another-deploy')
    end
  end

  describe '#optimize!' do
    it 'populates SQLite planner statistics' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      store.optimize!
      expect(db[:sqlite_stat1].count).to be > 0
    end
  end

  describe '#notifier' do
    let(:announced) { [] }
    let(:resumed) { [] }
    let(:notifier) do
      announced = self.announced
      resumed = self.resumed
      Class.new(Sourced::InlineNotifier) do
        define_method(:notify_new_messages) { |types| announced << types }
        define_method(:notify_reactor_resumed) { |group_id| resumed << group_id }
      end.new
    end
    let(:store) { described_class.new(db, notifier:) }

    it 'defaults to an InlineNotifier of its own' do
      default = described_class.new(Sequel.sqlite)

      expect(default.notifier).to be_a(Sourced::InlineNotifier)
      expect(default.notifier).not_to be(described_class.new(Sequel.sqlite).notifier)
    end

    it 'announces appends through the notifier' do
      expect(store.notifier).to be(notifier)

      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

      expect(announced).to eq([['store_test.device.registered']])
    end

    it 'announces only after the outermost transaction commits' do
      store.transaction do
        store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
        expect(announced).to be_empty
      end

      expect(announced).to eq([['store_test.device.registered']])
    end

    it 'announces nothing when the enclosing transaction rolls back' do
      store.transaction do
        store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
        raise Sequel::Rollback
      end

      expect(announced).to be_empty
    end

    it 'announces a resumed group only after the enclosing transaction commits' do
      store.register_consumer_group('g1', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))
      store.stop_consumer_group('g1')

      store.transaction do
        store.start_consumer_group('g1')
        expect(resumed).to be_empty
      end
      expect(resumed).to eq(['g1'])

      store.stop_consumer_group('g1')
      store.transaction do
        store.start_consumer_group('g1')
        raise Sequel::Rollback
      end
      expect(resumed).to eq(['g1'])
    end
  end

  describe '#append' do
    it 'appends a single message and returns position' do
      msg = StoreTestMessages::DeviceRegistered.new(
        payload: { device_id: 'dev-1', name: 'Sensor A' }
      )
      pos = store.append(msg)
      expect(pos).to eq(1)
    end

    it 'appends multiple messages and returns last position' do
      msgs = [
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' }),
        StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'asset-1', label: 'Truck' })
      ]
      pos = store.append(msgs)
      expect(pos).to eq(2)
    end

    it "indexes the payload's references (plus the always-present __id key), not its other attributes" do
      msg = StoreTestMessages::DeviceRegistered.new(
        payload: { device_id: 'dev-1', name: 'Sensor A' }
      )
      store.append(msg)

      # __id is always indexed so id-partitioned reactors can claim the message
      # regardless of which process appended it (see Store#effective_keys).
      key_pairs = db[:sourced_key_pairs].all
      expect(key_pairs.map { |r| [r[:name], r[:value]] }).to contain_exactly(
        ['__id', msg.id],
        ['device_id', 'dev-1']
      )

      join_rows = db[:sourced_message_key_pairs].all
      expect(join_rows.size).to eq(2)
    end

    it 'deduplicates key pairs across messages' do
      msg1 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' })
      msg2 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor B' })
      store.append([msg1, msg2])

      # 'device_id'/'dev-1' should exist once in key_pairs
      count = db[:sourced_key_pairs].where(name: 'device_id', value: 'dev-1').count
      expect(count).to eq(1)

      # But both messages reference it via the join table
      kp_id = db[:sourced_key_pairs].where(name: 'device_id', value: 'dev-1').get(:id)
      join_count = db[:sourced_message_key_pairs].where(key_pair_id: kp_id).count
      expect(join_count).to eq(2)
    end

    it 'stores metadata as JSON' do
      msg = StoreTestMessages::DeviceRegistered.new(
        payload: { device_id: 'dev-1', name: 'Sensor A' },
        metadata: { user_id: 42 }
      )
      store.append(msg)

      row = db[:sourced_messages].first
      meta = JSON.parse(row[:metadata], symbolize_names: true)
      expect(meta[:user_id]).to eq(42)
    end

    it 'reads metadata back through the codec, Symbol-keyed at every depth' do
      meta = { user_id: 42, ctx: { tags: ['a', { ok: true }] } }
      store.append(StoreTestMessages::DeviceRegistered.new(
                     payload: { device_id: 'dev-1', name: 'Sensor A' }, metadata: meta
                   ))

      cond = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-1')
      messages, = store.read(cond)
      expect(messages.first.metadata).to eq(meta)
    end

    it 'persists and round-trips causation_id and correlation_id' do
      source = StoreTestMessages::DeviceRegistered.new(
        payload: { device_id: 'dev-1', name: 'Sensor A' }
      )
      caused = source.correlate(
        StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'asset-1', label: 'Truck' })
      )
      store.append([source, caused])

      cond1 = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-1')
      cond2 = Sourced::Selector[StoreTestMessages::AssetRegistered].by(:asset_id).bind(asset_id: 'asset-1')
      messages, = store.read(cond1 + cond2)

      src = messages.find { |m| m.type == 'store_test.device.registered' }
      csd = messages.find { |m| m.type == 'store_test.asset.registered' }

      expect(src.causation_id).to eq(src.id)
      expect(src.correlation_id).to eq(src.id)
      expect(csd.causation_id).to eq(source.id)
      expect(csd.correlation_id).to eq(source.correlation_id)
    end

    it 'returns nil for an empty array' do
      expect(store.append([])).to be_nil
    end

    it 'returns nil when every message was scheduled rather than appended' do
      later = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }).at(Time.now + 3600)
      expect(store.append(later)).to be_nil
    end
  end

  describe '#append scheduling and #update_schedule!' do
    it 'defers future-dated messages outside the main log until due' do
      now = Time.now
      delayed = StoreTestMessages::DeviceRegistered.new(
        payload: { device_id: 'dev-1', name: 'Sensor A' }
      ).at(now + 60)

      store.append(delayed)

      expect(store.latest_position).to eq(0)
      expect(db[:sourced_scheduled_messages].count).to eq(1)
      expect(store.update_schedule!).to eq(0)
    end

    it 'appends past/now-dated messages immediately (no scheduling)' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      expect(store.latest_position).to eq(1)
      expect(db[:sourced_scheduled_messages].count).to eq(0)
    end

    it 'splits a mixed batch: immediate ones to the log, future ones to the schedule' do
      now = Time.now
      immediate = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      future = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' }).at(now + 60)

      store.append([immediate, future])

      expect(store.latest_position).to eq(1)
      expect(db[:sourced_messages].count).to eq(1)
      expect(db[:sourced_scheduled_messages].count).to eq(1)
    end

    it 'promotes due messages into the flat log and preserves metadata' do
      now = Time.now
      due = StoreTestMessages::DeviceRegistered.new(
        payload: { device_id: 'dev-1', name: 'Sensor A' },
        metadata: { source: 'test' }
      ).at(now + 2)

      store.append(due)

      Timecop.freeze(now + 3) do
        expect(store.update_schedule!).to eq(1)
      end

      expect(db[:sourced_scheduled_messages].count).to eq(0)
      expect(store.latest_position).to eq(1)

      cond = Sourced::Selector[due.class].by(:device_id).bind(device_id: 'dev-1')
      result = store.read(cond)
      msg = result.messages.first

      expect(msg).to be_a(StoreTestMessages::DeviceRegistered)
      expect(msg.created_at).to be >= Time.at((now + 3).to_i)
      expect(msg.metadata[:source]).to eq('test')
      expect(Time.parse(msg.metadata[:scheduled_at])).to be_a(Time)
    end

    it 'rolls back scheduling when a guard conflict aborts the append' do
      now = Time.now
      cond = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-1')
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
      _events, guard = store.read(cond)

      # Concurrent write invalidates the guard.
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A v2' }))

      immediate = StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'a1' })
      future = StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'a2' }).at(now + 60)

      expect {
        store.append([immediate, future], guard: guard)
      }.to raise_error(Sourced::ConcurrentAppendError)

      # The whole call is atomic: the future message was NOT scheduled.
      expect(db[:sourced_scheduled_messages].count).to eq(0)
    end
  end

  describe '#append with guard (conditional append)' do
    let(:cond) do
      Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-1')
    end

    it 'succeeds when no conflicts exist' do
      msg1 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' })
      store.append(msg1)

      _events, guard = store.read(cond)

      msg2 = StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' })
      pos = store.append(msg2, guard: guard)
      expect(pos).to eq(2)
    end

    it 'raises ConcurrentAppendError when conflicts exist' do
      msg1 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' })
      store.append(msg1)

      _events, guard = store.read(cond)

      # Concurrent write by another process
      conflicting = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A v2' })
      store.append(conflicting)

      new_msg = StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' })
      expect {
        store.append(new_msg, guard: guard)
      }.to raise_error(Sourced::ConcurrentAppendError)
    end

    it 'is atomic — failed append does not change store state' do
      msg1 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' })
      store.append(msg1)

      _events, guard = store.read(cond)

      # Concurrent write
      conflicting = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A v2' })
      store.append(conflicting)

      position_before = store.latest_position
      count_before = db[:sourced_messages].count

      new_msg = StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' })
      expect {
        store.append(new_msg, guard: guard)
      }.to raise_error(Sourced::ConcurrentAppendError)

      expect(store.latest_position).to eq(position_before)
      expect(db[:sourced_messages].count).to eq(count_before)
    end

    it 'works with a manually constructed guard' do
      msg1 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' })
      store.append(msg1)

      guard = Sourced::ConsistencyGuard.new(selector: cond, last_position: store.latest_position)

      msg2 = StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' })
      pos = store.append(msg2, guard: guard)
      expect(pos).to eq(2)
    end

    it 'append without guard still works unconditionally' do
      msg1 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' })
      store.append(msg1)

      msg2 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A v2' })
      pos = store.append(msg2)
      expect(pos).to eq(2)
    end
  end

  describe '#append concurrency (WAL BUSY_SNAPSHOT)', skip: (Process.respond_to?(:fork) ? false : 'requires fork') do
    # A guarded #append runs inside a transaction that READS (the guard's
    # conflict check) and then WRITES (the inserts). Under WAL, if that
    # transaction begins DEFERRED, its read pins a snapshot; if another
    # connection commits before the write, SQLite refuses to upgrade the
    # stale snapshot and raises SQLITE_BUSY_SNAPSHOT (a Sequel::SerializationFailure
    # NOT covered by busy_timeout). Beginning the write transaction IMMEDIATE
    # takes the write lock up front, so the concurrent writer waits instead.
    #
    # The concurrent writer runs in a *separate process* (via fork), matching the
    # real scenario: a second script appending while workers process. It must be
    # a separate process rather than a thread — the sqlite3 gem holds the GVL
    # while waiting out busy_timeout, so an in-process waiter would starve the
    # very thread that needs to run to release the lock.
    it 'does not raise BUSY_SNAPSHOT when a separate process commits mid-transaction' do
      Dir.mktmpdir do |dir|
        db_path = File.join(dir, 'busy_snapshot.db')

        store = Sourced::Store.new(Sequel.sqlite(db_path))
        store.install!

        # Seed a message so the guard has a real partition condition to read.
        store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' }))
        _events, guard = store.read(
          Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-1')
        )

        go_r, go_w     = IO.pipe # parent -> child: snapshot taken, you may commit
        done_r, done_w = IO.pipe # child -> parent: I have committed

        # Never share a SQLite handle across fork. Empty the pool before forking;
        # both parent and child reconnect lazily on next use. Other SQLite handles
        # elsewhere in the suite are still open at fork time — the sqlite3 gem
        # safely auto-closes the child's inherited copies; silence its warning.
        require 'sqlite3'
        SQLite3::ForkSafety.suppress_warnings! if defined?(SQLite3::ForkSafety)
        store.db.disconnect

        child = fork do
          go_w.close; done_r.close
          go_r.read(1) # wait until the parent has pinned its read snapshot
          child_store = Sourced::Store.new(Sequel.sqlite(db_path))
          child_store.append(StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'a-9', label: 'X' }))
          done_w.write('x')
          exit!(0) # skip at_exit / RSpec teardown in the child
        end
        go_r.close; done_w.close

        # After the parent's guard read pins the snapshot, release the child and
        # wait (bounded) for it to commit. Without the fix, the child (holding no
        # contended lock) commits immediately and the parent's following write
        # hits BUSY_SNAPSHOT. With the fix, the parent already holds the write
        # lock, so the child blocks; the wait times out and the parent commits
        # first — the child commits afterwards.
        allow(store).to receive(:check_conflicts).and_wrap_original do |orig, *args|
          result = orig.call(*args)
          go_w.write('x'); go_w.close
          IO.select([done_r], nil, nil, 2)
          result
        end

        appended = nil
        error = nil
        begin
          appended = store.append(
            StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'a-9' }),
            guard: guard
          )
        rescue StandardError => e
          error = e
        end
        Process.wait(child)

        expect(error).to be_nil, "expected no BUSY_SNAPSHOT, got #{error&.class}: #{error&.message}"
        expect(appended).to be_a(Integer)
      end
    end
  end

  describe '#read_all' do
    it 'returns a ReadAllResult with messages and last_position' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'a-1', label: 'X' }),
        StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'a-1' })
      ])

      result = store.read_all
      expect(result).to be_a(Sourced::ReadAllResult)
      expect(result.messages.size).to eq(3)
      expect(result.messages.map(&:position)).to eq([1, 2, 3])
      expect(result.last_position).to eq(3)
    end

    it 'supports #each to iterate current page messages' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'a-1', label: 'X' })
      ])

      result = store.read_all
      positions = result.map(&:position)
      expect(positions).to eq([1, 2])
    end

    it '#each without a block returns an enumerator for chaining' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'a-1', label: 'X' })
      ])

      result = store.read_all
      pairs = result.each.with_index.map { |msg, i| [i, msg.position] }
      expect(pairs).to eq([[0, 1], [1, 2]])
    end

    it 'supports destructuring into messages and last_position' do
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

      messages, last_position = store.read_all
      expect(messages.size).to eq(1)
      expect(last_position).to eq(1)
    end

    it 'paginates with from_position and limit' do
      5.times do |i|
        store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: "dev-#{i}", name: "D#{i}" }))
      end

      result1 = store.read_all(limit: 2)
      expect(result1.messages.map(&:position)).to eq([1, 2])
      expect(result1.last_position).to eq(5)

      # from_position is inclusive, so position 2 is included
      result2 = store.read_all(from_position: 2, limit: 2)
      expect(result2.messages.map(&:position)).to eq([2, 3])

      result3 = store.read_all(from_position: 4, limit: 2)
      expect(result3.messages.map(&:position)).to eq([4, 5])
    end

    it 'returns empty messages with last_position 0 for an empty store' do
      result = store.read_all
      expect(result.messages).to eq([])
      expect(result.last_position).to eq(0)
    end

    it 'returns PositionedMessage instances' do
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

      result = store.read_all
      expect(result.messages.first).to be_a(Sourced::PositionedMessage)
      expect(result.messages.first).to be_a(StoreTestMessages::DeviceRegistered)
    end

    describe 'PositionedMessage#to_message' do
      it 'unwraps to the underlying Sourced::Message instance' do
        store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

        wrapped = store.read_all.messages.first
        inner = wrapped.to_message

        expect(wrapped).to be_a(Sourced::PositionedMessage)
        expect(inner).to be_a(StoreTestMessages::DeviceRegistered)
        expect(inner).not_to be_a(Sourced::PositionedMessage)
        expect(inner.payload.device_id).to eq('dev-1')
      end

      it 'allows case/when against wrapped messages via Sourced::Message.===' do
        store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

        wrapped = store.read_all.messages.first
        matched = case wrapped
                  when StoreTestMessages::DeviceRegistered then :device
                  else :other
                  end
        expect(matched).to eq(:device)
      end
    end

    context 'with order: :desc' do
      before do
        5.times do |i|
          store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: "dev-#{i}", name: "D#{i}" }))
        end
      end

      it 'returns messages in descending position order' do
        result = store.read_all(order: :desc)
        expect(result.messages.map(&:position)).to eq([5, 4, 3, 2, 1])
        expect(result.last_position).to eq(5)
      end

      it 'paginates in descending order using from_position (inclusive)' do
        result1 = store.read_all(order: :desc, limit: 2)
        expect(result1.messages.map(&:position)).to eq([5, 4])

        # from_position is inclusive, so position 4 is included
        result2 = store.read_all(from_position: 4, order: :desc, limit: 2)
        expect(result2.messages.map(&:position)).to eq([4, 3])

        result3 = store.read_all(from_position: 2, order: :desc, limit: 2)
        expect(result3.messages.map(&:position)).to eq([2, 1])
      end

      it 'returns only the first message when from_position is 1 (inclusive)' do
        result = store.read_all(from_position: 1, order: :desc)
        expect(result.messages.map(&:position)).to eq([1])
        expect(result.last_position).to eq(5)
      end
    end

    describe '#to_enum' do
      before do
        5.times do |i|
          store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: "dev-#{i}", name: "D#{i}" }))
        end
      end

      it 'iterates all messages across pages in ascending order' do
        result = store.read_all(limit: 2)
        positions = result.to_enum.map(&:position)
        expect(positions).to eq([1, 2, 3, 4, 5])
      end

      it 'iterates all messages across pages in descending order' do
        result = store.read_all(order: :desc, limit: 2)
        positions = result.to_enum.map(&:position)
        expect(positions).to eq([5, 4, 3, 2, 1])
      end

      it 'works when all messages fit in a single page' do
        result = store.read_all(limit: 100)
        positions = result.to_enum.map(&:position)
        expect(positions).to eq([1, 2, 3, 4, 5])
      end

      it 'returns an empty enumerator for an empty store' do
        store.clear!
        result = store.read_all(limit: 2)
        expect(result.to_enum.to_a).to eq([])
      end

      it 'supports lazy enumeration' do
        result = store.read_all(limit: 2)
        first_three = result.to_enum.lazy.take(3).map(&:position).to_a
        expect(first_three).to eq([1, 2, 3])
      end
    end

    context 'with a selector' do
      before do
        store.append([
          StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' }),
          StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'asset-1', label: 'Truck' }),
          StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }),
          StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'Sensor B' })
        ])
      end

      it 'combines with from_position' do
        selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-2')
        # dev-2 registered is at position 4
        result = store.read_all(selector, from_position: 4)
        expect(result.messages.size).to eq(1)
        expect(result.messages.first.payload.device_id).to eq('dev-2')

        # from_position past it returns nothing
        result = store.read_all(selector, from_position: 5)
        expect(result.messages).to be_empty
      end

      it 'reads in descending order from from_position' do
        selector = Sourced::Selector[StoreTestMessages::DeviceRegistered, StoreTestMessages::DeviceBound]
        expect(store.read_all(selector, order: :desc).messages.map(&:position)).to eq([4, 3, 1])
        expect(store.read_all(selector, from_position: 3, order: :desc).messages.map(&:position)).to eq([3, 1])
      end

      it 'raises for a selector with unbound keys' do
        selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id)
        expect { store.read_all(selector) }.to raise_error(Sourced::Selector::UnboundKeyError, /device_id/)
      end
    end
  end

  describe '#read' do
    before do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' }),
        StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'asset-1', label: 'Truck' }),
        StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'Sensor B' })
      ])
    end

    let(:dev1) { Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-1') }

    it 'reads by message type and key' do
      results, = store.read(dev1)
      expect(results.size).to eq(1)
      expect(results.first.type).to eq('store_test.device.registered')
      expect(results.first.payload.device_id).to eq('dev-1')
    end

    it 'reads by a binary key value as text' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-1'.b)
      results, = store.read(selector)
      expect(results.map { |m| m.payload.device_id }).to eq(['dev-1'])
    end

    it 'indexes a binary key value as text' do
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-3'.b, name: 'Sensor C' }))
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-3')
      results, = store.read(selector)
      expect(results.map { |m| m.payload.name }).to eq(['Sensor C'])
    end

    it 'reads several types' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered, StoreTestMessages::DeviceBound]
        .by(:device_id).bind(device_id: 'dev-1')
      results, = store.read(selector)
      expect(results.map(&:type)).to eq(%w[store_test.device.registered store_test.device.bound])
    end

    it 'filters with after_position' do
      # dev-1 registered is at position 1, so after_position: 1 should return nothing
      results, = store.read(dev1, after_position: 1)
      expect(results).to be_empty

      # after_position: 0 should return it
      results, = store.read(dev1, after_position: 0)
      expect(results.size).to eq(1)
    end

    it 'applies limit' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered, StoreTestMessages::DeviceBound]
        .by(:device_id).bind(device_id: 'dev-1')
      results, = store.read(selector, limit: 1)
      expect(results.size).to eq(1)
      expect(results.first.position).to eq(1) # first by position order
    end

    it 'returns empty for a value nothing carries' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'nonexistent')
      results, = store.read(selector)
      expect(results).to be_empty
    end

    it 'reads nothing, and guards nothing, for Selector::NONE' do
      results, guard = store.read(Sourced::Selector::NONE)
      expect(results).to be_empty
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'C' }))
      expect { store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'D' }), guard:) }
        .not_to raise_error
    end

    it 'reads every message of its types with a selector without keys' do
      results, = store.read(Sourced::Selector[StoreTestMessages::DeviceRegistered])
      expect(results.map(&:position)).to eq([1, 4])
    end

    it 'raises for a selector with unbound keys' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id, :name).bind(name: 'Sensor A')
      expect { store.read(selector) }.to raise_error(Sourced::Selector::UnboundKeyError, /device_id/)
    end

    it 'deserializes into correct message subclasses' do
      results, = store.read(dev1)
      msg = results.first
      expect(msg).to be_a(StoreTestMessages::DeviceRegistered)
      expect(msg.id).to match(/\A[0-9a-f-]{36}\z/)
      expect(msg.created_at).to be_a(Time)
    end

    it 'returns a ConsistencyGuard over the selector' do
      _results, guard = store.read(dev1)
      expect(guard).to be_a(Sourced::ConsistencyGuard)
      expect(guard.selector).to eq(dev1)
    end

    it 'guard last_position reflects the last result position' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-2')
      results, guard = store.read(selector)
      # dev-2 is at position 4
      expect(results.size).to eq(1)
      expect(guard.last_position).to eq(4)
    end

    describe '#read_sql' do
      it 'is the query #read runs' do
        selector = Sourced::Selector[StoreTestMessages::DeviceRegistered, StoreTestMessages::DeviceBound]
          .by(:device_id).bind(device_id: 'dev-1')
        sql = store.read_sql(selector, after_position: 1, limit: 5)

        expect(sql).to include('LIMIT 5')
        expect(store.db.fetch(sql).map { |row| row[:position] })
          .to eq(store.read(selector, after_position: 1, limit: 5).messages.map(&:position))
      end

      it 'is nil when the read runs no query' do
        expect(store.read_sql(Sourced::Selector::NONE)).to be_nil
        expect(store.read_sql(Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'nope'))).to be_nil
      end

      it 'raises for a selector with unbound keys' do
        expect { store.read_sql(Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id)) }
          .to raise_error(Sourced::Selector::UnboundKeyError)
      end
    end

    it 'guard last_position falls back to 0 when no results' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'nonexistent')
      _results, guard = store.read(selector)
      expect(guard.last_position).to eq(0)
    end

    it 'guard last_position falls back to after_position when no results and after_position given' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'nonexistent')
      _results, guard = store.read(selector, after_position: 2)
      expect(guard.last_position).to eq(2)
    end
  end

  describe '#read with several keys' do
    before do
      store.append([
        # Two DeviceBound events with different (device_id, asset_id) combinations
        StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }),
        StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-2' }),
        StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-2', asset_id: 'asset-1' }),
        # A message carrying only one of the keys
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' }),
      ])
    end

    let(:selector) do
      Sourced::Selector[StoreTestMessages::DeviceBound, StoreTestMessages::DeviceRegistered]
        .by(:device_id, :asset_id).bind(device_id: 'dev-1', asset_id: 'asset-1')
    end

    it 'selects messages whose every key they carry has the bound value' do
      results, = store.read(selector)
      expect(results.map(&:position)).to eq([1, 4])
    end

    it 'guard detects conflicts in the partition' do
      _results, guard = store.read(selector)

      store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }))

      expect {
        store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }), guard:)
      }.to raise_error(Sourced::ConcurrentAppendError)
    end

    it 'guard detects a message carrying only some of the keys' do
      _results, guard = store.read(selector)

      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor B' }))

      expect {
        store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }), guard:)
      }.to raise_error(Sourced::ConcurrentAppendError)
    end

    it 'guard does NOT flag writes to a different partition as conflicts' do
      _results, guard = store.read(selector)

      store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-2' }))

      expect {
        store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }), guard:)
      }.not_to raise_error
    end
  end

  describe '#read with several parts' do
    before do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' }), # 1
        StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'asset-1', label: 'Truck' }),   # 2
        StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }),   # 3
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'Sensor B' }), # 4
        StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'asset-2', label: 'Van' })      # 5
      ])
    end

    let(:selector) do
      (Sourced::Selector[StoreTestMessages::DeviceRegistered, StoreTestMessages::DeviceBound].by(:device_id) +
       Sourced::Selector[StoreTestMessages::AssetRegistered, StoreTestMessages::DeviceBound].by(:asset_id))
        .bind(device_id: 'dev-1', asset_id: 'asset-1')
    end

    it 'reads what any part selects, in position order, each message once' do
      results, = store.read(selector)
      expect(results.map(&:position)).to eq([1, 2, 3])
    end

    it 'pages parts without keys with keyed parts, in either order' do
      selector = Sourced::Selector[StoreTestMessages::AssetRegistered] +
                 Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-1')
      expect(store.read_all(selector, limit: 2).to_enum.map(&:position)).to eq([1, 2, 5])
      expect(store.read_all(selector, limit: 2, order: :desc).to_enum.map(&:position)).to eq([5, 2, 1])
      expect(store.read(selector, after_position: 1, limit: 1).messages.map(&:position)).to eq([2])
    end

    it 'raises for a guard over a selector with unbound keys' do
      guard = Sourced::ConsistencyGuard.new(selector: Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), last_position: 0)
      expect {
        store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'X' }), guard:)
      }.to raise_error(Sourced::Selector::UnboundKeyError)
    end

    it 'reads several values of one key' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-1') +
                 Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-2')
      results, = store.read(selector)
      expect(results.map(&:position)).to eq([1, 4])
    end

    it 'mixes keyed parts and parts without keys' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-2') +
                 Sourced::Selector[StoreTestMessages::AssetRegistered]
      results, = store.read(selector)
      expect(results.map(&:position)).to eq([2, 4, 5])
    end

    it 'reads the parts whose key pairs exist when others have none yet' do
      selector = (Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id) +
                  Sourced::Selector[StoreTestMessages::AssetRegistered].by(:asset_id))
        .bind(device_id: 'dev-1', asset_id: 'asset-9')
      results, guard = store.read(selector)
      expect(results.map(&:position)).to eq([1])

      store.append(StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'asset-9', label: 'New' }))
      expect {
        store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-9' }), guard:)
      }.to raise_error(Sourced::ConcurrentAppendError)
    end

    it 'applies after_position and limit across parts' do
      results, guard = store.read(selector, after_position: 1, limit: 1)
      expect(results.map(&:position)).to eq([2])
      expect(guard.last_position).to eq(2)
    end

    it 'guard conflicts with an append any part selects' do
      [
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'X' }),
        StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'asset-1', label: 'X' })
      ].each do |msg|
        _results, guard = store.read(selector)
        store.append(msg)
        expect {
          store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }), guard:)
        }.to raise_error(Sourced::ConcurrentAppendError)
      end
    end

    it 'guard does not conflict with an append no part selects' do
      _results, guard = store.read(selector)
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'X' }),
        StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'asset-2', label: 'X' }),
        # another value of each part's key
        StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-2', asset_id: 'asset-2' })
      ])
      expect {
        store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }), guard:)
      }.not_to raise_error
    end

    it 'guard and read match the same messages' do
      appended = [
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'in' }),   # device part
        StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-7' }), # device part only
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-3', name: 'out' }),  # neither
        StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'asset-1', label: 'in' })   # asset part
      ]
      appended.each do |msg|
        guard = Sourced::ConsistencyGuard.new(selector: selector, last_position: store.latest_position)
        store.append(msg)
        selected = store.read(selector, after_position: guard.last_position).messages.any?
        conflicts = begin
          store.append(StoreTestMessages::NoteAdded.new(payload: { text: 'probe' }), guard:)
          false
        rescue Sourced::ConcurrentAppendError
          true
        end
        expect(conflicts).to eq(selected), "#{msg.payload.to_h}: read #{selected}, conflict #{conflicts}"
      end
    end
  end

  describe '#latest_position' do
    it 'returns 0 for empty store' do
      expect(store.latest_position).to eq(0)
    end

    it 'returns max position after appends' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      ])
      expect(store.latest_position).to eq(2)
    end
  end

  describe '#clear!' do
    it 'deletes all data and resets position' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      expect(store.latest_position).to eq(1)

      store.clear!

      expect(store.latest_position).to eq(0)
      expect(db[:sourced_messages].count).to eq(0)
      expect(db[:sourced_key_pairs].count).to eq(0)
      expect(db[:sourced_message_key_pairs].count).to eq(0)
    end

    it 'resets autoincrement so next position starts from 1' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      store.clear!

      pos = store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      )
      expect(pos).to eq(1)
    end

    it 'clears consumer groups, offsets, and offset_key_pairs' do
      store.register_consumer_group('test_group', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      store.claim_next('test_group',
        Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id),
        worker_id: 'w-1')

      store.clear!

      expect(db[:sourced_consumer_groups].count).to eq(0)
      expect(db[:sourced_offsets].count).to eq(0)
      expect(db[:sourced_offset_key_pairs].count).to eq(0)
    end
  end

  describe '#register_consumer_group' do
    it 'creates row with active status' do
      store.register_consumer_group('my_group')
      row = db[:sourced_consumer_groups].where(group_id: 'my_group').first
      expect(row).not_to be_nil
      expect(row[:status]).to eq('active')
      expect(row[:created_at]).not_to be_nil
      expect(row[:updated_at]).not_to be_nil
    end

    it 'is idempotent' do
      store.register_consumer_group('my_group')
      expect { store.register_consumer_group('my_group') }.not_to raise_error
      expect(db[:sourced_consumer_groups].where(group_id: 'my_group').count).to eq(1)
    end

  end

  describe '#register_consumer_group with start_from' do
    let(:selector) { Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id) }
    # Appends through a store that registers no group, so offsets come from
    # claim_next's discovery rather than append's eager creation.
    let(:other) { described_class.new(db) }

    def device(id, name = 'A', **attrs)
      StoreTestMessages::DeviceRegistered.new(payload: { device_id: id, name: }, **attrs)
    end

    # Claims and acks until nothing is left, returning the positions processed.
    def drain(store, group_id, selector)
      claim_and_ack_all(store, group_id, selector).flat_map { |claim| claim.messages.map(&:position) }.sort
    end

    def start_position(group_id) = db[:sourced_consumer_groups].where(group_id:).get(:start_position)

    it 'starts at the beginning by default' do
      store.append([device('dev-1'), device('dev-2')])
      store.register_consumer_group('my_group', selector)

      expect(start_position('my_group')).to eq(0)
      expect(drain(store, 'my_group', selector)).to eq([1, 2])
    end

    it ':now skips what is in the log, in partitions with later messages and new ones' do
      store.append([device('dev-1'), device('dev-2')])
      store.register_consumer_group('my_group', selector, start_from: :now)
      store.append([device('dev-3'), device('dev-1', 'B')])

      expect(start_position('my_group')).to eq(2)
      expect(drain(store, 'my_group', selector)).to eq([3, 4])
    end

    it 'starts offsets that discovery creates at the floor' do
      other.append([device('dev-1'), device('dev-2')])
      store.register_consumer_group('my_group', selector, start_from: :now)
      other.append([device('dev-1', 'B')])

      expect(drain(store, 'my_group', selector)).to eq([3])
      expect(db[:sourced_offsets].select_map(:partition_key)).to eq(['device_id:dev-1'])
    end

    it 'is fixed when the group is created: later registrations, from any store, leave it' do
      store.append([device('dev-1')])
      store.register_consumer_group('my_group', selector, start_from: :now)
      store.append([device('dev-2')])

      later = described_class.new(db)
      later.register_consumer_group('my_group', selector, start_from: :beginning)
      later.register_consumer_group('my_group', selector, start_from: :now)
      later.append([device('dev-1', 'B')])

      expect(start_position('my_group')).to eq(1)
      expect(drain(later, 'my_group', selector)).to eq([2, 3])
    end

    it 'starts after an explicit position' do
      store.append([device('dev-1'), device('dev-1', 'B'), device('dev-2')])
      store.register_consumer_group('my_group', selector, start_from: { position: 1 })

      expect(drain(store, 'my_group', selector)).to eq([2, 3])
    end

    it 'starts a Time just before the first message, by position, created at or after it' do
      at = Time.utc(2026, 12, 1, 10)
      store.append([
        device('dev-1', created_at: at),
        device('dev-2', created_at: at + 60),
        device('dev-3', created_at: at + 30) # appended with an earlier created_at
      ])
      store.register_consumer_group('my_group', selector, start_from: at + 30)

      expect(start_position('my_group')).to eq(1)
      expect(drain(store, 'my_group', selector)).to eq([2, 3])
    end

    it "starts a Time with microseconds at the message created then, though the log keeps milliseconds" do
      at = Time.utc(2026, 12, 1, 10, 0, Rational(123_456, 1_000_000))
      store.append([device('dev-1', created_at: at - 1), device('dev-2', created_at: at)])
      store.register_consumer_group('my_group', selector, start_from: at)

      expect(drain(store, 'my_group', selector)).to eq([2])
    end

    it 'starts a Time after every message at the log end' do
      store.append([device('dev-1', created_at: Time.utc(2026, 12, 1))])
      store.register_consumer_group('my_group', selector, start_from: Time.utc(2026, 12, 2))

      expect(start_position('my_group')).to eq(1)
    end

    it 'calls a callable once, when the group is created' do
      calls = 0
      start_from = -> { calls += 1; :now }
      store.append([device('dev-1')])
      store.register_consumer_group('my_group', selector, start_from:)
      store.register_consumer_group('my_group', selector, start_from:)

      expect(start_position('my_group')).to eq(1)
      expect(calls).to eq(1)
    end

    it 'raises for a value that names no position, creating no group' do
      [:later, { position: -1 }, 'now', -> { -> { :now } }].each do |start_from|
        expect { store.register_consumer_group('my_group', selector, start_from:) }
          .to raise_error(ArgumentError, /invalid start_from/)
      end
      expect(db[:sourced_consumer_groups].count).to eq(0)
    end

    it 'raises for an invalid value for a group that exists, without calling a callable' do
      store.register_consumer_group('my_group', selector)

      expect { store.register_consumer_group('my_group', selector, start_from: :nwo) }
        .to raise_error(ArgumentError, /invalid start_from :nwo/)
      expect { store.register_consumer_group('my_group', selector, start_from: -> { raise 'called' }) }
        .not_to raise_error
    end

    it 'starts offsets that advance_offset creates at the floor' do
      store.append([device('dev-1'), device('dev-1', 'B')])
      store.register_consumer_group('my_group', selector, start_from: :now)
      store.advance_offset('my_group', partition: { 'device_id' => 'dev-1' }, position: 1)

      expect(db[:sourced_offsets].get(:last_position)).to eq(2)
    end

    it 'applies to id-partitioned queues' do
      queue = Sourced::Selector[StoreTestMessages::DeviceRegistered].by_message_id
      store.register_consumer_group('jobs', queue, exclusive: true)
      store.append([device('dev-1')])
      store.register_consumer_group('late_jobs', Sourced::Selector[StoreTestMessages::DeviceRegistered].by_message_id,
                                    exclusive: true, start_from: :now)
      store.append([device('dev-2')])

      expect(drain(store, 'late_jobs', queue)).to eq([2])
    end

    it 'never processes messages before the floor of a type the group starts claiming' do
      store.append([
        device('dev-1'),
        StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'a-1' })
      ])
      store.register_consumer_group('my_group', selector, start_from: :now)
      store.append([device('dev-1', 'B')])
      expect(drain(store, 'my_group', selector)).to eq([3])

      wider = Sourced::Selector[StoreTestMessages::DeviceRegistered, StoreTestMessages::DeviceBound].by(:device_id)
      next_deploy = described_class.new(db)
      next_deploy.register_consumer_group('my_group', wider)
      next_deploy.reclaim_consumer_groups
      next_deploy.append([StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'a-2' })])

      expect(drain(next_deploy, 'my_group', wider)).to eq([4])
    end

    it 'is where a reset rewinds to' do
      store.append([device('dev-1')])
      store.register_consumer_group('my_group', selector, start_from: :now)
      store.append([device('dev-1', 'B'), device('dev-2')])
      expect(drain(store, 'my_group', selector)).to eq([2, 3])

      store.stop_consumer_group('my_group')
      store.reset_consumer_group('my_group')
      store.start_consumer_group('my_group')

      expect(db[:sourced_offsets].select_map(:last_position)).to eq([1, 1])
      claims = 2.times.map { store.claim_next('my_group', selector, worker_id: 'w-1') }
      expect(claims.map(&:replaying)).to eq([true, true])
      expect(claims.flat_map(&:messages).map(&:position).sort).to eq([2, 3])
    end

    it 'counts offsets at the floor as unprocessed in stats' do
      store.append([device('dev-1')])
      store.register_consumer_group('my_group', selector, start_from: :now)
      store.append([device('dev-1', 'B')])

      group = store.stats.groups.find { |g| g[:group_id] == 'my_group' }
      expect(group.values_at(:oldest_processed, :newest_processed, :partition_count)).to eq([0, 0, 1])
    end
  end

  describe '#reclaim_consumer_groups warning about newly claimed types' do
    let(:logger) { instance_double('Logger', info: nil, warn: nil, debug: nil) }
    let(:narrow) { Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id) }
    let(:wide) { Sourced::Selector[StoreTestMessages::DeviceRegistered, StoreTestMessages::DeviceBound].by(:device_id) }
    let(:next_deploy) { described_class.new(db, logger:) }

    def bound(device_id = 'dev-1') = StoreTestMessages::DeviceBound.new(payload: { device_id:, asset_id: 'a-1' })

    it 'warns once for a type the new rule claims with messages in the log' do
      store.register_consumer_group('my_group', narrow)
      store.append([bound])

      next_deploy.register_consumer_group('my_group', wide)
      expect(db[:sourced_consumer_groups].get(:claim_types)).to eq(JSON.dump(['store_test.device.registered']))
      next_deploy.reclaim_consumer_groups
      next_deploy.reclaim_consumer_groups

      expect(logger).to have_received(:warn)
        .with(/consumer group my_group now claims store_test.device.bound, which has messages in the log/).once
      expect(db[:sourced_consumer_groups].get(:claim_types))
        .to eq(JSON.dump(['store_test.device.bound', 'store_test.device.registered']))
    end

    it 'says nothing for a new type with no messages' do
      store.register_consumer_group('my_group', narrow)
      store.append([StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })])

      next_deploy.register_consumer_group('my_group', wide)
      next_deploy.reclaim_consumer_groups

      expect(logger).not_to have_received(:warn)
    end

    it "says nothing for messages before the group's start_position" do
      store.append([bound])
      store.register_consumer_group('my_group', narrow, start_from: :now)

      next_deploy.register_consumer_group('my_group', wide)
      next_deploy.reclaim_consumer_groups

      expect(logger).not_to have_received(:warn)
    end

    it 'says nothing for a group whose row has no previous types' do
      store.register_consumer_group('my_group', narrow)
      store.append([bound])
      db[:sourced_consumer_groups].update(claim_types: nil)

      next_deploy.register_consumer_group('my_group', wide)
      next_deploy.reclaim_consumer_groups

      expect(logger).not_to have_received(:warn)
    end
  end

  describe '#consumer_group_active?' do
    it 'returns true for active group' do
      store.register_consumer_group('my_group')
      expect(store.consumer_group_active?('my_group')).to be true
    end

    it 'returns false for stopped group' do
      store.register_consumer_group('my_group')
      store.stop_consumer_group('my_group')
      expect(store.consumer_group_active?('my_group')).to be false
    end

    it 'returns false for nonexistent group' do
      expect(store.consumer_group_active?('nope')).to be false
    end

    it 'accepts an object responding to #group_id' do
      store.register_consumer_group('my_group')
      reactor = double('reactor', group_id: 'my_group')
      expect(store.consumer_group_active?(reactor)).to be true
    end
  end

  describe '#stop/start_consumer_group' do
    it 'raises for a group that is not registered, naming the registered ones' do
      store.register_consumer_group('my_group')

      %i[stop_consumer_group start_consumer_group reset_consumer_group].each do |method|
        expect { store.public_send(method, 'typo') }
          .to raise_error(Sourced::Store::UnknownConsumerGroupError, /No consumer group "typo".*registered groups: my_group/)
      end
      expect { store.updating_consumer_group('typo') { |_| } }.to raise_error(Sourced::Store::UnknownConsumerGroupError)
    end

    it 'toggles status' do
      store.register_consumer_group('my_group')
      store.stop_consumer_group('my_group')
      expect(store.consumer_group_active?('my_group')).to be false

      store.start_consumer_group('my_group')
      expect(store.consumer_group_active?('my_group')).to be true
    end

    it 'accepts an object responding to #group_id' do
      store.register_consumer_group('my_group')
      reactor = double('reactor', group_id: 'my_group')

      store.stop_consumer_group(reactor)
      expect(store.consumer_group_active?('my_group')).to be false

      store.start_consumer_group(reactor)
      expect(store.consumer_group_active?('my_group')).to be true
    end

    it 'start_consumer_group starts a retrying group without waiting, clearing retry_at and error_context' do
      store.register_consumer_group('my_group')

      store.updating_consumer_group('my_group') do |group|
        group.retry(Time.now + 60, exception: RuntimeError.new('boom'))
      end

      row = db[:sourced_consumer_groups].where(group_id: 'my_group').first
      expect(row[:status]).to eq('retrying')
      expect(row[:retry_at]).not_to be_nil

      store.start_consumer_group('my_group')

      row = db[:sourced_consumer_groups].where(group_id: 'my_group').first
      expect(row[:retry_at]).to be_nil
      expect(JSON.parse(row[:error_context])).to eq('retry_count' => 0)
      expect(row[:status]).to eq('active')
    end

    it "raises for a change the group's status doesn't accept, writing nothing" do
      store.register_consumer_group('my_group')

      expect { store.start_consumer_group('my_group') }
        .to raise_error(Sourced::Store::InvalidConsumerGroupTransitionError,
                        "Can't start consumer group my_group: it's active. It accepts: stop")

      store.stop_consumer_group('my_group', 'maintenance')
      updated_at = db[:sourced_consumer_groups].where(group_id: 'my_group').get(:updated_at)
      expect { store.stop_consumer_group('my_group') }
        .to raise_error(Sourced::Store::InvalidConsumerGroupTransitionError) { |e|
          expect(e.group_id).to eq('my_group')
          expect(e.status).to eq('stopped')
          expect(e.command).to eq(Sourced::ConsumerGroupMachine::Stop)
          expect(e.available).to contain_exactly(Sourced::ConsumerGroupMachine::Start, Sourced::ConsumerGroupMachine::Reset)
        }
      row = db[:sourced_consumer_groups].where(group_id: 'my_group').first
      expect(row[:updated_at]).to eq(updated_at)
      expect(JSON.parse(row[:error_context])).to eq('retry_count' => 0, 'message' => 'maintenance')
    end
  end

  describe '#updating_consumer_group' do
    before do
      store.register_consumer_group('my_group')
    end

    it 'yields a GroupUpdater and persists a retry: status, error_context and retry_at' do
      retry_at = Time.now + 30
      store.updating_consumer_group('my_group', offset_id: 7) do |group|
        expect(group).to be_a(Sourced::GroupUpdater)
        group.retry(retry_at, exception: RuntimeError.new('boom'))
      end

      row = db[:sourced_consumer_groups].where(group_id: 'my_group').first
      expect(row[:status]).to eq('retrying')
      expect(row[:retry_at]).to eq(retry_at.getutc.iso8601)
      ctx = Sourced::ConsumerGroupMachine.decode_context(JSON.parse(row[:error_context]))
      expect(ctx).to eq(
        retry_count: 1, retry_at: Time.iso8601(retry_at.iso8601(6)), offset_id: 7,
        exception_class: 'RuntimeError', exception_message: 'boom'
      )
    end

    it 'counts retries across successive calls' do
      store.updating_consumer_group('my_group') do |group|
        group.retry(Time.now + 30)
      end

      store.updating_consumer_group('my_group') do |group|
        expect(group.status).to eq('retrying')
        expect(group.error_context[:retry_count]).to eq(1)
        group.retry(Time.now + 60)
      end

      row = db[:sourced_consumer_groups].where(group_id: 'my_group').first
      expect(JSON.parse(row[:error_context])['retry_count']).to eq(2)
    end

    it "ignores a worker's change the status doesn't accept, writing nothing" do
      store.stop_consumer_group('my_group', 'maintenance')
      before = db[:sourced_consumer_groups].where(group_id: 'my_group').first

      store.updating_consumer_group('my_group') do |group|
        group.fail(exception: RuntimeError.new('in flight'))
        group.retry(Time.now + 30)
      end

      expect(db[:sourced_consumer_groups].where(group_id: 'my_group').first).to eq(before)
    end

    it 'recovers a retrying group when the claim its retry was for is processed' do
      store.updating_consumer_group('my_group', offset_id: 7) { |group| group.retry(Time.now - 1) }

      store.updating_consumer_group('my_group') { |group| group.recover(offset_id: 8) }
      expect(db[:sourced_consumer_groups].where(group_id: 'my_group').get(:status)).to eq('retrying')

      store.updating_consumer_group('my_group') { |group| group.recover(offset_id: 7) }
      row = db[:sourced_consumer_groups].where(group_id: 'my_group').first
      expect(row[:status]).to eq('active')
      expect(row[:retry_at]).to be_nil
      expect(JSON.parse(row[:error_context])).to eq('retry_count' => 0)
    end

    it 'writes nothing when the block raises' do
      before = db[:sourced_consumer_groups].where(group_id: 'my_group').first
      expect {
        store.updating_consumer_group('my_group') do |group|
          group.stop(message: 'x')
          raise 'oops'
        end
      }.to raise_error('oops')
      expect(db[:sourced_consumer_groups].where(group_id: 'my_group').first).to eq(before)
    end

    it 'raises for a nonexistent group' do
      expect {
        store.updating_consumer_group('nonexistent') { |_| }
      }.to raise_error(Sourced::Store::UnknownConsumerGroupError, /No consumer group "nonexistent"/)
    end

    it 'stop sets status to STOPPED and clears retry_at' do
      # First set a retry_at
      store.updating_consumer_group('my_group') do |group|
        group.retry(Time.now + 30)
      end

      store.updating_consumer_group('my_group') do |group|
        group.stop(message: 'operator requested shutdown')
      end

      row = db[:sourced_consumer_groups].where(group_id: 'my_group').first
      expect(row[:status]).to eq('stopped')
      expect(row[:retry_at]).to be_nil
    end

    it 'fail sets status to FAILED, clears retry_at and records the exception with its backtrace' do
      store.updating_consumer_group('my_group') do |group|
        group.retry(Time.now + 30)
      end

      err = begin
        raise 'test error'
      rescue => e
        e
      end
      store.updating_consumer_group('my_group') do |group|
        group.fail(exception: err)
      end

      row = db[:sourced_consumer_groups].where(group_id: 'my_group').first
      expect(row[:status]).to eq('failed')
      expect(row[:retry_at]).to be_nil
      ctx = JSON.parse(row[:error_context], symbolize_names: true)
      expect(ctx[:exception_class]).to eq('RuntimeError')
      expect(ctx[:exception_message]).to eq('test error')
      expect(ctx[:exception_backtrace]).to eq(err.backtrace)
    end
  end

  describe '#reset_consumer_group' do
    it 'rewinds every offset, recording where its cursor was as replay_until' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id)
      store.register_consumer_group('my_group', selector)
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      ])
      claim = store.claim_next('my_group', selector, worker_id: 'w-1')
      store.ack('my_group', offset_id: claim.offset_id, version: claim.offset_version, position: claim.messages.last.position)
      store.claim_next('my_group', selector, worker_id: 'w-1')

      store.stop_consumer_group('my_group')
      store.reset_consumer_group('my_group')

      offsets = db[:sourced_offsets].order(:partition_key).all
      expect(offsets.map { |o| o.values_at(:partition_key, :last_position, :replay_until, :claimed) })
        .to eq([['device_id:dev-1', 0, 1, 0], ['device_id:dev-2', 0, 0, 0]])
      expect(store.consumer_group_active?('my_group')).to be(false)
    end

    it 'keeps replay_until across resets until the cursor passes it' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id)
      store.register_consumer_group('my_group', selector)
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' })
      ])
      claim = store.claim_next('my_group', selector, worker_id: 'w-1')
      store.ack('my_group', offset_id: claim.offset_id, version: claim.offset_version, position: 2)
      store.stop_consumer_group('my_group')
      store.reset_consumer_group('my_group')
      store.start_consumer_group('my_group')

      claim = store.claim_next('my_group', selector, worker_id: 'w-1', batch_size: 1)
      store.ack('my_group', offset_id: claim.offset_id, version: claim.offset_version, position: 1)
      store.stop_consumer_group('my_group')
      store.reset_consumer_group('my_group')
      store.start_consumer_group('my_group')

      expect(store.claim_next('my_group', selector, worker_id: 'w-1').replaying).to be(true)
    end

    it 'raises for an active group, keeping its offsets' do
      store.register_consumer_group('my_group', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      store.claim_next('my_group',
        Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id),
        worker_id: 'w-1')

      expect { store.reset_consumer_group('my_group') }
        .to raise_error(Sourced::Store::InvalidConsumerGroupTransitionError, /Can't reset consumer group my_group: it's active/)
      expect(db[:sourced_offsets].count).to be > 0
    end

    it 'accepts an object responding to #group_id' do
      store.register_consumer_group('my_group', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      store.claim_next('my_group',
        Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id),
        worker_id: 'w-1')

      reactor = double('reactor', group_id: 'my_group')
      store.stop_consumer_group(reactor)
      store.reset_consumer_group(reactor)
      expect(db[:sourced_offsets].select_map(:claimed)).to all(eq(0))
    end

    it 'is a no-op for queue-mode groups (offsets kept)' do
      store.register_consumer_group('queue_group', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), exclusive: true)
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      store.claim_next('queue_group',
        Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id),
        worker_id: 'w-1')

      expect(db[:sourced_offsets].count).to be > 0
      store.reset_consumer_group('queue_group')
      expect(db[:sourced_offsets].count).to be > 0
    end
  end

  describe '#claim_next (single attribute partition)' do
    let(:group_id) { 'single-test' }
    let(:selector) { Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id) }

    before do
      store.register_consumer_group(group_id, selector)
    end

    it 'raises for a group registered without partition keys' do
      store.register_consumer_group('keyless')
      expect { store.claim_next('keyless', selector, worker_id: 'w-1') }
        .to raise_error(ArgumentError, /registered with partition keys nil, not \["device_id"\]/)
    end

    it 'raises for a group registered with other partition keys' do
      store.register_consumer_group('by_asset', Sourced::Selector[StoreTestMessages::AssetRegistered].by(:asset_id))
      expect { store.claim_next('by_asset', selector, worker_id: 'w-1') }
        .to raise_error(ArgumentError, /registered with partition keys \["asset_id"\], not \["device_id"\]/)
    end

    it 'claims a group registered by another store, with offsets it discovers' do
      Sourced::Store.new(db).register_consumer_group('elsewhere', selector)
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

      claim = store.claim_next('elsewhere', selector, worker_id: 'w-1')
      expect(claim.partition_value).to eq('device_id' => 'dev-1')
      store.ack('elsewhere', offset_id: claim.offset_id, version: claim.offset_version, position: claim.messages.last.position)
      expect(store.claim_next('elsewhere', selector, worker_id: 'w-1')).to be_nil

      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' }))
      expect(store.claim_next('elsewhere', selector, worker_id: 'w-1').messages.map { _1.payload.name }).to eq(['B'])
    end

    it 'lazily discovers and creates offsets for new partitions' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(db[:sourced_offsets].count).to be >= 1
    end

    it 'returns nil when no pending messages' do
      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result).to be_nil
    end

    it 'returns messages for next unclaimed partition with correct shape' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result).not_to be_nil
      expect(result).to be_a(Sourced::ClaimResult)
      expect(result.offset_id).to be_a(Integer)
      expect(result.key_pair_ids).to be_a(Array)
      expect(result.partition_key).to eq('device_id:dev-1')
      expect(result.partition_value).to eq({ 'device_id' => 'dev-1' })
      expect(result.messages).to be_a(Array)
      expect(result.messages.size).to eq(1)
      expect(result.messages.first).to be_a(StoreTestMessages::DeviceRegistered)
      expect(result.messages.first.position).to eq(1)
      expect(result.guard).to have_attributes(class: Sourced::ConsistencyGuard, selector: an_instance_of(Sourced::Selector))
    end

    it 'returns multiple pending messages for same partition' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' })
      ])

      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result.messages.size).to eq(2)
    end

    it 'skips claimed partitions — second worker gets different partition' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      ])

      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      r2 = store.claim_next(group_id, selector, worker_id: 'w-2')

      expect(r1.partition_key).not_to eq(r2.partition_key)
    end

    it 'returns nil when all partitions claimed' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      store.claim_next(group_id, selector, worker_id: 'w-1')
      result = store.claim_next(group_id, selector, worker_id: 'w-2')
      expect(result).to be_nil
    end

    it "only claims the selector's types" do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      result = store.claim_next(group_id, Sourced::Selector[StoreTestMessages::AssetRegistered].by(:device_id), worker_id: 'w-1')
      expect(result).to be_nil
    end

    it 'claims nothing for Selector::NONE' do
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

      expect(store.claim_next(group_id, Sourced::Selector::NONE, worker_id: 'w-1')).to be_nil
    end

    it 'raises for parts with different keys' do
      mixed = selector + Sourced::Selector[StoreTestMessages::AssetRegistered].by(:asset_id)

      expect { store.claim_next(group_id, mixed, worker_id: 'w-1') }
        .to raise_error(ArgumentError, /must all have the same partition keys/)
      expect { store.register_consumer_group('mixed-keys', mixed) }
        .to raise_error(ArgumentError, /must all have the same partition keys/)
    end

    it 'raises for a selector without keys' do
      expect { store.claim_next(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered], worker_id: 'w-1') }
        .to raise_error(ArgumentError, /has no partition keys/)
    end

    it 'raises for a bound selector' do
      expect { store.claim_next(group_id, selector.bind(device_id: 'dev-1'), worker_id: 'w-1') }
        .to raise_error(ArgumentError, /claims bind its keys/)
    end

    it 'only returns messages after last_position' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: r1.messages.last.position)

      # Append another message for same partition
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A updated' })
      )

      r2 = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(r2.messages.size).to eq(1)
      expect(r2.messages.first.payload.name).to eq('A updated')
    end

    it 'returns nil for stopped consumer group' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      store.stop_consumer_group(group_id)

      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result).to be_nil
    end

    it 'returns nil when retry_at is in the future' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      # Set retry_at to the future
      store.updating_consumer_group(group_id) do |group|
        group.retry(Time.now + 3600)
      end

      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result).to be_nil
    end

    it 'returns nil when retry_at is in the future across a clock change' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      tz = ENV['TZ']
      ENV['TZ'] = 'Europe/London'
      # 01:30 BST: an hour later is 01:30 GMT, the same local wall-clock time.
      Timecop.freeze(Time.utc(2026, 10, 25, 0, 30).getlocal) do
        store.updating_consumer_group(group_id) { |group| group.retry(Time.now + 3600) }

        result = store.claim_next(group_id, selector, worker_id: 'w-1')
        expect(result).to be_nil
      end
    ensure
      ENV['TZ'] = tz
    end

    it 'returns claims when retry_at is in the past' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      # Set retry_at to the past
      store.updating_consumer_group(group_id) do |group|
        group.retry(Time.now - 1)
      end

      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result).not_to be_nil
      expect(db[:sourced_consumer_groups].where(group_id:).get(:status)).to eq('retrying')
    end

    it "flags the claim of the partition a retrying group failed on as retrying, and no other" do
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' }))

      failed = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(failed.retrying).to be(false)
      store.release(group_id, offset_id: failed.offset_id, version: failed.offset_version)
      store.updating_consumer_group(group_id, offset_id: failed.offset_id) { |group| group.retry(Time.now - 1) }

      again = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(again.offset_id).to eq(failed.offset_id)
      expect(again.retrying).to be(true)

      other = store.claim_next(group_id, selector, worker_id: 'w-2')
      expect(other.partition_value).to eq('device_id' => 'dev-2')
      expect(other.retrying).to be(false)
    end

    it 'prioritizes partition with earliest pending message' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      )
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      # dev-2 was appended first (position 1), so it should be prioritized
      expect(result.partition_value).to eq({ 'device_id' => 'dev-2' })
    end

    it 'bootstraps newly appeared partitions on subsequent calls' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: r1.messages.last.position)

      # New partition appears
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-3', name: 'C' })
      )

      r2 = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(r2).not_to be_nil
      expect(r2.partition_value).to eq({ 'device_id' => 'dev-3' })
    end

    it 'returns a partition guard over the claimed partition and handled types' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      result = store.claim_next(group_id, selector, worker_id: 'w-1')

      expect(result.guard).to eq(Sourced::ConsistencyGuard.new(
        selector: Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id).bind(device_id: 'dev-1'),
        last_position: result.messages.last.position
      ))
    end

    it 'guard can be used for optimistic concurrency on append' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      result = store.claim_next(group_id, selector, worker_id: 'w-1')

      # No concurrent writes — append with guard succeeds
      new_event = StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' })
      expect { store.append(new_event, guard: result.guard) }.not_to raise_error

      store.ack(group_id, offset_id: result.offset_id, version: result.offset_version, position: result.messages.last.position)
    end

    it 'guard detects concurrent conflicting writes' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      result = store.claim_next(group_id, selector, worker_id: 'w-1')

      # Simulate concurrent write after claim
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Concurrent' })
      )

      new_event = StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' })
      expect {
        store.append(new_event, guard: result.guard)
      }.to raise_error(Sourced::ConcurrentAppendError)
    end

    it 'replaying is false when consumer group has never processed the partition' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result.replaying).to be false
    end

    it 'replaying is false for new messages after ack' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: r1.messages.last.position)

      # New message arrives after ack
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' })
      )

      r2 = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(r2.replaying).to be false
    end

    it 'replaying is true when offset is reset and messages are re-claimed' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' })
      ])

      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: r1.messages.last.position)

      # Reset: the cursor was at 2
      store.stop_consumer_group(group_id)
      store.reset_consumer_group(group_id)
      store.start_consumer_group(group_id)

      # Re-claim same messages: replaying, at or below replay_until
      r2 = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(r2.replaying).to be true
      expect(r2.messages.size).to eq(2)
    end

    it 'replaying transitions to false once consumer passes replay_until after reset' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      # Process and ack up to position 1
      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: r1.messages.last.position)

      # Reset offsets
      store.stop_consumer_group(group_id)
      store.reset_consumer_group(group_id)
      store.start_consumer_group(group_id)

      # Add a new message at position 2
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' })
      )

      # The batch is cut at replay_until (1): a replay, then what's new
      r2 = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(r2.messages.map(&:position)).to eq([1])
      expect(r2.replaying).to be true
      store.ack(group_id, offset_id: r2.offset_id, version: r2.offset_version, position: 1)

      r3 = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(r3.messages.map(&:position)).to eq([2])
      expect(r3.replaying).to be false
    end

    it "makes acks for claims taken before a reset no-ops" do
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
      stale = store.claim_next(group_id, selector, worker_id: 'w-1')

      store.stop_consumer_group(group_id)
      store.reset_consumer_group(group_id)
      store.ack(group_id, offset_id: stale.offset_id, version: stale.offset_version, position: 1)
      store.start_consumer_group(group_id)

      expect(store.claim_next(group_id, selector, worker_id: 'w-2').messages.map(&:position)).to eq([1])
    end

    it "makes a reaped claim's late ack and release no-ops once the partition is claimed again" do
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
      stale = store.claim_next(group_id, selector, worker_id: 'w-1')
      store.release(group_id, offset_id: stale.offset_id, version: stale.offset_version) # as the reaper would
      current = store.claim_next(group_id, selector, worker_id: 'w-2')

      store.release(group_id, offset_id: stale.offset_id, version: stale.offset_version)
      store.ack(group_id, offset_id: stale.offset_id, version: stale.offset_version, position: 1)

      offset = db[:sourced_offsets].where(id: current.offset_id).first
      expect(offset.values_at(:claimed, :claimed_by, :last_position)).to eq([1, 'w-2', 0])
    end

    it "replaying is false for a partition behind another partition's acks" do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'C' })
      ])

      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(r1.messages.map(&:position)).to eq([1, 3])
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: 3)

      r2 = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(r2.messages.map(&:position)).to eq([2])
      expect(r2.replaying).to be false
    end

    it 'replaying after reset is per partition' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'C' })
      ])
      # Only dev-1 is processed before the reset.
      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: 3)

      store.stop_consumer_group(group_id)
      store.reset_consumer_group(group_id)
      store.start_consumer_group(group_id)

      claims = 2.times.map do
        claim = store.claim_next(group_id, selector, worker_id: 'w-1')
        store.ack(group_id, offset_id: claim.offset_id, version: claim.offset_version, position: claim.messages.last.position)
        [claim.partition_value['device_id'], claim.replaying]
      end
      expect(claims).to contain_exactly(['dev-1', true], ['dev-2', false])
    end
  end

  describe '#claim_next (lazy discovery)' do
    let(:group_id) { 'discovery-test' }
    let(:selector) { Sourced::Selector[StoreTestMessages::DeviceRegistered, StoreTestMessages::DeviceBound].by(:device_id) }
    # Another process's store, which doesn't create the group's offsets on append
    let(:appender) { Sourced::Store.new(db) }

    before do
      store.register_consumer_group(group_id, selector)
    end

    it 'advances discovery_position after discovering partitions' do
      appender.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      store.claim_next(group_id, selector, worker_id: 'w-1')

      cg = db[:sourced_consumer_groups].where(group_id: group_id).first
      expect(cg[:discovery_position]).to be >= 1
    end

    it 'does not re-scan earlier messages on subsequent discovery calls' do
      appender.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      ])

      # First claim discovers both partitions and claims one
      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: r1.messages.last.position)

      # Second claim uses fast path (no discovery needed)
      r2 = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(r2).not_to be_nil
      expect(r2.partition_key).not_to eq(r1.partition_key)
    end

    it 'discovers new partitions added after initial discovery' do
      # First batch of messages
      appender.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: r1.messages.last.position)

      # No more work
      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result).to be_nil

      # New partition arrives
      appender.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      )

      # Should discover and claim the new partition
      r2 = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(r2).not_to be_nil
      expect(r2.partition_value).to eq({ 'device_id' => 'dev-2' })
    end

    it 'resets discovery_position when consumer group is reset' do
      appender.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: r1.messages.last.position)

      cg = db[:sourced_consumer_groups].where(group_id: group_id).first
      expect(cg[:discovery_position]).to be > 0

      store.stop_consumer_group(group_id)
      store.reset_consumer_group(group_id)
      store.start_consumer_group(group_id)

      cg = db[:sourced_consumer_groups].where(group_id: group_id).first
      expect(cg[:discovery_position]).to eq(0)
    end

    it 'a new reactor catches up on old messages without explicit bootstrap' do
      # Pre-populate with multiple partitions
      appender.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-3', name: 'C' })
      ])

      # New reactor with no prior offsets
      new_group = 'new-reactor'
      store.register_consumer_group(new_group, selector)

      # Should discover and process all partitions
      claimed_partitions = []
      3.times do
        r = store.claim_next(new_group, selector, worker_id: 'w-1')
        break unless r

        claimed_partitions << r.partition_key
        store.ack(new_group, offset_id: r.offset_id, version: r.offset_version, position: r.messages.last.position)
      end

      expect(claimed_partitions.size).to eq(3)
      expect(claimed_partitions).to contain_exactly('device_id:dev-1', 'device_id:dev-2', 'device_id:dev-3')
    end

    it 'does not short-circuit remaining partitions after acking the one at max position' do
      # Regression: highest_position short-circuit skipped unprocessed partitions
      # when one partition's last message happened to be at types_max_pos.
      appender.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-3', name: 'C' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-4', name: 'D' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-5', name: 'E' })
      ])

      new_group = 'multi-catch-up'
      store.register_consumer_group(new_group, selector)

      claimed_partitions = []
      10.times do
        r = store.claim_next(new_group, selector, worker_id: 'w-1')
        break unless r

        claimed_partitions << r.partition_key
        store.ack(new_group, offset_id: r.offset_id, version: r.offset_version, position: r.messages.last.position)
      end

      expect(claimed_partitions.size).to eq(5)
      expect(claimed_partitions).to contain_exactly(
        'device_id:dev-1', 'device_id:dev-2', 'device_id:dev-3',
        'device_id:dev-4', 'device_id:dev-5'
      )
    end

    it "only discovers partitions of the selector's types" do
      appender.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'a-1', label: 'Truck' })
      ])

      # Only handles device events, not asset events
      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result).not_to be_nil
      expect(result.partition_value).to eq({ 'device_id' => 'dev-1' })

      # No more work for device_id partitions
      store.ack(group_id, offset_id: result.offset_id, version: result.offset_version, position: result.messages.last.position)
      result2 = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result2).to be_nil
    end

    def registered(device_id)
      StoreTestMessages::DeviceRegistered.new(payload: { device_id:, name: device_id })
    end

    def claim_all
      claim_and_ack_all(store, group_id, selector).map { |claim| claim.partition_value['device_id'] }
    end

    it 'discovers partitions left out of a full batch whose messages precede its last position' do
      batch = Sourced::Store::DISCOVERY_BATCH_SIZE
      # dev-0's second message is the newest, so the batch's highest position
      # is past the first messages of the partitions that didn't fit in it.
      appender.append(registered('dev-0'))
      appender.append((1..batch + 1).map { |i| registered("dev-#{i}") })
      appender.append(registered('dev-0'))

      expect(claim_all).to match_array((0..batch + 1).map { |i| "dev-#{i}" })
    end

    it 'discovers a message appended while discovery runs' do
      appender.append(registered('dev-1'))
      # A concurrent append lands just before discovery reads the latest position.
      appended = false
      allow(store).to receive(:latest_position).and_wrap_original do |original|
        appender.append(registered('dev-2')) unless appended
        appended = true
        original.call
      end

      expect(claim_all).to match_array(%w[dev-1 dev-2])
    end
  end

  describe '#claim_next (composite partition — conditional AND fetch)' do
    let(:group_id) { 'composite-test' }
    let(:selector) do
      Sourced::Selector[
        StoreTestMessages::CourseCreated,
        StoreTestMessages::UserRegistered,
        StoreTestMessages::UserJoinedCourse,
        StoreTestMessages::CourseClosed
      ].by(:course_name, :user_id)
    end

    before do
      store.register_consumer_group(group_id, selector)
    end

    it 'bootstraps composite partitions (only messages with ALL attributes create partitions)' do
      # CourseCreated only has course_name — not enough for a (course_name, user_id) partition
      store.append(
        StoreTestMessages::CourseCreated.new(payload: { course_name: 'Algebra' })
      )

      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result).to be_nil

      # UserJoinedCourse has both — NOW a partition is created
      store.append(
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'joe' })
      )

      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result).not_to be_nil
      expect(result.partition_value).to eq({ 'course_name' => 'Algebra', 'user_id' => 'joe' })
    end

    it 'fetches messages with single partition attribute matching' do
      store.append([
        StoreTestMessages::CourseCreated.new(payload: { course_name: 'Algebra' }),
        StoreTestMessages::UserRegistered.new(payload: { user_id: 'joe', name: 'Joe' }),
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'joe' })
      ])

      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      types = result.messages.map(&:type)
      expect(types).to contain_exactly(
        'store_test.course.created',
        'store_test.user.registered',
        'store_test.user.joined_course'
      )
    end

    it 'different composite partitions can be claimed in parallel' do
      store.append([
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'joe' }),
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Physics', user_id: 'jake' })
      ])

      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      r2 = store.claim_next(group_id, selector, worker_id: 'w-2')

      expect(r1).not_to be_nil
      expect(r2).not_to be_nil
      expect(r1.partition_key).not_to eq(r2.partition_key)
    end

    it 'excludes messages with ALL partition attributes that do not match ALL values' do
      store.append([
        StoreTestMessages::CourseCreated.new(payload: { course_name: 'Algebra' }),
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'joe' }),
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'jake' })
      ])

      result = store.claim_next(group_id, selector, worker_id: 'w-1')

      # The first partition claimed should be one of the two — let's check its messages
      if result.partition_value['user_id'] == 'joe'
        # Should include CourseCreated (1 attr, matches) and joe's join (2 attrs, both match)
        # Should NOT include jake's join (2 attrs, user_id doesn't match)
        user_ids = result.messages
          .select { |m| m.type == 'store_test.user.joined_course' }
          .map { |m| m.payload.user_id }
        expect(user_ids).to eq(['joe'])
      else
        user_ids = result.messages
          .select { |m| m.type == 'store_test.user.joined_course' }
          .map { |m| m.payload.user_id }
        expect(user_ids).to eq(['jake'])
      end
    end

    it 'messages with ALL partition attributes matching are not duplicated' do
      store.append([
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'joe' })
      ])

      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      # The join message matches both key_pairs but should appear only once
      expect(result.messages.size).to eq(1)
    end

    it 'excludes messages with partial attributes matching wrong value' do
      store.append([
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'joe' }),
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'History', user_id: 'joe' })
      ])

      result = store.claim_next(group_id, selector, worker_id: 'w-1')

      # Whichever partition we get, the other course's join should be excluded
      courses = result.messages.map { |m| m.payload.course_name }
      expect(courses.uniq.size).to eq(1)
    end

    it 'returns a partition guard over the compound partition' do
      store.append([
        StoreTestMessages::CourseCreated.new(payload: { course_name: 'Algebra' }),
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'joe' })
      ])

      result = store.claim_next(group_id, selector, worker_id: 'w-1')

      expect(result.guard).to eq(Sourced::ConsistencyGuard.new(
        selector: selector.bind(course_name: 'Algebra', user_id: 'joe'),
        last_position: result.messages.last.position
      ))
    end

    it 'guard detects concurrent writes in composite partition' do
      store.append([
        StoreTestMessages::CourseCreated.new(payload: { course_name: 'Algebra' }),
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'joe' })
      ])

      result = store.claim_next(group_id, selector, worker_id: 'w-1')

      # Concurrent write: course closed while decider was processing
      store.append(
        StoreTestMessages::CourseClosed.new(payload: { course_name: 'Algebra' })
      )

      new_event = StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'joe' })
      expect {
        store.append(new_event, guard: result.guard)
      }.to raise_error(Sourced::ConcurrentAppendError)
    end
  end

  describe '#claim_next (messages carrying some of the partition keys)' do
    let(:group_id) { 'partial-keys-test' }
    let(:selector) do
      Sourced::Selector[StoreTestMessages::UserJoinedCourse, StoreTestMessages::CourseClosed].by(:course_name, :user_id)
    end

    before do
      store.register_consumer_group(group_id, selector)
      %w[joe jake].each do |user_id|
        store.append(StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: }))
      end
      claim_and_ack_all(store, group_id, selector)
    end

    def drain = claim_and_ack_all(store, group_id, selector)

    it 'claims every partition the message is in, on its own' do
      store.append(StoreTestMessages::CourseClosed.new(payload: { course_name: 'Algebra' }))

      claims = drain
      expect(claims.map { |c| c.partition_value['user_id'] }).to contain_exactly('joe', 'jake')
      expect(claims.map { |c| c.messages.map(&:type) }).to all(eq([StoreTestMessages::CourseClosed.type]))
    end

    it 'claims no partition when the key it carries has another value' do
      store.append(StoreTestMessages::CourseClosed.new(payload: { course_name: 'Physics' }))

      expect(drain).to be_empty
    end
  end

  describe '#claim_next (composite partition — cross-partition false positives)' do
    let(:group_id) { 'cross-partition-test' }
    let(:selector) { Sourced::Selector[StoreTestMessages::UserJoinedCourse].by(:course_name, :user_id) }

    before do
      store.register_consumer_group(group_id, selector)
    end

    it 'acked partition with shared key_pair does not block other partitions with pending work' do
      # Partition by (course_name, user_id).
      # Two partitions share course_name='Algebra' but differ on user_id.
      #
      # After both are processed, a new message arrives for jake.
      # joe's acked partition still has a lower last_position, and the OR
      # join in find_and_claim_partition matches jake's new message via the
      # shared course_name key_pair. joe gets claimed first (lower OR-based
      # next_position), fetch_partition_messages (AND semantics) finds nothing,
      # and claim_next returns nil — never reaching jake's partition.

      # Step 1: append and process both partitions
      store.append(
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'joe' })
      )
      r1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: r1.messages.last.position)

      store.append(
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'jake' })
      )
      r2 = store.claim_next(group_id, selector, worker_id: 'w-1')
      store.ack(group_id, offset_id: r2.offset_id, version: r2.offset_version, position: r2.messages.last.position)

      # joe: last_position=1, jake: last_position=2. Both fully caught up.

      # Step 2: new message for jake only
      store.append(
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'jake' })
      )

      # Step 3: claim_next should find jake (the partition with real work),
      # not return nil because joe's OR-match on course_name got in the way.
      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result).not_to be_nil
      expect(result.partition_value).to eq({ 'course_name' => 'Algebra', 'user_id' => 'jake' })
      expect(result.messages.size).to eq(1)
      expect(result.messages.first.payload.user_id).to eq('jake')
    end

    it 'processes all partitions when many share a key_pair and new messages arrive' do
      # Simulates the seat selection scenario: many (showing_id, seat_id)
      # partitions share the same showing_id. After processing all initial
      # messages, new messages for specific partitions should be claimable
      # even though other acked partitions share the showing_id key_pair.
      seats = %w[A1 A2 A3 A4 A5]

      # Append and process one message per seat
      seats.each do |seat|
        store.append(
          StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: seat })
        )
      end
      seats.size.times do
        result = store.claim_next(group_id, selector, worker_id: 'w-1')
        expect(result).not_to be_nil
        store.ack(group_id, offset_id: result.offset_id, version: result.offset_version, position: result.messages.last.position)
      end

      # All caught up. Now append new messages for A3 and A5 only.
      store.append(
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'A3' })
      )
      store.append(
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'A5' })
      )

      # Should claim A3 and A5, not be blocked by A1/A2/A4's stale OR matches
      claimed_users = []
      2.times do |i|
        result = store.claim_next(group_id, selector, worker_id: 'w-1')
        expect(result).not_to be_nil, "Expected partition #{i + 1} of 2 to be claimable but got nil (claimed so far: #{claimed_users})"
        claimed_users << result.partition_value['user_id']
        store.ack(group_id, offset_id: result.offset_id, version: result.offset_version, position: result.messages.last.position)
      end

      expect(claimed_users).to contain_exactly('A3', 'A5')

      # No more work
      result = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(result).to be_nil
    end
  end

  describe '#ack' do
    let(:group_id) { 'ack-test' }

    before do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))
    end

    it 'advances offset and releases claim' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      result = store.claim_next(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-1')

      store.ack(group_id, offset_id: result.offset_id, version: result.offset_version, position: result.messages.last.position)

      offset = db[:sourced_offsets].where(id: result.offset_id).first
      expect(offset[:last_position]).to eq(result.messages.last.position)
      expect(offset[:claimed]).to eq(0)
      expect(offset[:claimed_at]).to be_nil
      expect(offset[:claimed_by]).to be_nil
    end

    it 'after ack, subsequent claim skips processed messages' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' })
      ])

      r1 = store.claim_next(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-1')
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: r1.messages.last.position)

      # No new messages — should return nil
      r2 = store.claim_next(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-1')
      expect(r2).to be_nil
    end
  end

  describe '#ack_and_delete' do
    let(:group_id) { 'queue-test' }
    let(:selector) { Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id) }

    before do
      store.register_consumer_group(group_id, selector, exclusive: true)
    end

    def claim
      store.claim_next(group_id, selector, worker_id: 'w-1')
    end

    it "is a no-op, deleting nothing, once the offset has been claimed again" do
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
      stale = claim
      store.release(group_id, offset_id: stale.offset_id, version: stale.offset_version)
      claim

      store.ack_and_delete(group_id, offset_id: stale.offset_id, version: stale.offset_version, positions: [1])

      expect(db[:sourced_messages].count).to eq(1)
      expect(db[:sourced_offsets].get(:last_position)).to eq(0)
    end

    it 'deletes the processed messages and their key-pair links' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' })
      ])

      result = claim
      positions = result.messages.map(&:position)
      store.ack_and_delete(group_id, offset_id: result.offset_id, version: result.offset_version, positions: positions)

      expect(db[:sourced_messages].where(position: positions).count).to eq(0)
      expect(db[:sourced_message_key_pairs].where(message_position: positions).count).to eq(0)
    end

    it 'keeps shared key_pairs rows' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      result = claim
      store.ack_and_delete(group_id, offset_id: result.offset_id, version: result.offset_version, positions: result.messages.map(&:position))

      expect(db[:sourced_key_pairs].where(name: 'device_id', value: 'dev-1').count).to eq(1)
    end

    it 'keeps the offset row, releases the claim, and advances last_position' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      result = claim
      last = result.messages.last.position
      store.ack_and_delete(group_id, offset_id: result.offset_id, version: result.offset_version, positions: [last])

      offset = db[:sourced_offsets].where(id: result.offset_id).first
      expect(offset).not_to be_nil
      expect(offset[:last_position]).to eq(last)
      expect(offset[:claimed]).to eq(0)
      expect(offset[:claimed_at]).to be_nil
      expect(offset[:claimed_by]).to be_nil
    end

    it 'a subsequent claim returns only undeleted messages, in order' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      r1 = claim
      store.ack_and_delete(group_id, offset_id: r1.offset_id, version: r1.offset_version, positions: r1.messages.map(&:position))

      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'C' })
      ])
      r2 = claim
      expect(r2.messages.map { |m| m.payload.name }).to eq(%w[B C])
    end

    it 'preserves per-partition ordering across partitions' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A1' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B1' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A2' })
      ])

      # Claim and delete dev-1's batch
      dev1 = store.claim_next(group_id, selector, worker_id: 'w-1')
      expect(dev1.partition_value).to eq({ 'device_id' => 'dev-1' })
      expect(dev1.messages.map { |m| m.payload.name }).to eq(%w[A1 A2])
      store.ack_and_delete(group_id, offset_id: dev1.offset_id, version: dev1.offset_version, positions: dev1.messages.map(&:position))

      # dev-2 still claimable and intact
      dev2 = store.claim_next(group_id, selector, worker_id: 'w-2')
      expect(dev2.partition_value).to eq({ 'device_id' => 'dev-2' })
      expect(dev2.messages.map { |m| m.payload.name }).to eq(%w[B1])
    end

    it 'never reuses positions after deleting the highest (AUTOINCREMENT)' do
      first = store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      result = claim
      store.ack_and_delete(group_id, offset_id: result.offset_id, version: result.offset_version, positions: [first])

      second = store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' })
      )
      expect(second).to be > first
    end
  end

  describe '#release_drained_offsets' do
    let(:selector) { Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id) }

    it 'deletes drained queue offsets (unclaimed, no remaining messages)' do
      store.register_consumer_group('queue_group', selector, exclusive: true)
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      result = store.claim_next('queue_group', selector, worker_id: 'w-1')
      store.ack_and_delete('queue_group', offset_id: result.offset_id, version: result.offset_version, positions: result.messages.map(&:position))

      expect(db[:sourced_offsets].count).to eq(1)
      reaped = store.release_drained_offsets
      expect(reaped).to eq(1)
      expect(db[:sourced_offsets].count).to eq(0)
      expect(db[:sourced_offset_key_pairs].count).to eq(0)
    end

    it 'keeps queue offsets that still have pending messages' do
      store.register_consumer_group('queue_group', selector, exclusive: true)
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      claim = store.claim_next('queue_group', selector, worker_id: 'w-1')
      store.release('queue_group', offset_id: claim.offset_id, version: claim.offset_version)

      expect(store.release_drained_offsets).to eq(0)
      expect(db[:sourced_offsets].count).to eq(1)
    end

    it 'keeps a retain (non-deleting) offset whose partition still has messages' do
      store.register_consumer_group('log_group', selector)
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      result = store.claim_next('log_group', selector, worker_id: 'w-1')
      # ack retains the message (event-log semantics) -> partition not drained
      store.ack('log_group', offset_id: result.offset_id, version: result.offset_version, position: result.messages.last.position)

      expect(store.release_drained_offsets).to eq(0)
      expect(db[:sourced_offsets].count).to eq(1)
    end

    it 'reaps a drained offset for a non-exclusive (log) group that deleted its messages' do
      # Deletion is decoupled from exclusivity: a log-mode reactor may delete via
      # a :delete action. Its drained offset must still be reaped (no leak).
      store.register_consumer_group('log_group', selector)
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      result = store.claim_next('log_group', selector, worker_id: 'w-1')
      store.delete_messages(result.messages.map(&:position))
      store.ack('log_group', offset_id: result.offset_id, version: result.offset_version, position: result.messages.last.position)

      expect(store.release_drained_offsets).to eq(1)
      expect(db[:sourced_offsets].count).to eq(0)
    end

    it 'leaves claimed queue offsets alone' do
      store.register_consumer_group('queue_group', selector, exclusive: true)
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      result = store.claim_next('queue_group', selector, worker_id: 'w-1')
      # Delete the message but leave the claim held (simulating an in-flight worker)
      db[:sourced_messages].where(position: result.messages.map(&:position)).delete

      expect(store.release_drained_offsets).to eq(0)
      expect(db[:sourced_offsets].count).to eq(1)
    end

    context 'with several partition keys' do
      let(:selector) do
        Sourced::Selector[StoreTestMessages::DeviceRegistered, StoreTestMessages::DeviceBound].by(:device_id, :asset_id)
      end

      before { store.register_consumer_group('binding_group', selector) }

      def delete_bindings
        store.delete_messages(db[:sourced_messages].where(message_type: StoreTestMessages::DeviceBound.type).select_map(:position))
      end

      it 'keeps an offset whose partition still has a message carrying some of its keys' do
        store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
        store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }))
        delete_bindings

        expect(store.release_drained_offsets).to eq(0)
        expect(db[:sourced_offsets].count).to eq(1)
      end

      it 'keeps an offset while messages of other partitions share one of its values' do
        store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }))
        store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-2' }))
        store.delete_messages(db[:sourced_messages].where(message_type: StoreTestMessages::DeviceBound.type).select_map(:position).take(1))

        expect(store.release_drained_offsets).to eq(0)
        expect(db[:sourced_offsets].count).to eq(2)

        delete_bindings
        expect(store.release_drained_offsets).to eq(2)
      end
    end
  end

  describe 'append(index_by: :id) and id-partitioning' do
    let(:selector) { Sourced::Selector[StoreTestMessages::DeviceRegistered].by_message_id }

    it 'indexes only the message id, not payload attributes' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        index_by: :id
      )
      names = db[:sourced_key_pairs].select_map(:name).uniq
      expect(names).to eq(['__id'])
    end

    it 'resolves index basis from the registered group (no explicit index_by needed)' do
      store.register_consumer_group('q', selector, exclusive: true)
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )
      expect(db[:sourced_key_pairs].select_map(:name).uniq).to eq(['__id'])
    end

    it 'claims a message appended by another process that never registered the id-partitioned group' do
      # A CLI/console dispatching into a running app is a *separate process*, so
      # it has its own Store with an empty @type_index_basis and appends via the
      # default (payload) basis. The reserved __id key must still be indexed, or
      # the id-partitioned reactor could never discover/claim the message.
      store.register_consumer_group('q', selector, exclusive: true)

      other_process = Sourced::Store.new(db) # never registered the group
      msg = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      other_process.append(msg)

      claim = store.claim_next('q', selector, worker_id: 'w1')
      expect(claim).not_to be_nil
      expect(claim.messages.map(&:id)).to eq([msg.id])
    end

    it 'indexes promoted scheduled messages by id for an id-partitioned type' do
      now = Time.now
      store.register_consumer_group('q', selector, exclusive: true)
      msg = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }).at(now + 60)
      store.append(msg) # deferred to scheduled_messages (future-dated)
      Timecop.freeze(now + 61) { store.update_schedule! } # promotes via append — must still index by id

      expect(db[:sourced_key_pairs].select_map(:name).uniq).to eq(['__id'])
    end

    it 'returns a guard over Selector::NONE, which runs no conflict query' do
      store.register_consumer_group('q', selector, exclusive: true)
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

      claim = store.claim_next('q', selector, worker_id: 'w1')
      expect(claim.guard).to eq(Sourced::ConsistencyGuard.new(selector: Sourced::Selector::NONE, last_position: claim.messages.last.position))

      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' }))
      expect(store.db).not_to receive(:fetch)
      expect {
        store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'C' }), guard: claim.guard)
      }.not_to raise_error
    end

    it 'gives each message its own partition (one offset per message), claimed by disjoint workers' do
      store.register_consumer_group('q', selector, exclusive: true)
      m1 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      m2 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      store.append(m1, index_by: :id)
      store.append(m2, index_by: :id)

      c1 = store.claim_next('q', selector, worker_id: 'w1')
      c2 = store.claim_next('q', selector, worker_id: 'w2')
      c3 = store.claim_next('q', selector, worker_id: 'w3')

      expect(c1.messages.size).to eq(1)
      expect(c2.messages.size).to eq(1)
      expect(c3).to be_nil
      expect([c1, c2].flat_map { |c| c.messages.map(&:id) }.sort).to eq([m1.id, m2.id].sort)
      expect(db[:sourced_offsets].count).to eq(2)
    end

    it 'delete + reap prunes the drained offset and the orphaned id key_pair' do
      store.register_consumer_group('q', selector, exclusive: true)
      m1 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      m2 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      store.append(m1, index_by: :id)
      store.append(m2, index_by: :id)

      c1 = store.claim_next('q', selector, worker_id: 'w1')
      store.ack_and_delete('q', offset_id: c1.offset_id, version: c1.offset_version, positions: c1.messages.map(&:position))

      expect(db[:sourced_messages].count).to eq(1) # m2 remains

      expect(store.release_drained_offsets).to eq(1) # c1's drained offset
      expect(store.prune_orphan_key_pairs).to eq(1)      # c1's orphaned id key_pair
      expect(db[:sourced_key_pairs].where(name: '__id').count).to eq(1) # m2's id remains
    end
  end

  describe '#advance_offset' do
    let(:group_id) { 'advance-test' }
    let(:selector) { Sourced::Selector[StoreTestMessages::DeviceRegistered, StoreTestMessages::DeviceBound].by(:device_id) }

    before do
      store.register_consumer_group(group_id, selector)
    end

    it 'creates and advances offset for a new partition' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      store.advance_offset(group_id,
        partition: { 'device_id' => 'dev-1' },
        position: 1
      )

      offset = db[:sourced_offsets].join(:sourced_consumer_groups, id: :consumer_group_id)
        .where(Sequel[:sourced_consumer_groups][:group_id] => group_id)
        .first
      expect(offset[:last_position]).to eq(1)
    end

    def offset_position(device_id)
      db[:sourced_offsets].where(partition_key: "device_id:#{device_id}").get(:last_position)
    end

    it 'with pending:, advances a caught-up offset' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'C' })
      ])
      store.advance_offset(group_id, partition: { 'device_id' => 'dev-1' }, position: 1)

      # dev-2's message is in another partition: nothing of dev-1's is pending before 3.
      expect(store.advance_offset(group_id, partition: { 'device_id' => 'dev-1' }, position: 3, pending: selector)).to be(true)
      expect(offset_position('dev-1')).to eq(3)
    end

    it "with pending:, doesn't advance past the partition's unprocessed messages" do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' })
      ])

      expect(store.advance_offset(group_id, partition: { 'device_id' => 'dev-1' }, position: 2, pending: selector)).to be(true)
      expect(offset_position('dev-1')).to eq(0)
    end

    it "with pending:, doesn't advance a claimed offset" do
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
      store.claim_next(group_id, selector, worker_id: 'w-1')
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' }))
      db[:sourced_offsets].update(last_position: 1) # caught up, but still claimed

      store.advance_offset(group_id, partition: { 'device_id' => 'dev-1' }, position: 2, pending: selector)
      expect(offset_position('dev-1')).to eq(1)
    end

    it 'never decreases the offset' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' })
      ])

      store.advance_offset(group_id,
        partition: { 'device_id' => 'dev-1' },
        position: 2
      )

      # Try to go backwards
      store.advance_offset(group_id,
        partition: { 'device_id' => 'dev-1' },
        position: 1
      )

      offset = db[:sourced_offsets].join(:sourced_consumer_groups, id: :consumer_group_id)
        .where(Sequel[:sourced_consumer_groups][:group_id] => group_id)
        .first
      expect(offset[:last_position]).to eq(2)
    end

    it 'causes claim_next to skip the advanced partition' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      store.advance_offset(group_id,
        partition: { 'device_id' => 'dev-1' },
        position: 1
      )

      result = store.claim_next(group_id,
        selector,
        worker_id: 'w-1'
      )
      expect(result).to be_nil
    end

    it 'only skips messages up to the advanced position' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'a1' })
      ])

      # Advance past only the first message
      store.advance_offset(group_id,
        partition: { 'device_id' => 'dev-1' },
        position: 1
      )

      result = store.claim_next(group_id,
        selector,
        worker_id: 'w-1'
      )
      expect(result).not_to be_nil
      expect(result.messages.size).to eq(1)
      expect(result.messages.first.type).to eq('store_test.device.bound')
    end

    it 'is a no-op for nonexistent consumer group' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      advanced = nil
      expect {
        advanced = store.advance_offset('nonexistent',
          partition: { 'device_id' => 'dev-1' },
          position: 1
        )
      }.not_to change { db[:sourced_offsets].count }

      expect(advanced).to be(false)
    end

    it 'is a no-op when partition has no messages in the store' do
      advanced = store.advance_offset(group_id,
        partition: { 'device_id' => 'dev-1' },
        position: 1
      )

      expect(advanced).to be(true)
      expect(db[:sourced_offsets].count).to eq(0)
    end

    it 'works with composite partitions' do
      store.append(
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'joe' })
      )

      store.advance_offset(group_id,
        partition: { 'course_name' => 'Algebra', 'user_id' => 'joe' },
        position: 1
      )

      offset = db[:sourced_offsets].join(:sourced_consumer_groups, id: :consumer_group_id)
        .where(Sequel[:sourced_consumer_groups][:group_id] => group_id)
        .first
      expect(offset[:last_position]).to eq(1)
      expect(offset[:partition_key]).to eq('course_name:Algebra|user_id:joe')
    end
  end

  describe '#stats' do
    it 'returns zeroes for an empty store' do
      result = store.stats
      expect(result).to be_a(Sourced::Stats)
      expect(result.max_position).to eq(0)
      expect(result.groups).to eq([])
    end

    it 'returns groups with zeroed stats when no messages processed' do
      store.register_consumer_group('group_a')
      store.register_consumer_group('group_b')

      result = store.stats
      expect(result.max_position).to eq(0)
      expect(result.groups.size).to eq(2)

      group_a = result.groups.find { |g| g[:group_id] == 'group_a' }
      expect(group_a[:status]).to eq('active')
      expect(group_a[:retry_at]).to be_nil
      expect(group_a[:oldest_processed]).to eq(0)
      expect(group_a[:newest_processed]).to eq(0)
      expect(group_a[:partition_count]).to eq(0)
    end

    it "returns each group's label, updated on every registration" do
      store.register_consumer_group('shop.orders', label: 'Shop::Orders')
      store.register_consumer_group('shop.carts')
      expect(store.stats.groups.to_h { [_1[:group_id], _1[:label]] })
        .to eq('shop.orders' => 'Shop::Orders', 'shop.carts' => nil)
    
      store.register_consumer_group('shop.orders', label: 'Shop::OrderList')
      expect(store.stats.groups.find { _1[:group_id] == 'shop.orders' }[:label]).to eq('Shop::OrderList')
    end

    it 'reflects processing state after claim and ack' do
      group_id = 'stats_test'
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      ])

      # Claim and ack first partition
      r1 = store.claim_next(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-1')
      store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: r1.messages.last.position)

      result = store.stats
      expect(result.max_position).to eq(2)

      group = result.groups.first
      expect(group[:group_id]).to eq(group_id)
      expect(group[:partition_count]).to eq(2) # both partitions bootstrapped
      expect(group[:oldest_processed]).to be > 0
      expect(group[:newest_processed]).to be > 0
    end

    it 'reports stopped and failed group statuses with error context' do
      store.register_consumer_group('active_group')
      store.register_consumer_group('stopped_group')
      store.register_consumer_group('failed_group')

      store.stop_consumer_group('stopped_group', 'maintenance')
      store.updating_consumer_group('failed_group') { |g| g.fail(exception: RuntimeError.new('boom')) }

      result = store.stats
      by_id = result.groups.map { |g| [g[:group_id], g] }.to_h

      expect(by_id['active_group'][:status]).to eq('active')
      expect(by_id['active_group'][:error_context]).to eq(retry_count: 0)

      expect(by_id['stopped_group'][:status]).to eq('stopped')
      expect(by_id['stopped_group'][:error_context][:message]).to eq('maintenance')

      expect(by_id['failed_group'][:status]).to eq('failed')
      expect(by_id['failed_group'][:error_context][:exception_class]).to eq('RuntimeError')
      expect(by_id['failed_group'][:error_context][:exception_message]).to eq('boom')
    end

    it 'reports retrying groups, with their retry time' do
      retry_at = Time.now + 60
      store.register_consumer_group('retrying_group')
      store.updating_consumer_group('retrying_group') { |g| g.retry(retry_at, exception: RuntimeError.new('boom')) }

      group = store.stats.groups.find { |g| g[:group_id] == 'retrying_group' }
      expect(group[:status]).to eq('retrying')
      expect(group[:retry_at].to_i).to eq(retry_at.to_i)
      expect(group[:error_context]).to include(retry_count: 1, exception_class: 'RuntimeError')
    end

    it 'groups are ordered by group_id' do
      store.register_consumer_group('zebra')
      store.register_consumer_group('alpha')
      store.register_consumer_group('middle')

      result = store.stats
      expect(result.groups.map { |g| g[:group_id] }).to eq(%w[alpha middle zebra])
    end
  end

  describe '#read_offsets' do
    it 'returns empty result when no offsets exist' do
      result = store.read_offsets
      expect(result).to be_a(Sourced::OffsetsResult)
      expect(result.offsets).to eq([])
      expect(result.total_count).to eq(0)
    end

    it 'returns all offsets across groups with group_name and group_status' do
      store.register_consumer_group('group_a', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))
      store.register_consumer_group('group_b', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      ])

      # Claim to bootstrap offsets in both groups
      store.claim_next('group_a', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-1')
      store.claim_next('group_b', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-2')

      result = store.read_offsets
      expect(result.total_count).to be >= 2

      group_names = result.offsets.map { |o| o[:group_name] }.uniq.sort
      expect(group_names).to include('group_a', 'group_b')

      result.offsets.each do |o|
        expect(o).to have_key(:id)
        expect(o).to have_key(:group_name)
        expect(o).to have_key(:group_status)
        expect(o).to have_key(:partition_key)
        expect(o).to have_key(:last_position)
        expect(o).to have_key(:claimed)
        expect(o).to have_key(:claimed_at)
        expect(o).to have_key(:claimed_by)
        expect(o[:group_status]).to eq('active')
      end
    end

    it 'filters by group_id when provided' do
      store.register_consumer_group('group_a', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))
      store.register_consumer_group('group_b', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      ])

      store.claim_next('group_a', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-1')
      store.claim_next('group_b', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-2')

      result = store.read_offsets(group_id: 'group_a')
      expect(result.offsets).to all(satisfy { |o| o[:group_name] == 'group_a' })
      expect(result.total_count).to eq(result.offsets.size)
    end

    it 'paginates with from_id and limit (inclusive)' do
      store.register_consumer_group('group_a', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-3', name: 'C' })
      ])

      # Claim each to bootstrap offsets
      3.times do
        store.claim_next('group_a', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-1')
      end

      # Get first page of 2
      page1 = store.read_offsets(group_id: 'group_a', limit: 2)
      expect(page1.offsets.size).to eq(2)
      expect(page1.total_count).to eq(3)

      # Get second page starting from next id (inclusive)
      page2 = store.read_offsets(group_id: 'group_a', limit: 2, from_id: page1.offsets.last[:id] + 1)
      expect(page2.offsets.size).to eq(1)

      # No overlap between pages
      page1_ids = page1.offsets.map { |o| o[:id] }
      page2_ids = page2.offsets.map { |o| o[:id] }
      expect(page1_ids & page2_ids).to be_empty
    end

    it 'to_enum iterates across pages' do
      store.register_consumer_group('group_a', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-3', name: 'C' })
      ])

      3.times do
        store.claim_next('group_a', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-1')
      end

      # Paginate with limit: 1 to force multiple fetches
      result = store.read_offsets(group_id: 'group_a', limit: 1)
      all_offsets = result.to_enum.to_a
      expect(all_offsets.size).to eq(3)
      expect(all_offsets.map { |o| o[:id] }).to eq(all_offsets.map { |o| o[:id] }.sort)
    end

    it 'includes claim status fields' do
      store.register_consumer_group('group_a', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      ])

      # Claim creates an offset that is claimed
      claim = store.claim_next('group_a', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-1')

      result = store.read_offsets(group_id: 'group_a')
      offset = result.offsets.first

      expect(offset[:claimed]).to be true
      expect(offset[:claimed_by]).to eq('w-1')

      # Ack releases the claim
      store.ack('group_a', offset_id: claim.offset_id, version: claim.offset_version, position: claim.messages.last.position)

      result = store.read_offsets(group_id: 'group_a')
      offset = result.offsets.first

      expect(offset[:claimed]).to be false
    end

    it 'supports array destructuring' do
      offsets, total = store.read_offsets
      expect(offsets).to eq([])
      expect(total).to eq(0)
    end
  end

  describe '#read_correlation_batch' do
    it 'returns all messages sharing the same correlation_id, ordered by position' do
      # Create a command (source of the correlation chain)
      cmd = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor' })

      # Create correlated events
      evt1 = cmd.correlate(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'a-1' }))
      evt2 = cmd.correlate(StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'a-1', label: 'Asset A' }))

      store.append([cmd, evt1, evt2])

      results = store.read_correlation_batch(cmd.id)
      expect(results.size).to eq(3)
      expect(results.map(&:id)).to eq([cmd.id, evt1.id, evt2.id])
      expect(results.map(&:position)).to eq(results.map(&:position).sort)
    end

    it 'returns [] for an unknown message_id' do
      expect(store.read_correlation_batch(SecureRandom.uuid)).to eq([])
    end

    it 'excludes messages with a different correlation_id' do
      cmd1 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      evt1 = cmd1.correlate(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'a-1' }))

      # Unrelated chain
      cmd2 = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      evt2 = cmd2.correlate(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-2', asset_id: 'a-2' }))

      store.append([cmd1, evt1, cmd2, evt2])

      results = store.read_correlation_batch(cmd1.id)
      expect(results.size).to eq(2)
      expect(results.map(&:id)).to eq([cmd1.id, evt1.id])
    end

    it 'can be queried from any message in the chain' do
      cmd = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      evt = cmd.correlate(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'a-1' }))

      store.append([cmd, evt])

      # Query from the event, not the command
      results = store.read_correlation_batch(evt.id)
      expect(results.size).to eq(2)
      expect(results.map(&:id)).to eq([cmd.id, evt.id])
    end
  end

  describe '#release' do
    let(:group_id) { 'release-test' }

    before do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))
    end

    it 'releases claim without advancing' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      result = store.claim_next(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-1')

      store.release(group_id, offset_id: result.offset_id, version: result.offset_version)

      offset = db[:sourced_offsets].where(id: result.offset_id).first
      expect(offset[:last_position]).to eq(0) # not advanced
      expect(offset[:claimed]).to eq(0)
    end

    it 'after release, same partition re-claimed with same messages' do
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      r1 = store.claim_next(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-1')
      store.release(group_id, offset_id: r1.offset_id, version: r1.offset_version)

      r2 = store.claim_next(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id), worker_id: 'w-2')

      expect(r2.offset_id).to eq(r1.offset_id)
      expect(r2.messages.map(&:position)).to eq(r1.messages.map(&:position))
    end
  end

  describe '#release_worker_claims' do
    let(:selector) { Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id) }

    it "releases every claim the worker holds, and no other worker's" do
      store.register_consumer_group('g', selector)
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-3', name: 'C' })
      ])
      2.times { store.claim_next('g', selector, worker_id: 'w-1') }
      other = store.claim_next('g', selector, worker_id: 'w-2')

      expect(store.release_worker_claims('w-1')).to eq(2)

      claimed = db[:sourced_offsets].where(claimed: 1).select_map(%i[id claimed_by])
      expect(claimed).to eq([[other.offset_id, 'w-2']])
    end
  end

  describe 'eager offset creation' do
    let(:group_id) { 'eager-test-group' }

    it 'creates offsets during append when partition_by is registered' do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      offsets = db[:sourced_offsets].all
      expect(offsets.size).to eq(1)
      expect(offsets.first[:partition_key]).to eq('device_id:dev-1')
    end

    it 'creates offsets for multiple partitions in a single append' do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'B' })
      ])

      offsets = db[:sourced_offsets].order(:partition_key).all
      expect(offsets.size).to eq(2)
      expect(offsets.map { |o| o[:partition_key] }).to eq(['device_id:dev-1', 'device_id:dev-2'])
    end

    it 'deduplicates offsets within the same append batch' do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' })
      ])

      offsets = db[:sourced_offsets].all
      expect(offsets.size).to eq(1)
    end

    it 'is idempotent across multiple appends' do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
      store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }))

      offsets = db[:sourced_offsets].all
      expect(offsets.size).to eq(1)
    end

    it 'skips messages missing partition attributes' do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      # AssetRegistered has no device_id
      store.append(StoreTestMessages::AssetRegistered.new(payload: { asset_id: 'a-1', label: 'X' }))

      offsets = db[:sourced_offsets].all
      expect(offsets).to be_empty
    end

    it 'skips messages of types the group does not claim' do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      # DeviceBound carries device_id, but the group doesn't claim it
      store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }))
      expect(db[:sourced_offsets].all).to be_empty

      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
      expect(db[:sourced_offsets].select_map(:partition_key)).to eq(['device_id:dev-1'])
    end

    it 'claims the partitions discovery finds, whether registered before or after the messages' do
      # Claims only DeviceRegistered, which carries device_id but not asset_id.
      # The (dev-1, asset-1) partition is known only from DeviceBound, which it doesn't claim.
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id, :asset_id)
      store.register_consumer_group('before', selector)

      store.append(StoreTestMessages::DeviceBound.new(payload: { device_id: 'dev-1', asset_id: 'asset-1' }))
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
      store.register_consumer_group('after', selector)

      expect(store.claim_next('before', selector, worker_id: 'w-1')).to be_nil
      expect(store.claim_next('after', selector, worker_id: 'w-1')).to be_nil
    end

    it 'creates offsets for composite partitions' do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::UserJoinedCourse].by(:course_name, :user_id))

      store.append(
        StoreTestMessages::UserJoinedCourse.new(payload: { course_name: 'Algebra', user_id: 'joe' })
      )

      offsets = db[:sourced_offsets].all
      expect(offsets.size).to eq(1)
      expect(offsets.first[:partition_key]).to eq('course_name:Algebra|user_id:joe')
    end

    it 'skips messages with only partial composite partition attributes' do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::UserJoinedCourse].by(:course_name, :user_id))

      # CourseCreated only has course_name, not user_id
      store.append(StoreTestMessages::CourseCreated.new(payload: { course_name: 'Algebra' }))

      offsets = db[:sourced_offsets].all
      expect(offsets).to be_empty
    end

    it 'does not create offsets when no consumer groups are registered' do
      # No register_consumer_group call
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

      offsets = db[:sourced_offsets].all
      expect(offsets).to be_empty
    end

    it 'does not create offsets when partition_by is nil (legacy group)' do
      store.register_consumer_group(group_id) # no selector

      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

      offsets = db[:sourced_offsets].all
      expect(offsets).to be_empty
    end

    it 'creates offsets for multiple registered consumer groups' do
      store.register_consumer_group('group_a', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))
      store.register_consumer_group('group_b', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

      cg_a = db[:sourced_consumer_groups].where(group_id: 'group_a').first
      cg_b = db[:sourced_consumer_groups].where(group_id: 'group_b').first

      offsets_a = db[:sourced_offsets].where(consumer_group_id: cg_a[:id]).all
      offsets_b = db[:sourced_offsets].where(consumer_group_id: cg_b[:id]).all

      expect(offsets_a.size).to eq(1)
      expect(offsets_b.size).to eq(1)
    end

    it 'persists partition_by in consumer_groups table' do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id, :name))

      row = db[:sourced_consumer_groups].where(group_id: group_id).first
      expect(JSON.parse(row[:partition_by])).to eq(['device_id', 'name'])
    end

    it 'updates partition_by on re-registration' do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::AssetRegistered].by(:asset_id))

      row = db[:sourced_consumer_groups].where(group_id: group_id).first
      expect(JSON.parse(row[:partition_by])).to eq(['asset_id'])
    end

    it 'claim_next skips discovery when offsets already exist from append' do
      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      # Offsets already exist from append — claim should work without discovery
      result = store.claim_next(
        group_id,
        Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id),
        worker_id: 'w-1'
      )

      expect(result).not_to be_nil
      expect(result.messages.size).to eq(1)
      expect(result.partition_value).to eq({ 'device_id' => 'dev-1' })
    end

    describe 'idle claims' do
      let(:selector) { Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id) }

      def claim(worker: 'w-1', batch_size: nil)
        store.claim_next(group_id, selector, worker_id: worker, batch_size: batch_size)
      end

      before do
        store.register_consumer_group(group_id, selector)
      end

      it 'find a message appended after an empty claim' do
        expect(claim).to be_nil

        store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

        result = claim
        expect(result).not_to be_nil
        expect(result.partition_value).to eq({ 'device_id' => 'dev-1' })
      end

      it "find a partial ack's remainder, after a sibling's empty claim" do
        store.append([
          StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
          StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'B' })
        ])

        r1 = claim(batch_size: 1)
        expect(r1.messages.size).to eq(1)

        # Sibling polls while the partition is claimed: nothing claimable.
        expect(claim(worker: 'w-2')).to be_nil

        store.ack(group_id, offset_id: r1.offset_id, version: r1.offset_version, position: r1.messages.last.position)
        r2 = claim(worker: 'w-2')
        expect(r2).not_to be_nil
        expect(r2.messages.map { |m| m.payload.name }).to eq(['B'])
      end

      it "find a released claim's messages, after a sibling's empty claim" do
        store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))

        r1 = claim
        expect(r1).not_to be_nil

        expect(claim(worker: 'w-2')).to be_nil

        store.release(group_id, offset_id: r1.offset_id, version: r1.offset_version)
        r2 = claim(worker: 'w-2')
        expect(r2).not_to be_nil
        expect(r2.messages.size).to eq(1)
      end
    end

    it 'claim_next falls back to discovery for pre-existing messages' do
      # Append BEFORE registering — no eager offsets
      store.append(
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' })
      )

      store.register_consumer_group(group_id, Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id))

      # claim_next should still find the message via discovery fallback
      result = store.claim_next(
        group_id,
        Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id),
        worker_id: 'w-1'
      )

      expect(result).not_to be_nil
      expect(result.messages.size).to eq(1)
    end
  end

  describe 'partition tags' do
    let(:note_type) { StoreTestMessages::NoteAdded.type }
    let(:selector) { Sourced::Selector[StoreTestMessages::DeviceRegistered, StoreTestMessages::NoteAdded].by(:device_id) }
    let(:partition_selector) do
      Sourced::Selector[StoreTestMessages::DeviceRegistered, StoreTestMessages::NoteAdded].by(:device_id).bind(device_id: 'dev-1')
    end

    def note(text, **tags)
      StoreTestMessages::NoteAdded.new(payload: { text: }).with_tags(**tags)
    end

    it 'round-trips tags on read, and stores none for an untagged message' do
      tagged = note('hello', device_id: 'dev-1')
      store.append([tagged, note('plain')])

      read = store.read_all.messages
      expect(read.map(&:id)).to eq([tagged.id, read.last.id])
      expect(read.first.tags).to eq(device_id: 'dev-1')
      expect(read.first.payload).to eq(tagged.payload)
      expect(read.last.tags).to eq({})
      expect(db[:sourced_messages].order(:position).select_map(:tags)).to eq(['{"device_id":"dev-1"}', nil])
    end

    it 'raises on append, appending nothing, when a tag conflicts with a payload attribute' do
      msg = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }, tags: { device_id: 'dev-2' })

      expect { store.append([note('first'), msg]) }.to raise_error(Sourced::Message::TagConflictError, /device_id/)
      expect(store.latest_position).to eq(0)
    end

    it 'raises on append when a scheduled or id-basis message has a conflicting tag' do
      msg = StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }, tags: { device_id: 'dev-2' })

      expect { store.append(msg.at(Time.now + 60)) }.to raise_error(Sourced::Message::TagConflictError)
      expect { store.append(msg, index_by: :id) }.to raise_error(Sourced::Message::TagConflictError)
      expect(db[:sourced_scheduled_messages].count).to eq(0)
      expect(store.latest_position).to eq(0)
    end

    it 'indexes only __id for id-basis types' do
      msg = note('one', device_id: 'dev-1')
      store.append(msg, index_by: :id)

      expect(db[:sourced_key_pairs].select_map(%i[name value])).to eq([['__id', msg.id]])
    end

    it 'reads tagged messages into a partition with #read' do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }),
        note('one', device_id: 'dev-1'),
        note('other', device_id: 'dev-2'),
        note('untagged')
      ])

      result = store.read(partition_selector)
      expect(result.messages.map(&:type)).to eq([StoreTestMessages::DeviceRegistered.type, note_type])
      expect(result.messages.last.tags).to eq(device_id: 'dev-1')
    end

    it 'guards tagged messages: a conflicting tagged append raises' do
      store.append(StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'A' }))
      result = store.read(partition_selector)

      store.append(note('other partition', device_id: 'dev-2'))
      expect { store.append(note('ok'), guard: result.guard) }.not_to raise_error

      store.append(note('concurrent', device_id: 'dev-1'))
      expect {
        store.append(note('late'), guard: result.guard)
      }.to raise_error(Sourced::ConcurrentAppendError)
    end

    it 'claims tagged messages into their partition (lazy discovery)' do
      store.register_consumer_group('tags_lazy', selector)
      store.append([note('one', device_id: 'dev-1'), note('untagged')])

      claim = store.claim_next('tags_lazy', selector, worker_id: 'w-1')
      expect(claim.partition_value).to eq('device_id' => 'dev-1')
      expect(claim.messages.map { |m| m.payload.text }).to eq(['one'])
      expect(store.claim_next('tags_lazy', selector, worker_id: 'w-2')).to be_nil
    end

    it 'claims tagged messages into their partition (eager offsets), with a guard that covers them' do
      store.register_consumer_group('tags_eager', selector)
      store.append(note('one', device_id: 'dev-1'))
      expect(db[:sourced_offsets].select_map(:partition_key)).to eq(['device_id:dev-1'])

      claim = store.claim_next('tags_eager', selector, worker_id: 'w-1')
      expect(claim.messages.map { |m| m.payload.text }).to eq(['one'])

      store.append(note('two', device_id: 'dev-1'))
      expect {
        store.append(note('late'), guard: claim.guard)
      }.to raise_error(Sourced::ConcurrentAppendError)
    end

    it 'keeps tags through scheduling' do
      now = Time.now
      store.append(note('later', device_id: 'dev-1').at(now + 2))

      Timecop.freeze(now + 3) { store.update_schedule! }

      messages, = store.read(Sourced::Selector[StoreTestMessages::NoteAdded].by(:device_id).bind(device_id: 'dev-1'))
      expect(messages.map { |m| m.payload.text }).to eq(['later'])
      expect(messages.first.tags).to eq(device_id: 'dev-1')
    end
  end

  describe 'references' do
    # :name isn't a reference: the store doesn't index it, so it partitions nothing.
    let(:unindexed) { Sourced::Selector[StoreTestMessages::DeviceRegistered].by(name: 'Sensor A') }
    let(:indexed) { Sourced::Selector[StoreTestMessages::DeviceRegistered].by(device_id: 'dev-1') }

    before do
      store.append([
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-1', name: 'Sensor A' }),
        StoreTestMessages::DeviceRegistered.new(payload: { device_id: 'dev-2', name: 'Sensor B' })
      ])
    end

    it 'reads a partition by a reference' do
      expect(store.read(indexed).messages.map { |m| m.payload.device_id }).to eq(['dev-1'])
    end

    it "doesn't read a partition by an attribute that isn't a reference" do
      expect(store.read(unindexed).messages).to eq([])
    end

    it 'claims partitions by a reference only' do
      selector = Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:device_id)
      store.register_consumer_group('by_device', selector)
      claim = store.claim_next('by_device', selector, worker_id: 'w-1')
      expect(claim.partition_value).to eq('device_id' => 'dev-1')

      store.register_consumer_group('by_name', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:name))
      expect(store.claim_next('by_name', Sourced::Selector[StoreTestMessages::DeviceRegistered].by(:name), worker_id: 'w-1')).to be_nil
    end
  end

  describe 'partition keys from payload and tags' do
    let(:types) { [StoreTestMessages::SomethingHappened, StoreTestMessages::OrderTouched] }
    let(:partition) { { order_id: '01', tenant_id: 't1' } }
    let(:selector) { Sourced::Selector[StoreTestMessages::SomethingHappened, StoreTestMessages::OrderTouched].by(:order_id, :tenant_id) }

    def happened(note, tenant_id)
      StoreTestMessages::SomethingHappened.new(payload: { order_id: '01', note: }).with_tags(tenant_id:)
    end

    def touched = StoreTestMessages::OrderTouched.new(payload: { order_id: '01' })

    def notes(messages) = messages.map { |m| m.type == StoreTestMessages::OrderTouched.type ? :touched : m.payload.note }

    before do
      store.append([happened('a', 't1'), happened('b', 't2'), touched, happened('c', 't1')])
    end

    it 'claims only the partition matching both keys, plus the foreign partial-key event' do
      store.register_consumer_group('mixed', Sourced::Selector[*types].by(:order_id, :tenant_id))

      claim = store.claim_next('mixed', Sourced::Selector[*types].by(:order_id, :tenant_id), worker_id: 'w-1')
      expect(claim.partition_value).to eq('order_id' => '01', 'tenant_id' => 't1')
      expect(notes(claim.messages)).to eq(['a', :touched, 'c'])
    end

    it 'reads the same messages with a selector bound to the partition' do
      read = store.read(selector.bind(**partition))
      expect(notes(read.messages)).to eq(['a', :touched, 'c'])
      expect(read.guard).to eq(Sourced::ConsistencyGuard.new(selector: selector.bind(order_id: '01', tenant_id: 't1'), last_position: 4))
    end

    it 'reads a partition whose tag key_pair does not exist yet: only the foreign event' do
      read = store.read(selector.bind(order_id: '01', tenant_id: 't9'))
      expect(notes(read.messages)).to eq([:touched])
    end

    it 'honours after_position and limit' do
      read = store.read(selector.bind(**partition), after_position: 1, limit: 1)
      expect(notes(read.messages)).to eq([:touched])
      expect(read.guard.last_position).to eq(3)
    end

    shared_examples 'a partition guard' do
      it 'does not conflict with an append to another partition' do
        store.append(happened('other', 't2'))
        store.append(StoreTestMessages::OrderTouched.new(payload: { order_id: '02' }))
        expect { store.append(happened('next', 't1'), guard:) }.not_to raise_error
      end

      it 'conflicts with an append to its partition' do
        store.append(happened('concurrent', 't1'))
        expect { store.append(happened('next', 't1'), guard:) }.to raise_error(Sourced::ConcurrentAppendError)
      end

      it 'conflicts with a foreign event in its partition' do
        store.append(touched)
        expect { store.append(happened('next', 't1'), guard:) }.to raise_error(Sourced::ConcurrentAppendError)
      end

      it 'keeps working after ActionRunner-style position bumps' do
        position = store.append(happened('mine', 't1'), guard:)
        expect { store.append(happened('more', 't1'), guard: guard.with(last_position: position)) }.not_to raise_error
      end
    end

    context 'with a claim guard' do
      before { store.register_consumer_group('mixed', Sourced::Selector[*types].by(:order_id, :tenant_id)) }

      let!(:guard) do
        store.claim_next('mixed', Sourced::Selector[*types].by(:order_id, :tenant_id), worker_id: 'w-1').guard
      end

      it_behaves_like 'a partition guard'
    end

    context 'with a read guard' do
      let!(:guard) { store.read(selector.bind(**partition)).guard }

      it_behaves_like 'a partition guard'
    end

    context 'with a guard read from an empty partition' do
      let!(:guard) { store.read(selector.bind(order_id: '02', tenant_id: 't1')).guard }

      it 'conflicts with the first append to the partition' do
        store.append(StoreTestMessages::OrderTouched.new(payload: { order_id: '02' }))
        expect {
          store.append(StoreTestMessages::OrderTouched.new(payload: { order_id: '02' }), guard:)
        }.to raise_error(Sourced::ConcurrentAppendError)
      end
    end
  end

  describe 'native Ruby types (message codec)' do
    it 'round-trips Dates, Times, Symbols and Decimals through the JSON payload column' do
      at = Time.at(1_700_000_000, 123_456)
      store.append(StoreTestMessages::Booking.new(payload: {
        booking_id: 'b-1',
        starts_on: Date.new(2026, 1, 2),
        booked_at: at,
        status: :confirmed,
        price: BigDecimal('19.99'),
        seats: [{ row: 'A', reserved_on: Date.new(2026, 1, 1) }, { row: 'B', reserved_on: nil }]
      }))

      messages, = store.read(Sourced::Selector[StoreTestMessages::Booking].by(:booking_id).bind(booking_id: 'b-1'))
      payload = messages.first.payload

      expect(payload.starts_on).to eq(Date.new(2026, 1, 2))
      expect(payload.booked_at).to be_a(Time)
      expect(payload.booked_at.usec).to eq(123_456)
      expect(payload.status).to eq(:confirmed)
      expect(payload.price).to eq(BigDecimal('19.99'))
      expect(payload.seats.map(&:row)).to eq(%w[A B])
      expect(payload.seats.first.reserved_on).to eq(Date.new(2026, 1, 1))
      expect(payload.seats.last.reserved_on).to be_nil
    end

    it 'stores them JSON-native on the wire' do
      store.append(StoreTestMessages::Booking.new(payload: {
        booking_id: 'b-1',
        starts_on: Date.new(2026, 1, 2),
        booked_at: Time.at(1_700_000_000, 123_456),
        status: :confirmed,
        price: BigDecimal('19.99'),
        seats: []
      }))

      stored = JSON.parse(db[:sourced_messages].first[:payload])

      expect(stored).to eq(
        'booking_id' => 'b-1',
        'starts_on' => '2026-01-02',
        'booked_at' => Time.at(1_700_000_000, 123_456).iso8601(6),
        'status' => 'confirmed',
        'price' => '19.99',
        'seats' => []
      )
    end

    it 'round-trips them through scheduling and promotion too' do
      now = Time.now
      due = StoreTestMessages::Booking.new(
        payload: {
          booking_id: 'b-1',
          starts_on: Date.new(2026, 1, 2),
          booked_at: Time.at(1_700_000_000, 123_456),
          status: :confirmed,
          price: BigDecimal('19.99'),
          seats: []
        },
        metadata: { source: 'test' }
      ).at(now + 2)

      store.append(due)
      Timecop.freeze(now + 3) { expect(store.update_schedule!).to eq(1) }

      messages, = store.read(Sourced::Selector[StoreTestMessages::Booking].by(:booking_id).bind(booking_id: 'b-1'))
      payload = messages.first.payload

      expect(payload.starts_on).to eq(Date.new(2026, 1, 2))
      expect(payload.booked_at.usec).to eq(123_456)
      expect(payload.status).to eq(:confirmed)
      expect(payload.price).to eq(BigDecimal('19.99'))
      expect(messages.first.metadata[:source]).to eq('test')
    end

    it 'raises when a stored payload no longer satisfies its schema' do
      store.append(StoreTestMessages::Booking.new(payload: {
        booking_id: 'b-1',
        starts_on: Date.new(2026, 1, 2),
        booked_at: Time.now,
        status: :confirmed,
        price: BigDecimal('1'),
        seats: []
      }))
      db[:sourced_messages].update(payload: JSON.dump(booking_id: 'b-1', starts_on: 'not-a-date'))

      expect {
        store.read(Sourced::Selector[StoreTestMessages::Booking].by(:booking_id).bind(booking_id: 'b-1'))
      }.to raise_error(Sourced::Store::MessageCodec::DecodeError, /store_test\.booking/)
    end

    it 'uses a codec configured on the store, encoders and all' do
      store.message_codec = Sourced::Store::MessageCodec.new(
        format: StoreTestMessages::StoreCodec,
        registry: CodecSpecHelpers::Registry.new([StoreTestMessages::PointPlotted])
      ).compile!
      point = StoreTestMessages::Point.new(x: 1, y: 2)

      store.append(StoreTestMessages::PointPlotted.new(payload: { plot_id: 'p-1', point: }))

      expect(JSON.parse(db[:sourced_messages].first[:payload])['point']).to eq('1,2')

      messages, = store.read(Sourced::Selector[StoreTestMessages::PointPlotted].by(:plot_id).bind(plot_id: 'p-1'))
      expect(messages.first.payload.point).to eq(point)
    end
  end
end
