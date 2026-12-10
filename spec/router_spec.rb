# frozen_string_literal: true

require 'spec_helper'
require 'sourced'
require 'sourced/store'
require 'sequel'

module RouterTestMessages
  DeviceRegistered = Sourced::Message.define('router_test.device.registered') do
    reference :device_id, String
    attribute :name, String
  end

  DeviceBound = Sourced::Message.define('router_test.device.bound') do
    reference :device_id, String
    reference :asset_id, String
  end

  BindDevice = Sourced::Message.define('router_test.bind_device') do
    reference :device_id, String
    reference :asset_id, String
  end

  NotifyBound = Sourced::Message.define('router_test.notify_bound') do
    reference :device_id, String
  end

  RenameDevice = Sourced::Message.define('router_test.rename_device') do
    reference :device_id, String
    attribute :name, String
  end

  DeviceRenamed = Sourced::Message.define('router_test.device.renamed') do
    reference :device_id, String
    attribute :name, String
  end

  # Projector messages
  DeviceListed = Sourced::Message.define('router_test.device.listed') do
    reference :device_id, String
  end

  # Simple reactor messages
  DeviceAudited = Sourced::Message.define('router_test.device.audited') do
    reference :device_id, String
    attribute :event_type, String
  end

  # Queue-mode worker messages
  QueueJob = Sourced::Message.define('router_test.queue_job') do
    reference :queue_id, String
    attribute :name, String
  end

  # Carries order_id in its payload; tenant_id comes as a tag.
  SomethingHappened = Sourced::Message.define('router_test.something.happened') do
    reference :order_id, String
    attribute :note, String
  end

  # Foreign event carrying only order_id.
  OrderTouched = Sourced::Message.define('router_test.order.touched') do
    reference :order_id, String
  end

  # Declares both keys, so the mixed-keys reactors pass PartitionSchema.check!.
  OrderOpened = Sourced::Message.define('router_test.order.opened') do
    reference :order_id, String
    reference :tenant_id, String
  end
end

# Records the history the Router reads for each claim.
module RouterTestHistoryRecorder
  def histories = (@histories ||= [])

  def handle_claim(claim, history:)
    histories << history
    claim.messages.map { |m| [Sourced::Actions::OK, m] }
  end
end

# Partitioned by a payload key and a tag key.
class RouterTestMixedKeysReactor
  extend Sourced::Consumer
  extend RouterTestHistoryRecorder

  partition_by :order_id, :tenant_id
  consumer_group 'router_test_mixed_keys'

  def self.handled_messages = [RouterTestMessages::OrderOpened, RouterTestMessages::SomethingHappened]
  def self.history_selector = Sourced::Selector[RouterTestMessages::SomethingHappened, RouterTestMessages::OrderTouched].by(:order_id, :tenant_id)
end

# Declares a narrower selector: only SomethingHappened, by order_id.
class RouterTestCustomHistoryReactor
  extend Sourced::Consumer
  extend RouterTestHistoryRecorder

  partition_by :order_id, :tenant_id
  consumer_group 'router_test_custom_history'

  def self.handled_messages = [RouterTestMessages::OrderOpened, RouterTestMessages::SomethingHappened]

  def self.history_selector = Sourced::Selector[RouterTestMessages::SomethingHappened].by(:order_id)
end

# Id-partitioned queue reactor: gets no history.
class RouterTestQueueHistoryReactor
  extend Sourced::Consumer
  extend RouterTestHistoryRecorder

  consumer_group 'router_test_queue_history'
  exclusive

  def self.handled_messages = [RouterTestMessages::OrderTouched]
end

# Test decider for router specs
class RouterTestDecider < Sourced::Decider
  partition_by :device_id
  consumer_group 'router_test_decider'

  context { { exists: false, bound: false } }

  evolve RouterTestMessages::DeviceRegistered do |context, _evt|
    context[:exists] = true
  end

  evolve RouterTestMessages::DeviceBound do |context, _evt|
    context[:bound] = true
  end

  command RouterTestMessages::BindDevice => RouterTestMessages::DeviceBound do |context, cmd|
    raise 'Not found' unless context[:exists]
    raise 'Already bound' if context[:bound]
    event RouterTestMessages::DeviceBound, device_id: cmd.payload.device_id, asset_id: cmd.payload.asset_id
  end

  evolve RouterTestMessages::DeviceRenamed do |context, evt|
    context[:name] = evt.payload.name
  end

  command RouterTestMessages::RenameDevice => RouterTestMessages::DeviceRenamed do |context, cmd|
    raise 'Not found' unless context[:exists]
    event RouterTestMessages::DeviceRenamed, device_id: cmd.payload.device_id, name: cmd.payload.name
  end

  reaction RouterTestMessages::DeviceBound => RouterTestMessages::NotifyBound do |_context, evt|
    RouterTestMessages::NotifyBound.new(payload: { device_id: evt.payload.device_id })
  end
end

# Test projector for router specs
class RouterTestProjector < Sourced::Projector::StateStored
  partition_by :device_id
  consumer_group 'router_test_projector'

  context { { devices: [] } }

  evolve RouterTestMessages::DeviceRegistered do |context, evt|
    context[:devices] << evt.payload.name
  end

  evolve RouterTestMessages::DeviceBound do |context, _evt|
    # nothing
  end

  sync do |context:, messages:, replaying:|
    # In a real projector, this would persist to DB
    context[:synced] = true
  end
end

# Simple reactor: just extends Consumer, defines handled_messages, implements handle_claim.
# Logs an audit trail message for every DeviceRegistered or DeviceBound it sees.
class RouterTestAuditReactor
  extend Sourced::Consumer

  partition_by :device_id
  consumer_group 'router_test_audit'

  def self.handled_messages
    [RouterTestMessages::DeviceRegistered, RouterTestMessages::DeviceBound]
  end

  def self.handle_claim(claim)
    each_with_partial_ack(claim.messages) do |msg|
      audit = RouterTestMessages::DeviceAudited.new(
        payload: { device_id: msg.payload.device_id, event_type: msg.type }
      )
      [Sourced::Actions::Append.new(audit), msg]
    end
  end
end

# Exclusive worker: deletes its messages on ack. Fails on a job named 'fail'.
class RouterTestQueueWorker
  extend Sourced::Consumer

  partition_by :queue_id
  consumer_group 'router_test_queue'
  exclusive

  def self.handled_messages
    [RouterTestMessages::QueueJob]
  end

  def self.handle_claim(claim)
    each_with_partial_ack(claim.messages) do |msg|
      raise 'boom' if msg.payload.name == 'fail'

      # explicitly delete the handled message on ack (queue semantics)
      [{ type: :ack, delete: true }, msg]
    end
  end
end

# Messages for the duck-typed (Sidereal-Commander-shaped) reactor.
module RouterQueueMessages
  DoThing = Sourced::Command.define('router_q.do_thing') do
    attribute :n, Integer
  end

  DoNext = Sourced::Command.define('router_q.do_next') do
    attribute :n, Integer
  end
end

# Mimics a Sidereal Commander adapter: does NOT `extend Sourced::Consumer` and
# depends only on the shared message library. Returns plain-Hash action signals.
# No partition_keys → Router partitions by message id. Exclusive → deletes on ack.
class FakeCommander
  HANDLED = [RouterQueueMessages::DoThing, RouterQueueMessages::DoNext].freeze

  def self.processed
    @processed ||= []
  end

  def self.reset!
    @processed = []
  end

  # no .group_id → Router defaults it to the class name, normalized ('fake_commander')
  def self.exclusive? = true
  def self.claim_selector = Sourced::Selector[*HANDLED].by_message_id

  def self.handle_claim(claim)
    claim.messages.map do |cmd|
      signals = []
      case cmd.type
      when 'router_q.do_thing'
        raise 'boom' if cmd.payload.n == 99 # simulate a handler failure

        processed << [:thing, cmd.payload.n]
        # dispatch a follow-up command (like a Sidereal handler)
        signals << { type: :append, messages: [RouterQueueMessages::DoNext.new(payload: { n: cmd.payload.n })] }
      else
        processed << [:next, cmd.payload.n]
      end
      # explicitly delete the handled command on ack (queue semantics)
      signals << { type: :ack, delete: true }
      [signals, cmd]
    end
  end
end

# Same as FakeCommander but NOT exclusive — invalid (no partition_keys).
class NonExclusiveCommander
  def self.group_id = 'non_exclusive_commander'
  def self.claim_selector = Sourced::Selector[RouterQueueMessages::DoThing].by_message_id
  def self.handle_claim(claim) = []
end

# Non-queue reactor that overlaps RouterTestQueueWorker's message type.
class RouterTestQueueObserver
  extend Sourced::Consumer

  partition_by :queue_id
  consumer_group 'router_test_queue_observer'

  def self.handled_messages
    [RouterTestMessages::QueueJob]
  end

  def self.handle_claim(claim)
    [Sourced::Actions::OK, claim.messages.last]
  end
end

RSpec.describe Sourced::Router do
  let(:db) { Sequel.sqlite }
  let(:store) { Sourced::Store.new(db) }
  let(:router) { Sourced::Router.new(store: store) }

  before do
    store.install!
  end

  describe '.new with reactors:' do
    it 'validates and routes to the reactors without touching the store' do
      expect(store).not_to receive(:register_consumer_group)

      routed = Sourced::Router.new(store:, reactors: [RouterTestDecider])

      expect(routed.reactors).to eq([RouterTestDecider])
      expect(store.consumer_group_active?('router_test_decider')).to be false
    end

    it 'raises for reactors sharing a group_id' do
      twin = Class.new do
        def self.name = 'RouterTestTwin'
        def self.group_id = 'router_test_decider'
        def self.claim_selector = Sourced::Selector[RouterTestMessages::DeviceRegistered].by(:device_id)
        def self.handle_claim(_claim) = []
      end

      expect {
        Sourced::Router.new(store:, reactors: [RouterTestDecider, twin])
      }.to raise_error(ArgumentError, /RouterTestDecider already uses group_id "router_test_decider"/)
    end

    it "raises for a group_id that isn't lowercase and dot-separated" do
      odd = Class.new do
        def self.name = 'RouterTestOdd'
        def self.group_id = 'Router::Odd'
        def self.claim_selector = Sourced::Selector[RouterTestMessages::DeviceRegistered].by(:device_id)
        def self.handle_claim(_claim) = []
      end
    
      expect {
        Sourced::Router.new(store:, reactors: [odd])
      }.to raise_error(ArgumentError, /RouterTestOdd: group_id "Router::Odd" isn't lowercase and dot-separated/)
    end
    
    it 'registers the group under its label, the class name' do
      Sourced::Router.new(store:, reactors: [RouterTestDecider]).setup!
      group = store.stats.groups.find { _1[:group_id] == RouterTestDecider.group_id }
      expect(group[:label]).to eq('RouterTestDecider')
    end

    it 'validates exclusive ownership' do
      rival = Class.new do
        def self.claim_selector = RouterTestQueueWorker.claim_selector
        def self.handle_claim(_claim) = []
        def self.group_id = 'rival'
      end

      expect {
        Sourced::Router.new(store:, reactors: [RouterTestQueueWorker, rival])
      }.to raise_error(ArgumentError, /exclusive reactor/)
    end

    it 'allows two reactors handling the same command type' do
      rival = Class.new(Sourced::Decider) do
        consumer_group 'rival'
        partition_by :device_id
        command(RouterTestMessages::BindDevice => nil) { |_context, _cmd| nil }
      end

      expect {
        Sourced::Router.new(store:, reactors: [RouterTestDecider, rival])
      }.not_to raise_error
    end

    it "raises for a history selector keyed by what the claim selector doesn't partition by" do
      reactor = Class.new do
        def self.group_id = 'router_test_unbindable'
        def self.claim_selector = Sourced::Selector[RouterTestMessages::DeviceRegistered].by(:device_id)
        def self.history_selector = Sourced::Selector[RouterTestMessages::DeviceBound].by(:device_id, :asset_id)
        def self.handle_claim(_claim, history:) = []
      end

      expect {
        Sourced::Router.new(store:, reactors: [reactor])
      }.to raise_error(Sourced::DefinitionError, /selector is scoped by asset_id, which its claim_selector \(device_id\) doesn't partition by/)
    end

    it 'checks history keys for a reactor with a partition_schema and no validate!' do
      reactor = Class.new do
        def self.group_id = 'router_test_schema_unbindable'
        def self.partition_schema = Sourced::Types::Hash[device_id: Sourced::Types::String]
        def self.claim_selector = Sourced::Selector[RouterTestMessages::DeviceRegistered].by(:device_id)
        def self.history_selector = Sourced::Selector[RouterTestMessages::DeviceBound].by(:device_id, :asset_id)
        def self.handle_claim(_claim, history:) = []
      end

      expect {
        Sourced::Router.new(store:, reactors: [reactor])
      }.to raise_error(Sourced::DefinitionError, /scoped by asset_id/)
    end
  end

  describe '#handle_next_for' do
    it 'raises for a reactor not registered with this router' do
      routed = Sourced::Router.new(store:, reactors: [RouterTestDecider]).setup!

      expect {
        routed.handle_next_for(RouterTestQueueWorker)
      }.to raise_error(Sourced::Router::UnregisteredReactorError, /RouterTestQueueWorker is not registered with this router \(registered: RouterTestDecider \(router_test_decider\)\)/)
    end
  end

  describe 'start_from' do
    let(:late_decider) do
      Class.new(RouterTestDecider) do
        consumer_group 'router_test_late_decider'
        start_from :now
      end
    end

    def device(id) = RouterTestMessages::DeviceRegistered.new(payload: { device_id: id, name: id })
    def bind(id) = RouterTestMessages::BindDevice.new(payload: { device_id: id, asset_id: "a-#{id}" })

    def bound_devices
      store.read(Sourced::Selector[RouterTestMessages::DeviceBound]).messages.map { _1.payload.device_id }
    end

    it 'decides only commands appended after the group is created, with full history' do
      store.append([device('dev-1'), bind('dev-1'), device('dev-2')])
      routed = Sourced::Router.new(store:, reactors: [late_decider]).setup!
      store.append([bind('dev-2')])

      3.times { routed.handle_next_for(late_decider) }

      # dev-1's command came before the group; dev-2's is decided with the
      # registration it found in history, which was before the group too.
      expect(bound_devices).to eq(['dev-2'])
    end

    it 'passes duck-typed reactors without it to the store as :beginning' do
      reactor = Class.new do
        def self.name = 'RouterTestDuckTyped'
        def self.claim_selector = Sourced::Selector[RouterTestMessages::NotifyBound].by(:device_id)
        def self.handle_claim(claim) = claim.messages.map { [Sourced::Actions::OK, _1] }
      end
      expect(store).to receive(:register_consumer_group)
        .with('router_test_duck_typed', anything, hash_including(start_from: :beginning))

      Sourced::Router.new(store:, reactors: [reactor]).setup!
    end
  end

  describe '#setup!' do
    it 'freezes the error strategy' do
      routed = Sourced::Router.new(store:).setup!

      expect(routed.error_strategy).to be_frozen
    end

    it 'registers the consumer groups of every reactor, idempotently' do
      routed = Sourced::Router.new(store:, reactors: [RouterTestDecider])

      expect(routed.setup!).to be(routed)
      routed.setup!

      expect(store.consumer_group_active?('router_test_decider')).to be true
    end
  end

  describe 'error handling' do
    let(:failing) do
      Class.new do
        def self.name = 'RouterTestFailing'
        def self.claim_selector = Sourced::Selector[RouterTestMessages::DeviceRegistered].by(:device_id)
        def self.handle_claim(_claim) = raise('boom')
      end
    end

    before do
      store.append(RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' }))
    end

    it "calls the router's error strategy for reactors without on_exception" do
      calls = []
      strategy = ->(exception, message, _group) { calls << [exception.message, message.type] }
      routed = Sourced::Router.new(store:, reactors: [failing], error_strategy: strategy).setup!

      routed.handle_next_for(failing)

      expect(calls).to eq([['boom', 'router_test.device.registered']])
    end

    it "calls the reactor's own on_exception instead of the strategy" do
      handled = []
      failing.define_singleton_method(:on_exception) { |exception, _message, _group| handled << exception.message }
      strategy = ->(*) { raise 'strategy should not be called' }
      routed = Sourced::Router.new(store:, reactors: [failing], error_strategy: strategy).setup!

      routed.handle_next_for(failing)

      expect(handled).to eq(['boom'])
    end
  end

  describe '#register' do
    it 'creates consumer group and introspects handle_claim signature' do
      router.register(RouterTestDecider)

      expect(store.consumer_group_active?('router_test_decider')).to be true
      expect(router.reactors).to include(RouterTestDecider)
    end

    it 'passes partition_keys to register_consumer_group' do
      router.register(RouterTestDecider)

      row = db[:sourced_consumer_groups].where(group_id: 'router_test_decider').first
      expect(JSON.parse(row[:partition_by])).to eq(['device_id'])
    end
  end

  describe '#handle_next_for' do
    before do
      router.register(RouterTestDecider)
      router.register(RouterTestProjector)
    end

    it 'returns false when no work available' do
      result = router.handle_next_for(RouterTestDecider)
      expect(result).to be false
    end

    it 'claims, calls handle_claim, executes actions + acks in transaction' do
      # Set up: register device first (as history), then send bind command
      store.append(
        RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      )
      store.append(
        RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' })
      )

      result = router.handle_next_for(RouterTestDecider)
      expect(result).to be true

      # DeviceBound event should have been appended to store
      selector = Sourced::Selector[RouterTestMessages::DeviceBound].by(:device_id).bind(device_id: 'd1')
      read_result = store.read(selector)
      expect(read_result.messages.size).to eq(1)
      expect(read_result.messages.first).to be_a(RouterTestMessages::DeviceBound)
    end

    it 'handles several queued commands on one partition in a single claim' do
      # Commands that pile up while no worker runs (a stopped or failing-over
      # dispatcher) are claimed together; each one's events must append
      # without the batch tripping over its own earlier appends.
      store.append(RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' }))
      store.append(RouterTestMessages::RenameDevice.new(payload: { device_id: 'd1', name: 'Sensor A' }))
      store.append(RouterTestMessages::RenameDevice.new(payload: { device_id: 'd1', name: 'Sensor B' }))
      store.append(RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' }))

      expect(router.handle_next_for(RouterTestDecider)).to be true
      # Drain: the bound event's deferred reaction takes one more claim.
      5.times { break unless router.handle_next_for(RouterTestDecider) }

      renamed = store.read(Sourced::Selector[RouterTestMessages::DeviceRenamed].by(:device_id).bind(device_id: 'd1')).messages
      expect(renamed.map { |m| m.payload.name }).to eq(['Sensor A', 'Sensor B'])
      bound = store.read(Sourced::Selector[RouterTestMessages::DeviceBound].by(:device_id).bind(device_id: 'd1')).messages
      expect(bound.size).to eq(1)
    end

    it 'reads history for decider, skips history for projector' do
      store.append(
        RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      )

      # Projector should process without history
      result = router.handle_next_for(RouterTestProjector)
      expect(result).to be true
    end

    it 'releases on ConcurrentAppendError' do
      store.append(
        RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      )
      store.append(
        RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' })
      )

      # Stub store.append to raise ConcurrentAppendError after claim
      original_append = store.method(:append)
      call_count = 0
      allow(store).to receive(:append) do |*args, **kwargs|
        call_count += 1
        if call_count > 0 && kwargs[:guard]
          raise Sourced::ConcurrentAppendError, 'conflict'
        end
        original_append.call(*args, **kwargs)
      end

      result = router.handle_next_for(RouterTestDecider)
      expect(result).to be true

      # Offset should be released (not advanced) — can re-claim
      claim = store.claim_next(
        'router_test_decider',
        RouterTestDecider.claim_selector,
        worker_id: 'w-1'
      )
      expect(claim).not_to be_nil
    end

    it "releases on a store's busy error, without counting it as the reactor's failure" do
      store.append(
        RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      )
      store.append(
        RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' })
      )
      allow(RouterTestDecider).to receive(:handle_claim).and_raise(Sourced::Store::BusyError, 'database is locked')
      allow(RouterTestDecider).to receive(:on_exception)

      expect(router.handle_next_for(RouterTestDecider)).to be true

      expect(RouterTestDecider).not_to have_received(:on_exception)
      expect(store.consumer_group_active?(RouterTestDecider.group_id)).to be true
      row = db[:sourced_consumer_groups].where(group_id: RouterTestDecider.group_id).first
      expect(row[:status]).to eq('active')
      expect(store.claim_next('router_test_decider', RouterTestDecider.claim_selector, worker_id: 'w-1')).not_to be_nil
    end

    it 'releases on StandardError and calls on_exception' do
      store.append(
        RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      )
      store.append(
        RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' })
      )

      # Make handle_claim raise
      allow(RouterTestDecider).to receive(:handle_claim).and_raise(RuntimeError, 'boom')
      allow(RouterTestDecider).to receive(:on_exception)

      result = router.handle_next_for(RouterTestDecider)
      expect(result).to be true
      expect(RouterTestDecider).to have_received(:on_exception)
    end

    it 'on_exception fails consumer group when default strategy' do
      store.append(
        RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      )
      store.append(
        RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' })
      )

      allow(RouterTestDecider).to receive(:handle_claim).and_raise(RuntimeError, 'boom')

      router.handle_next_for(RouterTestDecider)
      expect(store.consumer_group_active?(RouterTestDecider.group_id)).to be false
      row = db[:sourced_consumer_groups].where(group_id: RouterTestDecider.group_id).first
      expect(row[:status]).to eq('failed')
    end

    it 'on_exception persists error_context in the database' do
      store.append(
        RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      )
      store.append(
        RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' })
      )

      allow(RouterTestDecider).to receive(:handle_claim).and_raise(RuntimeError, 'boom')

      router.handle_next_for(RouterTestDecider)

      row = db[:sourced_consumer_groups].where(group_id: RouterTestDecider.group_id).first
      expect(row[:error_context]).not_to be_nil
      expect(row[:status]).to eq('failed')
    end

    it 'on_exception with retry strategy moves the consumer group to retrying, recording the failed claim' do
      store.append(
        RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      )
      store.append(
        RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' })
      )

      retry_strategy = Sourced::ErrorStrategy.new
      retry_strategy.retry(times: 3, after: 5)
      retrying_router = Sourced::Router.new(store:, reactors: [RouterTestDecider], error_strategy: retry_strategy).setup!

      allow(RouterTestDecider).to receive(:handle_claim).and_raise(RuntimeError, 'boom')

      retrying_router.handle_next_for(RouterTestDecider)

      row = db[:sourced_consumer_groups].where(group_id: RouterTestDecider.group_id).first
      expect(row[:retry_at]).not_to be_nil
      expect(row[:status]).to eq('retrying')

      ctx = JSON.parse(row[:error_context], symbolize_names: true)
      expect(ctx[:retry_count]).to eq(1)
      expect(ctx[:offset_id]).to eq(db[:sourced_offsets].get(:id))
      expect(ctx[:exception_message]).to eq('boom')
    end

    context 'with a retrying group' do
      # Built before handle_claim is stubbed: the router reads its signature.
      let!(:retrying_router) do
        strategy = Sourced::ErrorStrategy.new
        strategy.retry(times: 3, after: 0)
        Sourced::Router.new(store:, reactors: [RouterTestDecider], error_strategy: strategy).setup!
      end

      def status = db[:sourced_consumer_groups].where(group_id: RouterTestDecider.group_id).get(:status)
      def context = JSON.parse(db[:sourced_consumer_groups].where(group_id: RouterTestDecider.group_id).get(:error_context))

      before do
        store.append(RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' }))
        store.append(RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' }))
      end

      # handle_claim raises with each of +failures+, in turn, then handles claims.
      def failing(*failures)
        allow(RouterTestDecider).to receive(:handle_claim).and_wrap_original do |original, claim, **kwargs|
          failure = failures.shift
          raise failure if failure

          original.call(claim, **kwargs)
        end
      end

      it 'recovers once the partition it failed on is processed, counting retries again' do
        failing(RuntimeError.new('boom'))

        retrying_router.handle_next_for(RouterTestDecider)
        expect(status).to eq('retrying')

        retrying_router.handle_next_for(RouterTestDecider)
        expect(status).to eq('active')
        expect(context).to eq('retry_count' => 0)
      end

      it 'is active while retrying, as workers claim it' do
        failing(RuntimeError.new('boom'))

        retrying_router.handle_next_for(RouterTestDecider)
        expect(status).to eq('retrying')
        expect(store.consumer_group_active?(RouterTestDecider.group_id)).to be(true)
      end

      it 'records the retry before releasing the failed claim' do
        failing(RuntimeError.new('boom'))
        status_at_release = nil
        allow(store).to receive(:release).and_wrap_original do |original, *args, **kwargs|
          status_at_release = status
          original.call(*args, **kwargs)
        end

        retrying_router.handle_next_for(RouterTestDecider)
        expect(status_at_release).to eq('retrying')
      end

      it "records a partial batch's retry before acking what it processed" do
        failing(Sourced::PartialBatchError.new([], nil, RuntimeError.new('partial')))
        status_at_ack = nil
        allow(retrying_router).to receive(:execute_actions).and_wrap_original do |original, *args, &block|
          status_at_ack = status
          original.call(*args, &block)
        end

        retrying_router.handle_next_for(RouterTestDecider)
        expect(status_at_ack).to eq('retrying')
      end

      it "recovers in the ack's transaction" do
        failing(RuntimeError.new('boom'))
        retrying_router.handle_next_for(RouterTestDecider)

        # Recording the recovery fails once: the ack rolls back with it.
        recover_failed = false
        allow(store).to receive(:updating_consumer_group).and_wrap_original do |original, group_id, **kwargs, &block|
          unless kwargs[:offset_id] || recover_failed
            recover_failed = true
            raise 'recover failed'
          end
          original.call(group_id, **kwargs, &block)
        end
        retrying_router.handle_next_for(RouterTestDecider)

        expect(db[:sourced_offsets].get(:last_position)).to eq(0)
        expect(context).to include('retry_count' => 2, 'exception_message' => 'recover failed')
      end

      it "ignores an on_exception stop for a group an operator stopped mid-claim" do
        allow(RouterTestDecider).to receive(:handle_claim) do
          store.stop_consumer_group(RouterTestDecider.group_id)
          raise 'boom'
        end
        allow(RouterTestDecider).to receive(:on_exception) { |_e, _msg, group| group.stop(message: 'boom') }

        expect(retrying_router.handle_next_for(RouterTestDecider)).to be(true)
        expect(status).to eq('stopped')
      end

      it 'keeps retrying while the partition it failed on fails again' do
        failing(RuntimeError.new('boom'), RuntimeError.new('again'))

        2.times { retrying_router.handle_next_for(RouterTestDecider) }
        expect(status).to eq('retrying')
        expect(context).to include('retry_count' => 2, 'exception_message' => 'again')
      end

      it "doesn't recover on a partially processed batch" do
        failing(RuntimeError.new('boom'), Sourced::PartialBatchError.new([], nil, RuntimeError.new('partial')))

        2.times { retrying_router.handle_next_for(RouterTestDecider) }
        expect(status).to eq('retrying')
        expect(context).to include('retry_count' => 2, 'exception_message' => 'partial')
      end
    end
  end

  describe '#drain' do
    before do
      router.register(RouterTestDecider)
      router.register(RouterTestProjector)
    end

    it 'processes all reactors until no work remains' do
      store.append(
        RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      )
      store.append(
        RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' })
      )

      router.drain

      # Decider should have produced DeviceBound
      selector = Sourced::Selector[RouterTestMessages::DeviceBound].by(:device_id).bind(device_id: 'd1')
      read_result = store.read(selector)
      expect(read_result.messages.size).to eq(1)

      # Projector should have processed DeviceRegistered and DeviceBound
      # (it handles both via evolve)
    end
  end

  describe 'full integration: append commands → Decider → events → Projector' do
    before do
      router.register(RouterTestDecider)
      router.register(RouterTestProjector)
    end

    it 'events are correlated with the command that produced them' do
      reg = RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      store.append(reg)

      cmd = RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' })
      store.append(cmd)

      router.drain

      # Read the DeviceBound event
      selector = Sourced::Selector[RouterTestMessages::DeviceBound].by(:device_id).bind(device_id: 'd1')
      bound = store.read(selector).messages.find { |m| m.is_a?(RouterTestMessages::DeviceBound) }

      expect(bound).not_to be_nil
      expect(bound.causation_id).to eq(cmd.id)
      expect(bound.correlation_id).to eq(cmd.correlation_id)
    end

    it 'reaction messages are correlated with the event reacted to, not the command' do
      reg = RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      store.append(reg)

      cmd = RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' })
      store.append(cmd)

      router.drain

      # Read the DeviceBound event (produced by command handler)
      bound_selector = Sourced::Selector[RouterTestMessages::DeviceBound].by(:device_id).bind(device_id: 'd1')
      bound = store.read(bound_selector).messages.find { |m| m.is_a?(RouterTestMessages::DeviceBound) }

      # Read the NotifyBound reaction message (produced by reaction handler)
      notify_selector = Sourced::Selector[RouterTestMessages::NotifyBound].by(:device_id).bind(device_id: 'd1')
      notify = store.read(notify_selector).messages.find { |m| m.is_a?(RouterTestMessages::NotifyBound) }

      expect(notify).not_to be_nil
      # Reaction is correlated with the event, not the command
      expect(notify.causation_id).to eq(bound.id)
      expect(notify.correlation_id).to eq(bound.correlation_id)
      # The whole chain shares the same correlation_id (the command's)
      expect(notify.correlation_id).to eq(cmd.correlation_id)
    end
  end

  describe 'consumer group lifecycle' do
    before do
      router.register(RouterTestDecider)
      router.register(RouterTestProjector)
    end

    describe '#stop_consumer_group' do
      it 'stops group and calls on_stop with class' do
        expect(store.consumer_group_active?(RouterTestDecider.group_id)).to be true

        router.stop_consumer_group(RouterTestDecider, 'maintenance')

        expect(store.consumer_group_active?(RouterTestDecider.group_id)).to be false
      end

      it 'stops group and calls on_stop with string group_id' do
        router.stop_consumer_group('router_test_decider', 'maintenance')

        expect(store.consumer_group_active?('router_test_decider')).to be false
      end

      it 'invokes on_stop callback on reactor class' do
        allow(RouterTestDecider).to receive(:on_stop)

        router.stop_consumer_group(RouterTestDecider, 'going down')

        expect(RouterTestDecider).to have_received(:on_stop).with('going down')
      end

      it 'passes nil message when none given' do
        allow(RouterTestDecider).to receive(:on_stop)

        router.stop_consumer_group(RouterTestDecider)

        expect(RouterTestDecider).to have_received(:on_stop).with(nil)
      end
    end

    describe '#reset_consumer_group' do
      it 'resets group offsets and calls on_reset with class' do
        # Append a message and drain so offsets are advanced
        store.append(
          RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
        )
        router.drain

        router.stop_consumer_group(RouterTestDecider)
        router.reset_consumer_group(RouterTestDecider)

        # Offsets should be cleared (group can re-process messages)
        row = db[:sourced_consumer_groups].where(group_id: RouterTestDecider.group_id).first
        expect(row[:discovery_position]).to eq(0)
      end

      it 'resets group with string group_id' do
        store.append(
          RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
        )
        router.drain

        router.stop_consumer_group('router_test_decider')
        router.reset_consumer_group('router_test_decider')

        row = db[:sourced_consumer_groups].where(group_id: 'router_test_decider').first
        expect(row[:discovery_position]).to eq(0)
      end

      it 'invokes on_reset callback on reactor class' do
        allow(RouterTestDecider).to receive(:on_reset)

        router.stop_consumer_group(RouterTestDecider)
        router.reset_consumer_group(RouterTestDecider)

        expect(RouterTestDecider).to have_received(:on_reset)
      end

      it "raises for an active group, without calling on_reset" do
        allow(RouterTestDecider).to receive(:on_reset)

        expect { router.reset_consumer_group(RouterTestDecider) }
          .to raise_error(Sourced::Store::InvalidConsumerGroupTransitionError, /it's active/)
        expect(RouterTestDecider).not_to have_received(:on_reset)
      end
    end

    describe '#start_consumer_group' do
      it 'starts group and calls on_start with class' do
        router.stop_consumer_group(RouterTestDecider)
        expect(store.consumer_group_active?(RouterTestDecider.group_id)).to be false

        router.start_consumer_group(RouterTestDecider)

        expect(store.consumer_group_active?(RouterTestDecider.group_id)).to be true
      end

      it 'starts group with string group_id' do
        router.stop_consumer_group('router_test_decider')

        router.start_consumer_group('router_test_decider')

        expect(store.consumer_group_active?('router_test_decider')).to be true
      end

      it 'invokes on_start callback on reactor class' do
        allow(RouterTestDecider).to receive(:on_start)

        router.stop_consumer_group(RouterTestDecider)
        router.start_consumer_group(RouterTestDecider)

        expect(RouterTestDecider).to have_received(:on_start)
      end
    end

    describe 'resolve_reactor_class' do
      it 'raises for an unregistered group_id, naming the registered reactors' do
        expect {
          router.stop_consumer_group('unknown_group')
        }.to raise_error(Sourced::Router::UnregisteredReactorError, /group_id "unknown_group" is not registered with this router \(registered: RouterTestDecider \(router_test_decider\)/)
      end

      it 'raises for an unregistered reactor class, even one whose group exists in the store' do
        store.register_consumer_group(RouterTestQueueWorker.group_id, RouterTestQueueWorker.claim_selector)

        expect {
          router.stop_consumer_group(RouterTestQueueWorker)
        }.to raise_error(Sourced::Router::UnregisteredReactorError, /RouterTestQueueWorker is not registered with this router/)
      end
    end

    describe 'no-op default callbacks' do
      it 'works fine when reactor does not override callbacks' do
        # RouterTestProjector has no custom callbacks — should not raise
        expect { router.stop_consumer_group(RouterTestProjector) }.not_to raise_error
        expect { router.reset_consumer_group(RouterTestProjector) }.not_to raise_error
        expect { router.start_consumer_group(RouterTestProjector) }.not_to raise_error
      end
    end
  end

  describe 'simple Consumer reactor (no Decider/Projector)' do
    before do
      router.register(RouterTestAuditReactor)
    end

    it 'registers and processes messages through the router' do
      reg = RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      store.append(reg)

      router.drain

      # Audit message should have been appended
      selector = Sourced::Selector[RouterTestMessages::DeviceAudited].by(:device_id).bind(device_id: 'd1')
      audits = store.read(selector).messages
      expect(audits.size).to eq(1)
      expect(audits.first).to be_a(RouterTestMessages::DeviceAudited)
      expect(audits.first.payload.event_type).to eq('router_test.device.registered')
    end

    it 'appended messages are correlated with the source message' do
      reg = RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      store.append(reg)

      router.drain

      selector = Sourced::Selector[RouterTestMessages::DeviceAudited].by(:device_id).bind(device_id: 'd1')
      audit = store.read(selector).messages.first

      expect(audit.causation_id).to eq(reg.id)
      expect(audit.correlation_id).to eq(reg.correlation_id)
    end

    it 'handles multiple messages across partitions' do
      store.append(RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor A' }))
      store.append(RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd2', name: 'Sensor B' }))

      router.drain

      d1_selector = Sourced::Selector[RouterTestMessages::DeviceAudited].by(:device_id).bind(device_id: 'd1')
      d2_selector = Sourced::Selector[RouterTestMessages::DeviceAudited].by(:device_id).bind(device_id: 'd2')

      expect(store.read(d1_selector).messages.size).to eq(1)
      expect(store.read(d2_selector).messages.size).to eq(1)
    end

    it 'has no history selector (no evolve types)' do
      expect(RouterTestAuditReactor.history_selector).to eq(Sourced::Selector::NONE)
    end

    it 'works alongside deciders and projectors' do
      router.register(RouterTestDecider)

      reg = RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'Sensor' })
      store.append(reg)

      cmd = RouterTestMessages::BindDevice.new(payload: { device_id: 'd1', asset_id: 'a1' })
      store.append(cmd)

      router.drain

      # Audit reactor sees DeviceRegistered and DeviceBound
      selector = Sourced::Selector[RouterTestMessages::DeviceAudited].by(:device_id).bind(device_id: 'd1')
      audits = store.read(selector).messages
      types = audits.map { |m| m.payload.event_type }.sort

      expect(types).to eq([
        'router_test.device.bound',
        'router_test.device.registered'
      ])
    end
  end

  describe 'history for partition keys from payload and tags' do
    def happened(note, tenant_id)
      RouterTestMessages::SomethingHappened.new(payload: { order_id: '01', note: }).with_tags(tenant_id:)
    end

    def notes(history)
      history.messages.map { |m| m.type == RouterTestMessages::OrderTouched.type ? :touched : m.payload.note }
    end

    before do
      store.append([
        happened('a', 't1'), happened('b', 't2'),
        RouterTestMessages::OrderTouched.new(payload: { order_id: '01' }),
        happened('c', 't1')
      ])
    end

    it 'reads the claimed partition: both keys must match, foreign partial-key events included' do
      RouterTestMixedKeysReactor.histories.clear
      router.register(RouterTestMixedKeysReactor)

      router.handle_next_for(RouterTestMixedKeysReactor)
      router.handle_next_for(RouterTestMixedKeysReactor)

      t1, t2 = RouterTestMixedKeysReactor.histories
      expect(notes(t1)).to eq(['a', :touched, 'c'])
      expect(notes(t2)).to eq(['b', :touched])
      expect(t1.guard).to have_attributes(class: Sourced::ConsistencyGuard, selector: an_instance_of(Sourced::Selector))
    end

    it "reads a reactor's own selector" do
      RouterTestCustomHistoryReactor.histories.clear
      router.register(RouterTestCustomHistoryReactor)

      router.handle_next_for(RouterTestCustomHistoryReactor)

      history = RouterTestCustomHistoryReactor.histories.first
      expect(notes(history)).to eq(%w[a b c])
      expect(history.guard).to be_a(Sourced::ConsistencyGuard)
    end

    it 'reads no history for an id-partitioned reactor' do
      RouterTestQueueHistoryReactor.histories.clear
      router.register(RouterTestQueueHistoryReactor)
      store.append(RouterTestMessages::OrderTouched.new(payload: { order_id: '01' }))

      expect(router.handle_next_for(RouterTestQueueHistoryReactor)).to be true
      expect(RouterTestQueueHistoryReactor.history_selector).to eq(Sourced::Selector::NONE)
      expect(RouterTestQueueHistoryReactor.histories.first.messages).to eq([])
    end
  end

  describe 'claim selectors' do
    it "defaults to the handled messages by the reactor's partition keys" do
      expect(RouterTestDecider.claim_selector)
        .to eq(Sourced::Selector[*RouterTestDecider.handled_messages].by(:device_id))
    end

    it 'defaults to partitions by message id without partition keys' do
      expect(RouterTestQueueHistoryReactor.claim_selector)
        .to eq(Sourced::Selector[*RouterTestQueueHistoryReactor.handled_messages].by_message_id)
    end

    it "claims with the reactor's own claim selector" do
      reactor = Class.new do
        extend Sourced::Consumer
        consumer_group 'router_test_narrow_claims'
        partition_by :device_id
        def self.handled_messages = [RouterTestMessages::DeviceRegistered, RouterTestMessages::DeviceRenamed]
        def self.claim_selector = Sourced::Selector[RouterTestMessages::DeviceRegistered].by(:device_id)
        def self.handle_claim(claim) = claim.messages.map { |m| [Sourced::Actions::OK, m] }
      end
      router.register(reactor)

      store.append(RouterTestMessages::DeviceRenamed.new(payload: { device_id: 'd1', name: 'B' }))
      expect(router.handle_next_for(reactor)).to be false

      store.append(RouterTestMessages::DeviceRegistered.new(payload: { device_id: 'd1', name: 'A' }))
      expect(router.handle_next_for(reactor)).to be true
    end
  end

  describe 'exclusive (delete-on-ack) reactors' do
    def append_job(queue_id, name)
      store.append(RouterTestMessages::QueueJob.new(payload: { queue_id: queue_id, name: name }))
    end

    it 'deletes processed messages on ack instead of advancing a cursor' do
      router.register(RouterTestQueueWorker)
      append_job('q1', 'a')
      append_job('q1', 'b')

      expect(router.handle_next_for(RouterTestQueueWorker)).to be true

      expect(db[:sourced_messages].where(message_type: 'router_test.queue_job').count).to eq(0)
      # offset row kept as the partition lock
      expect(db[:sourced_offsets].count).to eq(1)
    end

    it 'leaves the partition claimable for new messages after deletion' do
      router.register(RouterTestQueueWorker)
      append_job('q1', 'a')
      router.handle_next_for(RouterTestQueueWorker)

      append_job('q1', 'c')
      expect(router.handle_next_for(RouterTestQueueWorker)).to be true
      expect(db[:sourced_messages].where(message_type: 'router_test.queue_job').count).to eq(0)
    end

    it 'on partial batch failure deletes only successful messages; failed + remainder survive' do
      router.register(RouterTestQueueWorker)
      allow(RouterTestQueueWorker).to receive(:on_exception) # swallow terminal handling
      append_job('q1', 'a')
      append_job('q1', 'fail')
      append_job('q1', 'c')

      router.handle_next_for(RouterTestQueueWorker)

      remaining = store.read(Sourced::Selector[RouterTestMessages::QueueJob].by(:queue_id).bind(queue_id: 'q1')).messages
      expect(remaining.map { |m| m.payload.name }).to eq(%w[fail c])
    end

    it 'keeps messages on full failure (release), allowing retry' do
      router.register(RouterTestQueueWorker)
      allow(RouterTestQueueWorker).to receive(:on_exception)
      append_job('q1', 'fail')

      router.handle_next_for(RouterTestQueueWorker)

      remaining = store.read(Sourced::Selector[RouterTestMessages::QueueJob].by(:queue_id).bind(queue_id: 'q1')).messages
      expect(remaining.map { |m| m.payload.name }).to eq(%w[fail])
    end

    describe 'exclusive ownership validation' do
      it 'raises when an exclusive reactor overlaps an already-registered reactor' do
        router.register(RouterTestQueueObserver)
        expect { router.register(RouterTestQueueWorker) }
          .to raise_error(ArgumentError, /sole ownership.*router_test\.queue_job/m)
      end

      it 'raises when a reactor overlaps an already-registered exclusive reactor' do
        router.register(RouterTestQueueWorker)
        expect { router.register(RouterTestQueueObserver) }
          .to raise_error(ArgumentError, /sole ownership.*router_test\.queue_job/m)
      end

      it 'allows an exclusive reactor with no overlap' do
        router.register(RouterTestDecider)
        expect { router.register(RouterTestQueueWorker) }.not_to raise_error
      end
    end
  end

  # A third-party reactor (Sidereal Commander shape): plain class, no
  # `extend Sourced::Consumer`, plain-Hash signals, no partition_keys.
  describe 'duck-typed queue reactor (Sidereal Commander shape)' do
    before { FakeCommander.reset! }

    it 'registers a class that does not extend Consumer, partitioned by id' do
      router.register(FakeCommander)
      row = db[:sourced_consumer_groups].where(group_id: 'fake_commander').first
      expect(JSON.parse(row[:partition_by])).to eq(['__id'])
    end

    it 'raises when a reactor declares neither partition_by nor exclusive (never silently deletes)' do
      expect { router.register(NonExclusiveCommander) }
        .to raise_error(ArgumentError, /must declare `partition_by`/)
    end

    it 'raises for a Consumer reactor that forgot partition_by (never silently deletes)' do
      klass = Class.new do
        extend Sourced::Consumer
        consumer_group 'forgot_partition'
        def self.handled_messages = [RouterQueueMessages::DoThing]
        def self.handle_claim(_claim) = []
      end

      expect { router.register(klass) }
        .to raise_error(ArgumentError, /must declare `partition_by`/)
    end

    it 'raises for an explicitly id-partitioned reactor that is not exclusive' do
      # `partition_by :__id` id-indexes its messages, which must be sole-owned —
      # so it is only allowed for exclusive reactors, same as omitting partition_by.
      klass = Class.new do
        extend Sourced::Consumer
        consumer_group 'explicit_id_non_exclusive'
        partition_by :__id
        def self.handled_messages = [RouterQueueMessages::DoThing]
        def self.handle_claim(_claim) = []
      end

      expect { router.register(klass) }
        .to raise_error(ArgumentError, /must declare `partition_by`/)
    end

    it 'processes a command, appends a follow-up, and deletes the source; then processes the follow-up' do
      router.register(FakeCommander)
      store.append(RouterQueueMessages::DoThing.new(payload: { n: 1 }), index_by: :id)

      # 1st claim: handle DoThing, append DoNext (id-indexed), delete DoThing
      expect(router.handle_next_for(FakeCommander)).to be true
      expect(db[:sourced_messages].where(message_type: 'router_q.do_thing').count).to eq(0)
      next_pos = db[:sourced_messages].where(message_type: 'router_q.do_next').get(:position)
      expect(next_pos).not_to be_nil
      # follow-up was indexed by id (so it is claimable by the same queue reactor)
      id_links = db[:sourced_message_key_pairs]
        .join(:sourced_key_pairs, id: :key_pair_id)
        .where(Sequel[:sourced_message_key_pairs][:message_position] => next_pos,
               Sequel[:sourced_key_pairs][:name] => '__id')
        .count
      expect(id_links).to eq(1)

      # 2nd claim: handle DoNext, delete it
      expect(router.handle_next_for(FakeCommander)).to be true
      expect(db[:sourced_messages].count).to eq(0)

      expect(FakeCommander.processed).to eq([[:thing, 1], [:next, 1]])
    end

    it 'keeps the command on failure (release) for retry' do
      router.register(FakeCommander)
      store.append(RouterQueueMessages::DoThing.new(payload: { n: 99 }), index_by: :id)

      router.handle_next_for(FakeCommander) # raises internally → release + group failed (default strategy)
      expect(db[:sourced_messages].where(message_type: 'router_q.do_thing').count).to eq(1)
      expect(FakeCommander.processed).to be_empty

      # after reactivating the group, the retained message is re-claimable
      store.start_consumer_group('fake_commander')
      claim = store.claim_next('fake_commander', FakeCommander.claim_selector, worker_id: 'w2')
      expect(claim.messages.size).to eq(1)
    end
  end
end
