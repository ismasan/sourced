# frozen_string_literal: true

require 'spec_helper'
require 'sequel'
require_relative '../support/machine_helpers'

module MachineChildrenTest
  def self.message(base, name, keys, *attrs)
    base.define("machine_children_test.#{name}") { keys.each { |a| reference a, String }; attrs.each { |a| a.end_with?('_id') ? reference(a, String) : attribute(a, String) } }
  end

  ORDER = %i[order_id].freeze
  LINE = %i[order_id line_id].freeze
  PAYMENT = %i[order_id payment_id].freeze
  PARCEL = %i[order_id parcel_id].freeze

  def self.command(name, keys, *attrs) = message(Sourced::Command, name, keys, *attrs)
  def self.event(name, keys, *attrs) = message(Sourced::Event, name, keys, *attrs)

  # Order
  PlaceOrder = command(:place_order, ORDER, :currency, :total)
  OrderPlaced = event(:order_placed, ORDER, :currency, :total)
  AddLine = command(:add_line, LINE, :sku)
  CancelOrder = command(:cancel_order, ORDER)

  # Line items
  StockReserved = command(:stock_reserved, LINE)
  StockUnavailable = command(:stock_unavailable, LINE)
  PickLine = command(:pick_line, LINE)
  ReserveStock = command(:reserve_stock, LINE, :sku, :currency)
  ReleaseStock = command(:release_stock, LINE, :sku)

  # Payments
  RequestPayment = command(:request_payment, ORDER)
  TimeOutPayment = command(:time_out_payment, ORDER)
  GatewayCaptured = command(:gateway_captured, PAYMENT)
  GatewayDeclined = command(:gateway_declined, PAYMENT)
  ChargeCard = command(:charge_card, PAYMENT, :amount)

  # Parcels
  ShipParcel = command(:ship_parcel, PARCEL)
  PrintLabel = command(:print_label, PARCEL)

  # Declared starts
  StartLines = command(:start_lines, ORDER, :line_ids)
  LineRequested = event(:line_requested, LINE, :sku)
  LinesTallied = event(:lines_tallied, ORDER, :picked)

  LineState = Struct.new(:sku, :currency)

  # Unwraps through to_message, without overriding #class.
  Wrapped = Class.new(SimpleDelegator) { def to_message = __getobj__ }

  # What parents' after_sync hooks saw: [claimed message class, event classes]
  SYNCED = []
  PAYLOAD_CALLS = []

  class LineItemMachine < Sourced::Machine
    partition_by :order_id, :line_id
    Cancelled = State(:cancelled)
    stopped Cancelled

    Added = State(:added)
    Reserved = State(:reserved)
    Picked = State(:picked)
    Failed = State(:failed)

    context { LineState.new }
    evolve(Started) { |line, evt| line.sku = evt.payload.input.transform_keys(&:to_sym).fetch(:sku) }
    # The parent's fact: never wakes a line, but is in its partition reads
    evolve(OrderPlaced) { |line, evt| line.currency = evt.payload.currency }

    started Added do
      entry(ReserveStock) { |line, _evt| dispatch ReserveStock, sku: line.sku, currency: line.currency }
      command StockReserved => Reserved
      command StockUnavailable => Failed
    end

    state Reserved do
      exit(ReleaseStock) { |line, _evt| dispatch ReleaseStock, sku: line.sku }
      command PickLine => Picked
    end

    final Picked
    final Failed
  end

  class OrderMachine < Sourced::Machine
    partition_by :order_id

    Placed = State(:placed)
    LinesDone = State(:lines_done)
    LinesPartiallyFailed = State(:lines_partially_failed)
    Cancelled = State(:cancelled)

    initial do
      command PlaceOrder => Placed | OrderPlaced do |_order, cmd|
        event OrderPlaced, cmd.payload.to_h
        event Placed
      end
    end

    state Placed do
      command AddLine, starts: LineItemMachine

      children_done LineItemMachine => LinesDone | LinesPartiallyFailed | LinesTallied do |_order|
        picked = machine.children(LineItemMachine).count { |line| line.state == LineItemMachine::Picked }
        event LinesTallied, picked: picked.to_s
        event(picked == machine.children(LineItemMachine).size ? LinesDone : LinesPartiallyFailed)
      end

      command CancelOrder => Cancelled
    end

    final LinesDone
    final LinesPartiallyFailed
    final(Cancelled) { stops LineItemMachine }

    after_sync { |messages:, events:, **| SYNCED << [messages.first.class, events.map(&:class)] }
  end

  PaymentState = Struct.new(:amount)

  class PaymentMachine < Sourced::Machine
    partition_by :order_id, :payment_id
    Voided = State(:voided)
    stopped Voided

    Requested = State(:requested)
    Captured = State(:captured)
    Declined = State(:declined)

    context { PaymentState.new }
    evolve(OrderPlaced) { |pay, evt| pay.amount = evt.payload.total }

    started Requested do
      entry(ChargeCard) { |pay, _evt| dispatch ChargeCard, amount: pay.amount }
      command GatewayCaptured => Captured
      command GatewayDeclined => Declined
    end

    final Captured
    final Declined
  end

  class BillingMachine < Sourced::Machine
    partition_by :order_id

    Placed = State(:placed)
    AwaitingPayment = State(:awaiting_payment)
    Paid = State(:paid)
    PaymentFailed = State(:payment_failed)
    TimedOut = State(:timed_out)

    context { PaymentState.new }
    evolve(OrderPlaced) { |order, evt| order.amount = evt.payload.total }

    initial do
      command PlaceOrder => Placed | OrderPlaced do |_order, cmd|
        event OrderPlaced, cmd.payload.to_h
        event Placed
      end
    end

    state Placed do
      command RequestPayment => AwaitingPayment
    end

    state AwaitingPayment do
      start PaymentMachine do
        payload do |order, state|
          PAYLOAD_CALLS << [order.amount, state]
          { payment_id: SecureRandom.uuid, amount: order.amount, entered_by: state.id }
        end
        on_done PaymentMachine::Captured => Paid
        on_done PaymentMachine::Declined => PaymentFailed
      end
      command TimeOutPayment => TimedOut
    end

    state PaymentFailed do
      command RequestPayment => AwaitingPayment
    end

    state TimedOut
    final Paid

    after_sync { |messages:, events:, **| SYNCED << [messages.first.class, events.map(&:class)] }
  end

  # A parcel starts in a compound state: Preparing, entered at Packing.
  class ParcelMachine < Sourced::Machine
    partition_by :order_id, :parcel_id

    class PreparingMachine < Sourced::Machine::Part
      part_of ParcelMachine

      Pack = Command(:pack)

      Packing = State(:packing)
      Packed = State(:packed)

      started Packing do
        entry(PrintLabel) { |_parcel, _evt| dispatch PrintLabel }
        command Pack => Packed
      end

      final Packed
    end

    stopped :cancelled

    Shipped = State(:shipped)

    started(PreparingMachine) { on_final PreparingMachine::Packed => Shipped }
    final Shipped
  end

  class ShippingMachine < Sourced::Machine
    partition_by :order_id

    Shipped = State(:shipped)

    initial do
      command ShipParcel, starts: ParcelMachine
      children_done ParcelMachine => Shipped
    end

    final Shipped
  end

  OpenBackup = command(:open_backup, ORDER)
  CloseBackup = command(:close_backup, ORDER)

  # One part, whose state starts a payment, mounted twice: a primary
  # provider, and a backup one opened and closed on its own.
  class ProvidersMachine < Sourced::Machine
    partition_by :order_id

    Placed = State(:placed)

    class ProviderMachine < Sourced::Machine::Part
      part_of ProvidersMachine

      Charge = Command(:charge)

      initial { command Charge => :charging }
      state :charging do
        start PaymentMachine do
          payload { |_order, state| { payment_id: "pay-#{state.transition.target}" } }
          on_done PaymentMachine::Captured => :paid
          on_done PaymentMachine::Declined => :declined
        end
      end
      final :paid
      final :declined
    end

    initial do
      command PlaceOrder => Placed | OrderPlaced do |_order, cmd|
        event OrderPlaced, cmd.payload.to_h
        event Placed
      end
    end

    state Placed do
      region :primary, ProviderMachine
      region :backup do
        initial { command OpenBackup => :open }
        state :open do
          region :provider, ProviderMachine
          command CloseBackup => :closed
        end
        state :closed
      end
    end
  end

  ACCOUNT = %i[account_id].freeze
  SESSION = %i[account_id session_id].freeze

  OpenAccount = command(:open_account, ACCOUNT)
  SuspendAccount = command(:suspend_account, ACCOUNT)
  EndSession = command(:end_session, SESSION)

  class SessionMachine < Sourced::Machine
    partition_by :account_id, :session_id

    stopped :revoked
    started(:active) { command EndSession => :ended }
    final :ended
  end

  # Its part starts sessions; it stops them.
  class AccountMachine < Sourced::Machine
    partition_by :account_id

    class ActiveMachine < Sourced::Machine::Part
      part_of AccountMachine

      LogIn = Command(:log_in) { reference :session_id, String }
      Invite = Command(:invite) { attribute :session_ids, String }

      started :open do
        command LogIn, starts: SessionMachine
        command(Invite, starts: SessionMachine) do |_account, cmd|
          cmd.payload.session_ids.split(',').each { |id| start SessionMachine, session_id: id }
        end
        children_done SessionMachine => :idle
      end
      final :idle
    end

    Suspended = State(:suspended)

    initial { command OpenAccount => ActiveMachine }
    state ActiveMachine do
      on_final ActiveMachine::Idle => :closed
      command SuspendAccount => Suspended
    end
    final :closed
    final(Suspended) { stops SessionMachine }
  end

  RSpec.describe 'Sourced::Machine children' do
    include Sourced::Testing::RSpec
    include MachineHelpers

    let(:store) { Sourced::Store.new(Sequel.sqlite).tap(&:install!) }

    def run(router, *messages)
      store.append(messages)
      router.drain
    end

    def log = store.read_all(limit: 200).messages
    def transitions(machine) = log.select { |m| Sourced::Machine::State === m && machine.transition_classes.include?(m.class) }

    def moves(machine) = transitions(machine).map do |m|
      m.transition.to_h
    end

    before { SYNCED.clear }

    describe 'Stop, Started and Finished' do
      let(:keys) { { order_id: 'o1', line_id: 'l1' } }

      it 'are generated per machine, keyed by its partition keys' do
        expect(LineItemMachine::Stop.type).to eq('machine_children_test.line_item_machine.machine.stop')
        expect(LineItemMachine::Stop.payload_attribute_names).to eq(%i[order_id line_id])
        expect(LineItemMachine.handled_commands).to include(LineItemMachine::Stop)

        expect(LineItemMachine::Started.type).to eq('machine_children_test.line_item_machine.machine.started')
        expect(LineItemMachine::Started.payload_attribute_names).to include(:order_id, :line_id, :input, :parent_state)
        expect(LineItemMachine::Finished.type).to eq('machine_children_test.line_item_machine.machine.finished')
        expect(LineItemMachine::Finished.payload_attribute_names).to eq(%i[order_id line_id final])
      end

      it 'accepts Stop once started, until final, and exits as usual' do
        stop = LineItemMachine::Stop.new(payload: keys)
        line = LineItemMachine.new(keys)
        expect(line.handles_command?(stop)).to be(false)
        expect(line.available_commands).not_to include(LineItemMachine::Stop)

        line.evolve([started(LineItemMachine, to: 'added', **keys, input: { sku: 'A1' })])
        expect(line.handles_command?(stop)).to be(true)
        expect(line.available_commands).to include(LineItemMachine::Stop)

        transitioned, finished, *rest = line.decide(stop)
        expect(rest).to be_empty
        expected = moved(LineItemMachine, 'stop', from: 'added', to: 'cancelled', exited: ['added'], **keys)
        expect([transitioned.payload, transitioned.transition]).to eq([expected.payload, expected.transition])
        expect(finished.payload.to_h).to eq(**keys, final: 'cancelled')
        expect(line.handles_command?(stop)).to be(false)
        expect(line.available_commands).to be_empty
      end
    end

    describe 'starting from handlers' do
      let(:router) { Sourced::Router.new(store:, reactors: [OrderMachine, LineItemMachine]).setup! }

      def place_and_add_lines
        run(router, PlaceOrder.new(payload: { order_id: 'o1', currency: 'EUR', total: '100' }))
        run(router,
            AddLine.new(payload: { order_id: 'o1', line_id: 'l1', sku: 'A1' }),
            AddLine.new(payload: { order_id: 'o1', line_id: 'l2', sku: 'B2' }))
      end

      def line(command, line_id) = command.new(payload: { order_id: 'o1', line_id: })
      def order = OrderMachine.load(store:, order_id: 'o1')
      def lines = order.children[LineItemMachine].to_h { |ref| [ref.keys[:line_id], ref.state] }

      it 'starts children as data, tracked by the parent' do
        with_reactor(OrderMachine, order_id: 'o1')
          .given(moved(OrderMachine, 'machine_children_test.place_order', from: 'initial', to: 'placed',
                                                                          order_id: 'o1'))
          .when(AddLine, order_id: 'o1', line_id: 'l1', sku: 'A1')
          .then(started(LineItemMachine, to: 'added', order_id: 'o1', line_id: 'l1', input: { sku: 'A1' }))
      end

      it 'runs each child in its own partition, evolving the parent facts it needs' do
        place_and_add_lines

        reserves = log.grep(ReserveStock)
        expect(reserves.map { |m| [m.payload.line_id, m.payload.sku, m.payload.currency] })
          .to contain_exactly(%w[l1 A1 EUR], %w[l2 B2 EUR])
        expect(lines).to eq('l1' => LineItemMachine::Added, 'l2' => LineItemMachine::Added)
      end

      it 'joins when every child is final' do
        place_and_add_lines
        run(router, line(StockReserved, 'l1'), line(StockReserved, 'l2'), line(PickLine, 'l1'))
        expect(order.value).to eq(OrderMachine::Placed)

        run(router, line(PickLine, 'l2'))
        expect(order.value).to eq(OrderMachine::LinesDone)
        expect(lines).to eq('l1' => LineItemMachine::Picked, 'l2' => LineItemMachine::Picked)
        expect(moves(OrderMachine).last)
          .to eq(trigger: 'children_done MachineChildrenTest::LineItemMachine', source: 'placed', target: 'lines_done', exited: ['placed'],
                 entered: ['lines_done'])
        expect(log.grep(LineItemMachine::Finished).map { |m| [m.payload.line_id, m.payload.final] })
          .to contain_exactly(%w[l1 picked], %w[l2 picked])
        expect(log.grep(LinesTallied).map { |m| m.payload.picked }).to eq(['2'])
      end

      it "hands a join completed by a child's finish to after_sync" do
        place_and_add_lines
        run(router, line(StockReserved, 'l1'), line(StockReserved, 'l2'), line(PickLine, 'l1'), line(PickLine, 'l2'))

        expect(SYNCED).to include([LineItemMachine::Finished, [LinesTallied, OrderMachine::LinesDone]])
        expect(SYNCED).to include([AddLine, [LineItemMachine::Started]])
      end

      it 'decides the join from the children it ended with' do
        place_and_add_lines
        run(router, line(StockReserved, 'l1'), line(PickLine, 'l1'), line(StockUnavailable, 'l2'))

        expect(order.value).to eq(OrderMachine::LinesPartiallyFailed)
      end

      it 'sends Stop to the live children when it enters a state that stops them' do
        place_and_add_lines
        run(router, line(StockReserved, 'l1'), line(StockUnavailable, 'l2'))
        run(router, CancelOrder.new(payload: { order_id: 'o1' }))

        expect(log.grep(LineItemMachine::Stop).map { |m| m.payload.line_id }).to eq(['l1'])
        expect(lines).to eq('l1' => LineItemMachine::Cancelled, 'l2' => LineItemMachine::Failed)
        expect(log.grep(ReleaseStock).map { |m| m.payload.line_id }).to eq(['l1'])
        expect(order.value).to eq(OrderMachine::Cancelled)
      end

      it 'replays wrapped messages: state events, Started and Finished tracked, Stop recognised' do
        place_and_add_lines
        run(router, line(StockReserved, 'l1'), line(PickLine, 'l1'))
        wrap = ->(messages) { messages.map { |m| Wrapped.new(m.to_message) } }
        expect(wrap.(log).first.class).to be(Wrapped)

        order = OrderMachine.new(order_id: 'o1')
        order.evolve(wrap.(log.select { |m| OrderMachine.history_selector.types.include?(m.to_message.class) }))
        expect(order.machine.value).to eq(OrderMachine::Placed)
        expect(order.machine.children(LineItemMachine).to_h { |ref| [ref.keys[:line_id], [ref.state, ref.final?]] })
          .to eq('l1' => [LineItemMachine::Picked, true], 'l2' => [LineItemMachine::Added, false])

        l2 = LineItemMachine.new(order_id: 'o1', line_id: 'l2')
        l2.evolve(wrap.(log.select { |m| m.payload.to_h[:line_id] == 'l2' && LineItemMachine.history_selector.types.include?(m.to_message.class) }))
        expect(l2.machine.value).to eq(LineItemMachine::Added)
        stop = Wrapped.new(LineItemMachine::Stop.new(payload: { order_id: 'o1', line_id: 'l2' }))
        expect(l2.handles_command?(stop)).to be(true)
        expect(l2.decide(stop).map(&:class)).to eq([LineItemMachine::Cancelled, LineItemMachine::Finished])
      end

      it 'never wakes a child for a parent fact' do
        place_and_add_lines
        claims = []
        allow(LineItemMachine).to receive(:handle_claim).and_wrap_original do |original, claim, **kw|
          claims.concat(claim.messages.map(&:class))
          original.call(claim, **kw)
        end

        run(router, CancelOrder.new(payload: { order_id: 'o1' }))
        expect(claims).to eq([LineItemMachine::Stop, LineItemMachine::Stop,
                              LineItemMachine::Cancelled, LineItemMachine::Cancelled])
      end
    end

    describe 'invoking' do
      let(:router) { Sourced::Router.new(store:, reactors: [BillingMachine, PaymentMachine]).setup! }

      def billing = BillingMachine.load(store:, order_id: 'o1')
      def payment_ids = billing.children[PaymentMachine].map { |ref| ref.keys[:payment_id] }
      def gateway(command, payment_id) = command.new(payload: { order_id: 'o1', payment_id: })

      before do
        PAYLOAD_CALLS.clear
        run(router, PlaceOrder.new(payload: { order_id: 'o1', currency: 'EUR', total: '100' }))
        run(router, RequestPayment.new(payload: { order_id: 'o1' }))
      end

      it 'builds the payload from the context and the event that entered the state' do
        awaiting = transitions(BillingMachine).find { |m| m.transition.target == 'awaiting_payment' }
        (amount, state), *others = PAYLOAD_CALLS
        expect(others).to be_empty
        expect(amount).to eq('100')
        expect(state).to be_instance_of(BillingMachine::AwaitingPayment)
        expect(state.id).to eq(awaiting.id)

        started = log.grep(PaymentMachine::Started).first
        expect(started.payload.input.transform_keys(&:to_sym)).to eq(amount: '100', entered_by: awaiting.id)
      end

      it 'records a non-deterministic payload once, in Started' do
        payment_id = log.grep(PaymentMachine::Started).first.payload.payment_id
        run(router, TimeOutPayment.new(payload: { order_id: 'o1' }))

        expect(PAYLOAD_CALLS.size).to eq(1)
        expect(payment_ids).to eq([payment_id])
        expect(log.grep(PaymentMachine::Started).size).to eq(1)
      end

      it 'starts the child in the decision that enters the state' do
        awaiting = transitions(BillingMachine).find { |m| m.transition.target == 'awaiting_payment' }
        started, *others = log.grep(PaymentMachine::Started)
        expect(others).to be_empty
        expect(started.causation_id).to eq(awaiting.causation_id)
        expect(started.transition.to_h).to include(trigger: 'start', target: 'requested', entered: ['requested'])
        expect(payment_ids.size).to eq(1)
        expect(log.grep(ChargeCard).map { |m| m.payload.amount }).to eq(['100'])
      end

      it "maps the child's final state onto ours" do
        run(router, gateway(GatewayCaptured, payment_ids.first))

        expect(billing.value).to eq(BillingMachine::Paid)
        expect(billing.children[PaymentMachine].map(&:state)).to eq([PaymentMachine::Captured])
        expect(moves(BillingMachine).last)
          .to eq(trigger: PaymentMachine::Finished.type, source: 'awaiting_payment', target: 'paid', exited: ['awaiting_payment'],
                 entered: ['paid'])
      end

      it "hands on_done mappings and states' children to after_sync" do
        run(router, gateway(GatewayCaptured, payment_ids.first))

        expect(SYNCED).to include([RequestPayment, [BillingMachine::AwaitingPayment, PaymentMachine::Started]])
        expect(SYNCED).to include([PaymentMachine::Finished, [BillingMachine::Paid]])
        expect(SYNCED.select { |source, _| source == PaymentMachine::Started }).to eq([[PaymentMachine::Started, []]])
      end

      it 'stops the child when the state is left, and ignores its late results' do
        payment_id = payment_ids.first
        run(router, TimeOutPayment.new(payload: { order_id: 'o1' }))

        expect(billing.value).to eq(BillingMachine::TimedOut)
        expect(billing.children[PaymentMachine].map(&:state)).to eq([PaymentMachine::Voided])

        run(router, gateway(GatewayCaptured, payment_id))
        expect(moves(PaymentMachine).map { |m| m[:target] }).to eq(['voided'])
        expect(billing.value).to eq(BillingMachine::TimedOut)
      end

      it 'starts a fresh child on re-entry, and only maps the current one' do
        first = payment_ids.first
        run(router, gateway(GatewayDeclined, first))
        expect(billing.value).to eq(BillingMachine::PaymentFailed)

        run(router, RequestPayment.new(payload: { order_id: 'o1' }))
        expect(billing.value).to eq(BillingMachine::AwaitingPayment)
        expect(payment_ids.size).to eq(2)
        expect(payment_ids.last).not_to eq(first)

        run(router, gateway(GatewayCaptured, payment_ids.last))
        expect(billing.value).to eq(BillingMachine::Paid)
      end
    end

    describe 'a part whose state starts a child, mounted twice' do
      let(:router) { Sourced::Router.new(store:, reactors: [ProvidersMachine, PaymentMachine]).setup! }
      let(:provider) { ProvidersMachine::ProviderMachine }
      let(:primary) { 'placed.primary.charging' }
      let(:backup) { 'placed.backup.open.provider.charging' }

      def providers = ProvidersMachine.load(store:, order_id: 'o1')
      def payments = providers.children[PaymentMachine].to_h { |ref| [ref.at, ref.state] }
      def gateway(command, at) = command.new(payload: { order_id: 'o1', payment_id: "pay-#{at}" })

      before do
        run(router, PlaceOrder.new(payload: { order_id: 'o1', currency: 'EUR', total: '100' }))
        run(router, OpenBackup.new(payload: { order_id: 'o1' }))
        run(router, provider::Charge.new(payload: { order_id: 'o1' }))
      end

      it 'starts a child per placement, each in its own partition, naming the placement in Started' do
        expect(log.grep(PaymentMachine::Started).map { |m| [m.payload.parent_state, m.payload.payment_id] })
          .to eq([[primary, "pay-#{primary}"], [backup, "pay-#{backup}"]])
        expect(log.grep(ChargeCard).map { |m| m.payload.payment_id }).to contain_exactly("pay-#{primary}", "pay-#{backup}")
        expect(payments).to eq(primary => PaymentMachine::Requested, backup => PaymentMachine::Requested)
      end

      it "maps a child's finish onto its own placement only" do
        run(router, gateway(GatewayCaptured, backup))

        expect(providers.value).to eq(
          ProvidersMachine::Placed => {
            primary: provider::Charging, backup: { ProvidersMachine::Open => { provider: provider::Paid } }
          }
        )
        expect(moves(ProvidersMachine).last)
          .to eq(trigger: PaymentMachine::Finished.type, source: backup, target: 'placed.backup.open.provider.paid',
                 exited: [backup], entered: ['placed.backup.open.provider.paid'])

        run(router, gateway(GatewayDeclined, primary))
        expect(providers.value[ProvidersMachine::Placed][:primary]).to eq(provider::Declined)
        expect(payments).to eq(primary => PaymentMachine::Declined, backup => PaymentMachine::Captured)
      end

      it 'stops only the child of the placement it leaves' do
        run(router, CloseBackup.new(payload: { order_id: 'o1' }))

        expect(log.grep(PaymentMachine::Stop).map { |m| m.payload.payment_id }).to eq(["pay-#{backup}"])
        expect(payments).to eq(primary => PaymentMachine::Requested, backup => PaymentMachine::Voided)

        run(router, gateway(GatewayCaptured, primary))
        expect(providers.value[ProvidersMachine::Placed][:primary]).to eq(provider::Paid)
      end

      it 'decides a child finishing for its placement alone' do
        started = lambda do |at|
          started(PaymentMachine, to: 'requested', order_id: 'o1', payment_id: "pay-#{at}", parent_state: at)
        end

        with_reactor(ProvidersMachine, order_id: 'o1')
          .given(moved(ProvidersMachine, PlaceOrder.type, from: 'initial', to: 'placed', order_id: 'o1'))
          .given(moved(ProvidersMachine, OpenBackup.type, from: 'placed.backup.initial', to: 'placed.backup.open', order_id: 'o1'))
          .given(moved(ProvidersMachine, provider::Charge.type, from: 'placed.primary.initial', to: primary, order_id: 'o1'))
          .given(started.(primary))
          .given(moved(ProvidersMachine, provider::Charge.type, from: 'placed.backup.open.provider.initial', to: backup, order_id: 'o1'))
          .given(started.(backup))
          .when(PaymentMachine::Finished, order_id: 'o1', payment_id: "pay-#{primary}", final: 'captured')
          .then(moved(ProvidersMachine, PaymentMachine::Finished.type, from: primary, to: 'placed.primary.paid', exited: [primary],
                                                                       order_id: 'o1'))
      end

      it "rebuilds each placement's children on load, and lists one child spec per placement" do
        instance, = Sourced.load(ProvidersMachine, store:, order_id: 'o1')

        expect(instance.machine.children(PaymentMachine).map { |ref| [ref.at, ref.keys] })
          .to eq([[primary, { payment_id: "pay-#{primary}" }], [backup, { payment_id: "pay-#{backup}" }]])
        expect(instance.machine.children(PaymentMachine).map(&:entry_id))
          .to eq(transitions(ProvidersMachine).select { |m| m.transition.target.end_with?('charging') }.map(&:id))

        children = instance.to_h[:children]
        expect(children.map { |c| [c[:kind], c[:state], c[:status][:instances].map { |i| i[:keys]['payment_id'] }] })
          .to eq([['invoke', primary, ["pay-#{primary}"]], ['invoke', backup, ["pay-#{backup}"]]])
      end
    end

    describe "children started by a part's handlers" do
      let(:router) { Sourced::Router.new(store:, reactors: [AccountMachine, SessionMachine]).setup! }
      let(:access) { AccountMachine::ActiveMachine }
      let(:keys) { { account_id: 'a1' } }

      def account = AccountMachine.load(store:, **keys)
      def sessions = account.children[SessionMachine].to_h { |ref| [ref.keys[:session_id], ref.state] }
      def session(command, session_id) = command.new(payload: { **keys, session_id: })

      before do
        run(router, OpenAccount.new(payload: keys))
        run(router, access::LogIn.new(payload: { **keys, session_id: 's1' }))
        run(router, access::Invite.new(payload: { **keys, session_ids: 's2,s3' }))
      end

      it "are the owner's children" do
        expect(AccountMachine.tree.children).to eq([SessionMachine])
        expect(AccountMachine.tree.spawned(SessionMachine).stop_on.map(&:path)).to eq(['suspended'])
        expect(AccountMachine.history_selector.types).to include(SessionMachine::Started, SessionMachine::Finished)
        expect(Sourced::ReactorDefaults.expand(AccountMachine)).to eq([AccountMachine, SessionMachine])
      end

      it 'start with and without a block, each in its own partition' do
        expect(log.grep(SessionMachine::Started).map { |m| [m.payload.session_id, m.payload.parent_state] })
          .to eq([['s1', nil], ['s2', nil], ['s3', nil]])
        expect(SessionMachine.load(store:, **keys, session_id: 's2').value).to eq(SessionMachine::Active)
        expect(sessions).to eq('s1' => SessionMachine::Active, 's2' => SessionMachine::Active, 's3' => SessionMachine::Active)
      end

      it "join through the part's children_done, and on to the owner's on_final" do
        run(router, session(EndSession, 's1'), session(EndSession, 's2'))
        expect(account.value).to eq(access::State => access::Open)

        run(router, session(EndSession, 's3'))
        expect(account.value).to eq(AccountMachine::Closed)
        expect(moves(AccountMachine).last(2).map { |m| m.slice(:trigger, :target) })
          .to eq([{ trigger: 'children_done MachineChildrenTest::SessionMachine', target: 'active.idle' },
                  { trigger: 'on_final', target: 'closed' }])
      end

      it "are stopped by the owner's state" do
        run(router, session(EndSession, 's1'))
        run(router, SuspendAccount.new(payload: keys))

        expect(log.grep(SessionMachine::Stop).map { |m| m.payload.session_id }).to eq(%w[s2 s3])
        expect(sessions).to eq('s1' => SessionMachine::Ended, 's2' => SessionMachine::Revoked, 's3' => SessionMachine::Revoked)
        expect(account.value).to eq(AccountMachine::Suspended)
      end

      it 'are rebuilt on load' do
        instance, = Sourced.load(AccountMachine, store:, **keys)

        expect(instance.machine.children(SessionMachine).map(&:keys)).to eq([{ session_id: 's1' }, { session_id: 's2' }, { session_id: 's3' }])
        expect(instance.machine.children(SessionMachine).map(&:at)).to eq([nil, nil, nil])
      end

      it "join through the owner's children_done" do
        owner = Class.new(Sourced::Machine) do
          partition_by :account_id
          consumer_group 'parts_children_owner'
        end
        part = Class.new(Sourced::Machine::Part) do
          part_of owner, prefix: 'active'
          log_in = const_set(:LogIn, Command(:log_in) { reference :session_id, String })
          started(:open) { command log_in, starts: MachineChildrenTest::SessionMachine }
        end
        owner.initial { command MachineChildrenTest::OpenAccount => part }
        owner.state(part) { children_done MachineChildrenTest::SessionMachine => :closed }
        owner.final :closed

        instance = owner.new(keys)
        instance.evolve(instance.decide(OpenAccount.new(payload: keys)))
        instance.evolve(instance.decide(part::LogIn.new(payload: { **keys, session_id: 's1' })))
        expect(instance.machine.children(SessionMachine).map(&:keys)).to eq([{ session_id: 's1' }])

        instance.evolve([SessionMachine::Finished.new(payload: { **keys, session_id: 's1', final: 'ended' })])
        closed = instance.__decide_eventless
        expect(closed.map { |evt| evt.transition.target }).to eq(['closed'])
      end
    end

    describe 'a child starting in a compound state' do
      let(:router) { Sourced::Router.new(store:, reactors: [ShippingMachine, ParcelMachine]).setup! }
      let(:keys) { { order_id: 'o1', parcel_id: 'p1' } }

      def parcel = ParcelMachine.load(store:, **keys)
      def shipping = ShippingMachine.load(store:, order_id: 'o1')

      def started(**keys)
        ParcelMachine::Started.new(
          payload: { **keys, input: {} },
          metadata: Sourced::Machine::Transitional.metadata(trigger: 'start', source: 'initial', target: 'preparing',
                                                            exited: [], entered: %w[preparing preparing.packing])
        )
      end

      it 'is started into its start and the nested start below it' do
        with_reactor(ShippingMachine, order_id: 'o1')
          .when(ShipParcel, **keys)
          .then(started(**keys))
      end

      it 'runs the nested entry actions, and finishes through on_final' do
        run(router, ShipParcel.new(payload: keys))

        expect(parcel.value).to eq(ParcelMachine::PreparingMachine::State => ParcelMachine::PreparingMachine::Packing)
        expect(log.grep(PrintLabel).map { |m| m.payload.to_h }).to eq([keys])
        expect(shipping.children[ParcelMachine].map(&:state)).to eq([ParcelMachine::PreparingMachine::State])

        run(router, ParcelMachine::PreparingMachine::Pack.new(payload: keys))

        expect(parcel.value).to eq(ParcelMachine::Shipped)
        expect(moves(ParcelMachine)).to eq([
                                             { trigger: 'machine_children_test.parcel_machine.preparing.pack', source: 'preparing.packing', target: 'preparing.packed',
                                               exited: ['preparing.packing'], entered: ['preparing.packed'] },
                                             { trigger: 'on_final', source: 'preparing.packed', target: 'shipped',
                                               exited: %w[preparing.packed preparing], entered: ['shipped'] }
                                           ])
        expect(shipping.children[ParcelMachine].map(&:state)).to eq([ParcelMachine::Shipped])
        expect(shipping.value).to eq(ShippingMachine::Shipped)
      end

      it 'is stopped from inside the nested start, exiting both levels' do
        parcel = ParcelMachine.new(keys)
        parcel.evolve([started(**keys)])

        transitioned, finished = parcel.decide(ParcelMachine::Stop.new(payload: keys))
        expect(transitioned.transition.to_h).to eq(
          trigger: 'stop', source: 'preparing', target: 'cancelled',
          exited: %w[preparing.packing preparing], entered: ['cancelled']
        )
        expect(finished.payload.final).to eq('cancelled')
      end
    end

    describe 'declared starts' do
      def machine(*keys, &block)
        klass = Class.new(Sourced::Machine)
        stub_const("MachineChildrenTest::Starts#{klass.object_id}", klass)
        klass.partition_by(*(keys.empty? ? %i[order_id] : keys))
        klass.class_eval(&block)
        klass
      end

      # A child keyed by the parent's keys alone.
      let(:audit) do
        machine do
          started :auditing
          stopped :dropped
        end
      end

      def lines(*ids) = StartLines.new(payload: { order_id: 'o1', line_ids: ids.join(',') })
      def started_lines(events) = events.grep(LineItemMachine::Started).map { |evt| evt.payload.line_id }

      def parent_with(starts)
        machine do
          initial do
            command(StartLines => :placed, starts:) do |_order, cmd|
              cmd.payload.line_ids.split(',').each { |id| start LineItemMachine, line_id: id, sku: id }
              event :placed
            end
          end
          final :placed
        end
      end

      describe 'Machine.|' do
        it 'builds a union of machines, nil last' do
          expect((LineItemMachine | PaymentMachine).members).to eq([LineItemMachine, PaymentMachine])
          expect((LineItemMachine | nil).members).to eq([LineItemMachine, nil])
          expect((LineItemMachine | PaymentMachine | nil | LineItemMachine).members).to eq([LineItemMachine, PaymentMachine, nil])
          expect(LineItemMachine | PaymentMachine).to be_a(Sourced::Machine::Starts)
        end

        it 'refuses states and other values, naming both operands' do
          expect { LineItemMachine | OrderMachine::Placed }
            .to raise_error(Sourced::Machine::DefinitionError, /LineItemMachine \| .*OrderMachine::Placed: a union of machines/)
          expect { LineItemMachine | 'x' }.to raise_error(Sourced::Machine::DefinitionError, /a union of machines/)
          expect { OrderMachine::Placed | LineItemMachine }
            .to raise_error(Sourced::Machine::DefinitionError, /OrderMachine::Placed \| .*LineItemMachine: .*LineItemMachine is a machine/)
          expect { OrderMachine::Placed | 'x' }.to raise_error(NoMethodError, /to_state_handle/)
        end

        it 'is for machines that can be children' do
          expect { machine { initial { command(StartLines, starts: OrderMachine) { nil } } } }
            .to raise_error(Sourced::Machine::DefinitionError, /OrderMachine has no start state/)
          expect { machine { initial { command(StartLines, starts: [LineItemMachine]) { nil } } } }
            .to raise_error(Sourced::Machine::DefinitionError, /starts: takes a machine or a union of them/)
        end
      end

      describe 'without a block' do
        it "starts one child, keyed by the message's payload, the rest its input" do
          parent = machine { initial { command AddLine, starts: LineItemMachine } }

          started, *rest = parent.new(order_id: 'o1').decide(AddLine.new(payload: { order_id: 'o1', line_id: 'l1', sku: 'A1' }))
          expect(rest).to be_empty
          expect(started).to be_a(LineItemMachine::Started)
          expect(started.payload.to_h).to include(order_id: 'o1', line_id: 'l1', input: { sku: 'A1' })
        end

        it 'requires the message to declare the keys the child has beyond ours' do
          expect { machine { initial { command PlaceOrder, starts: LineItemMachine } }.validate! }
            .to raise_error(Sourced::Machine::DefinitionError,
                            /command .*PlaceOrder starts .*LineItemMachine without a block, so it must declare .*line_id/)
        end

        it 'needs a block to start one of several, or none' do
          expect { machine { initial { command AddLine, starts: LineItemMachine | ParcelMachine } } }
            .to raise_error(Sourced::Machine::DefinitionError, /needs a block: nothing chooses which to start/)
          expect { machine { initial { command AddLine, starts: LineItemMachine | nil } } }
            .to raise_error(Sourced::Machine::DefinitionError, /needs a block: nothing decides whether to start one/)
        end
      end

      describe 'with a block' do
        it 'starts: A must start at least one A' do
          parent = parent_with(LineItemMachine)

          expect(started_lines(parent.new(order_id: 'o1').decide(lines('l1', 'l2')))).to eq(%w[l1 l2])
          expect { parent.new(order_id: 'o1').decide(lines) }
            .to raise_error(Sourced::Machine::StartError, /StartLines must start .*LineItemMachine/)
        end

        it 'starts: A | B must start at least one of them, any number' do
          parent = parent_with(LineItemMachine | ParcelMachine)

          expect(started_lines(parent.new(order_id: 'o1').decide(lines('l1', 'l2', 'l3')))).to eq(%w[l1 l2 l3])
          expect { parent.new(order_id: 'o1').decide(lines) }
            .to raise_error(Sourced::Machine::StartError, /must start one of .*LineItemMachine \| .*ParcelMachine/)
        end

        it 'starts: A | nil may start any number' do
          parent = parent_with(LineItemMachine | nil)

          expect(started_lines(parent.new(order_id: 'o1').decide(lines('l1', 'l2')))).to eq(%w[l1 l2])
          placed, *rest = parent.new(order_id: 'o1').decide(lines)
          expect(rest).to be_empty
          expect(placed.transition.target).to eq('placed')
        end

        it 'refuses to start a machine starts: does not declare' do
          parent = machine do
            initial do
              command(StartLines, starts: LineItemMachine) { |_order, _cmd| start PaymentMachine, payment_id: 'p1' }
            end
          end

          expect { parent.new(order_id: 'o1').decide(lines) }
            .to raise_error(Sourced::Machine::StartError, /StartLines starts .*PaymentMachine, which its starts: doesn't declare/)
        end
      end

      it 'starts only from handlers' do
        parent = parent_with(LineItemMachine)
        expect { parent.new(order_id: 'o1').send(:start, LineItemMachine, line_id: 'l1') }
          .to raise_error(Sourced::Machine::Error, /start is for command, on and children_done handlers/)
      end

      it 'starts from on handlers' do
        parent = machine do
          initial { on LineRequested => :requested, starts: LineItemMachine }
          state :requested
        end

        started, moved = parent.new(order_id: 'o1').__decide_on(LineRequested.new(payload: { order_id: 'o1', line_id: 'l1', sku: 'A1' }))
        expect(moved.transition.target).to eq('requested')
        expect(started.payload.to_h).to include(line_id: 'l1', input: { sku: 'A1' })
      end

      describe 'from children_done' do
        let(:keys) { { order_id: 'o1', parcel_id: 'p1' } }

        def parcel_done(parent)
          instance = parent.new(order_id: 'o1')
          instance.evolve([
            ParcelMachine::Started.new(
              payload: keys,
              metadata: Sourced::Machine::Transitional.metadata(trigger: 'start', source: 'initial', target: 'preparing',
                                                                exited: [], entered: %w[preparing preparing.packing])
            ),
            ParcelMachine::Finished.new(payload: { **keys, final: 'shipped' })
          ])
          instance.__decide_eventless
        end

        it 'starts with a block' do
          parent = machine do
            initial do
              command ShipParcel, starts: ParcelMachine
              children_done(ParcelMachine => :shipped, starts: LineItemMachine) { |_order| start LineItemMachine, line_id: 'returns'; event :shipped }
            end
            final :shipped
          end

          started, moved = parcel_done(parent)
          expect(started.payload.line_id).to eq('returns')
          expect(moved.transition.target).to eq('shipped')
        end

        it 'starts without a block a child keyed by ours alone' do
          child = audit
          parent = machine do
            initial do
              command ShipParcel, starts: ParcelMachine
              children_done ParcelMachine => :shipped, starts: child
            end
            final :shipped
          end

          started, moved = parcel_done(parent)
          expect(started).to be_a(child::Started)
          expect(started.payload.to_h).to include(order_id: 'o1', input: {})
          expect(moved.transition.target).to eq('shipped')
        end

        it 'has no message to take other keys from' do
          parent = machine do
            initial do
              command ShipParcel, starts: ParcelMachine
              children_done ParcelMachine => :shipped, starts: LineItemMachine
            end
            final :shipped
          end

          expect { parent.validate! }
            .to raise_error(Sourced::Machine::DefinitionError, /children_done .*ParcelMachine starts .*LineItemMachine without a block/)
        end
      end

      it 'tracks children by machine' do
        child = audit
        parent = machine do
          initial do
            command AddLine, starts: LineItemMachine
            command ShipParcel, starts: child
          end
        end
        instance = parent.new(order_id: 'o1')
        instance.evolve(instance.decide(AddLine.new(payload: { order_id: 'o1', line_id: 'l1', sku: 'A1' })))
        instance.evolve(instance.decide(ShipParcel.new(payload: { order_id: 'o1', parcel_id: 'p1' })))

        expect(instance.machine.children(LineItemMachine).map(&:keys)).to eq([{ line_id: 'l1' }])
        expect(instance.machine.children.keys).to eq([LineItemMachine, child])
        expect(instance.machine.children(child).map(&:state)).to eq([child::Auditing])
      end

      it 'keeps one spec per machine for handlers, and one per placement for states' do
        parent = machine do
          initial do
            command AddLine, starts: LineItemMachine
            command(StartLines, starts: LineItemMachine | nil) { |_order, _cmd| nil }
          end
          state(:awaiting) { start(LineItemMachine) { payload { |_, _| { line_id: 'l1' } } } }
          state(:other) { start(LineItemMachine) { payload { |_, _| { line_id: 'l2' } } } }
        end
        expect(parent.tree.children).to eq([LineItemMachine])
        expect(parent.tree.children_specs.map { |spec| [spec.kind, spec.node&.path] })
          .to eq([[:spawn, nil], [:invoke, 'awaiting'], [:invoke, 'other']])
      end

      it 'raises when a children_done handler leaves the machine where it was' do
        parent = machine do
          initial do
            command AddLine, starts: LineItemMachine
            children_done(LineItemMachine => [:done, LinesTallied]) { |_order| event LinesTallied, picked: '1' }
          end
          final :done
        end
        instance = parent.new(order_id: 'o1')
        instance.evolve(instance.decide(AddLine.new(payload: { order_id: 'o1', line_id: 'l1', sku: 'A1' })))
        instance.evolve([LineItemMachine::Finished.new(payload: { order_id: 'o1', line_id: 'l1', final: 'picked' })])

        expect { instance.__decide_eventless }
          .to raise_error(Sourced::Machine::TransitionError, /children_done .*LineItemMachine must move to one of .*::Done/)
      end

      describe 'a child started by handlers and by a state' do
        let(:parent) do
          machine do
            initial { command RequestPayment => :placed }
            state :placed do
              start(LineItemMachine) { payload { |_, _| { line_id: 'by-state', sku: 'S' } } }
              command AddLine, starts: LineItemMachine
              children_done LineItemMachine => :done
            end
            final(:done) { stops LineItemMachine }
          end
        end

        def finished(line_id) = LineItemMachine::Finished.new(payload: { order_id: 'o1', line_id:, final: 'picked' })

        it 'lists every child, joins over and stops only the handlers\', and stops the state\'s on leaving it' do
          instance = parent.new(order_id: 'o1')
          instance.evolve(instance.decide(RequestPayment.new(payload: { order_id: 'o1' })))
          instance.evolve(instance.decide(AddLine.new(payload: { order_id: 'o1', line_id: 'l1', sku: 'A1' })))
          instance.evolve(instance.decide(AddLine.new(payload: { order_id: 'o1', line_id: 'l2', sku: 'B2' })))
          expect(instance.machine.children(LineItemMachine).map { |ref| [ref.keys[:line_id], ref.at] })
            .to eq([['by-state', 'placed'], ['l1', nil], ['l2', nil]])

          instance.evolve([finished('l1')])
          expect(instance.__decide_eventless).to be_empty

          instance.evolve([finished('l2')])
          done = instance.__decide_eventless
          expect(done.map { |evt| evt.transition.target }).to eq(['done'])
          instance.evolve(done)
          expect(instance.__react(done.first).map { |cmd| [cmd.class, cmd.payload.line_id] })
            .to eq([[LineItemMachine::Stop, 'by-state']])
        end
      end

      it 'refuses to start one child partition from two placements' do
        parent = machine do
          initial { command RequestPayment => :placed }
          state :placed do
            region(:a) { initial { command AddLine => :one }; state(:one) { start(LineItemMachine) { payload { |_, _| { line_id: 'l1' } } } } }
            region(:b) { initial { command AddLine => :two }; state(:two) { start(LineItemMachine) { payload { |_, _| { line_id: 'l1' } } } } }
          end
        end
        instance = parent.new(order_id: 'o1')
        instance.evolve(instance.decide(RequestPayment.new(payload: { order_id: 'o1' })))

        expect { instance.decide(AddLine.new(payload: { order_id: 'o1', line_id: 'x', sku: 'x' })) }
          .to raise_error(Sourced::Machine::StartError, /placed.b.two starts .*LineItemMachine \{line_id: "l1"\}, already started by placed.a.one/)
      end

      it 'stops started children where a state stops them' do
        parent = machine do
          initial { command AddLine, starts: LineItemMachine }
          state(:placed) { stops LineItemMachine }
        end

        expect(parent.tree.spawned(LineItemMachine).stop_on.map(&:path)).to eq(['placed'])
      end
    end

    describe 'registration' do
      let(:registry) { Sourced::Registry.new }

      def machine(*keys, &block)
        klass = Class.new(Sourced::Machine)
        stub_const("MachineChildrenTest::Spec#{klass.object_id}", klass)
        klass.partition_by(*(keys.empty? ? %i[order_id] : keys))
        klass.class_eval(&block)
        klass
      end

      def registered?(reactor) = registry.registered?(reactor)

      it 'returns the machine and the children its handlers and states start' do
        expect(OrderMachine.to_sourced_reactors).to eq([OrderMachine, LineItemMachine])
        expect(BillingMachine.to_sourced_reactors).to eq([BillingMachine, PaymentMachine])
        expect(ParcelMachine.to_sourced_reactors).to eq([ParcelMachine])
      end

      it 'registers a machine with its children, not its parts' do
        expect(registry.register(ShippingMachine)).to be(ShippingMachine)
        expect(registered?(ParcelMachine)).to be(true)
        expect(ParcelMachine.to_sourced_reactors).not_to include(ParcelMachine::PreparingMachine)
      end

      it "registers children's children" do
        mid = machine(:order_id, :line_id) do
          started(:added) { command AddLine, starts: LineItemMachine }
          stopped :cancelled
        end
        top = machine { initial { command AddLine, starts: mid } }

        registry.register(top)

        expect([top, mid, LineItemMachine].map { |m| registered?(m) }).to eq([true, true, true])
      end

      it 'registers a child that starts its parent back once' do
        parent = machine do
          started :opened
          stopped :closed
        end
        child = machine do
          started :added
          stopped :cancelled
        end
        child.class_eval { state(:adding) { command PlaceOrder, starts: parent } }
        parent.class_eval { state(:adding) { command PlaceOrder, starts: child } }

        registry.register(parent)

        expect([parent, child].map { |m| registered?(m) }).to eq([true, true])
      end

      it 'makes a router built with a machine route to its children too' do
        router = Sourced::Router.new(store:, reactors: [OrderMachine]).setup!

        expect(router.reactors).to eq([OrderMachine, LineItemMachine])
        expect(Sourced::Router.new(store:, reactors: [OrderMachine, LineItemMachine]).reactors)
          .to eq([OrderMachine, LineItemMachine])
      end

      it 'skips a child registered by another parent, or on its own' do
        other = machine { initial { command AddLine, starts: LineItemMachine } }

        registry.register(LineItemMachine)
        registry.register(OrderMachine)
        registry.register(other)

        expect([OrderMachine, other, LineItemMachine].map { |m| registered?(m) }).to eq([true, true, true])
      end
    end

    describe 'definition checks' do
      def machine(*keys, &block)
        klass = Class.new(Sourced::Machine)
        stub_const("MachineChildrenTest::Spec#{klass.object_id}", klass)
        klass.partition_by(*(keys.empty? ? %i[order_id] : keys))
        klass.class_eval(&block)
        klass
      end

      it 'keeps Started, Finished and Stop apart from states of the same name' do
        child = machine(:order_id, :line_id) do
          started :started
          state :finished
          stopped :stop
        end

        states = child.declared_states.values_at(:started, :finished, :stop)
        expect(states.map(&:type)).to eq(%w[started finished stop].map { |n| "#{child.type_prefix}.#{n}" })
        expect([child::Started, child::Finished, child::Stop]).to all(satisfy { |klass| !(klass < Sourced::Machine::State) })
      end

      it 'rejects stopped when its constants are taken' do
        expect do
          machine(:order_id, :line_id) do
            const_set(:Started, State(:started))
            started self::Started
            stopped :cancelled
          end
        end.to raise_error(Sourced::Machine::DefinitionError, /stopped generates Started, which is already defined/)
      end

      it 'requires children to partition by the parent keys too' do
        other = Class.new(Sourced::Machine) do
          def self.name = 'MachineChildrenTest::Unrelated'
          partition_by :line_id
          started :added
          stopped :cancelled
        end

        expect { machine { initial { command(PlaceOrder, starts: other) { start other, line_id: 'l1' } } }.validate! }
          .to raise_error(Sourced::Machine::DefinitionError, /must partition by our keys too, missing order_id/)
      end

      it 'validates its children' do
        child = machine(:order_id, :line_id) do
          started :added
          stopped :cancelled
          State(:stray)
        end
        parent = machine { initial { command AddLine, starts: child } }

        expect { parent.validate! }.to raise_error(Sourced::Machine::DefinitionError, /stray.* declared but never placed/)
      end

      it 'validates a child that starts its parent back' do
        parent = machine do
          started :opened
          stopped :closed
        end
        child = machine do
          started :added
          stopped :cancelled
        end
        child.class_eval { state(:adding) { command PlaceOrder, starts: parent } }
        parent.class_eval { state(:adding) { command PlaceOrder, starts: child } }

        expect(parent.validate!).to be(true)
        expect(child.tree).to equal(child.tree)
      end

      it 'requires children to declare started and stopped' do
        no_stop = Class.new(Sourced::Machine) do
          partition_by :order_id, :line_id
          consumer_group 'machine_children_test.no_stop'
          started :added
        end

        expect do
          machine do
            initial { command AddLine, starts: no_stop }
          end
        end.to raise_error(Sourced::Machine::DefinitionError, /has no stopped state/)
      end

      it 'requires start in a state to declare its payload once, and each on_done once' do
        expect { machine { state(:awaiting) { start PaymentMachine } } }
          .to raise_error(Sourced::Machine::DefinitionError, /start .*PaymentMachine needs a block/)
        expect { machine { state(:awaiting) { start(PaymentMachine) { on_done PaymentMachine::Captured => :paid } }; final :paid } }
          .to raise_error(Sourced::Machine::DefinitionError, /start .*PaymentMachine needs payload/)
        expect { machine { state(:awaiting) { start(PaymentMachine) { payload { {} }; payload { {} } } } } }
          .to raise_error(Sourced::Machine::DefinitionError, /PaymentMachine declares payload twice/)
        expect do
          machine do
            state(:awaiting) do
              start PaymentMachine do
                payload { {} }
                on_done PaymentMachine::Captured => :paid
                on_done PaymentMachine::Captured => :failed
              end
            end
            final :paid
            final :failed
          end
        end.to raise_error(Sourced::Machine::DefinitionError, /PaymentMachine maps on_done .*Captured twice/)
        expect { machine { initial { start(PaymentMachine) { payload { {} } } } } }
          .to raise_error(Sourced::Machine::DefinitionError, /can't start children/)
        expect { machine { state(:a) { start(PaymentMachine) { payload { {} } }; start(PaymentMachine) { payload { {} } } } } }
          .to raise_error(Sourced::Machine::DefinitionError, /::A starts .*PaymentMachine twice/)
      end

      it 'checks stops, on_done and children_done' do
        expect { machine { initial { command(CancelOrder => :cancelled) }; final(:cancelled) { stops LineItemMachine } }.validate! }
          .to raise_error(Sourced::Machine::DefinitionError, /cancelled stops .*LineItemMachine, but no handler declares starts:/)
        expect { machine { final(:cancelled) { stops :lines } } }
          .to raise_error(Sourced::Machine::DefinitionError, /stops takes a child machine/)

        bad_done = machine do
          state(:awaiting_payment) do
            start PaymentMachine do
              payload { |_, _| {} }
              on_done PaymentMachine::Requested => :paid
            end
          end
          final :paid
        end
        expect do
          bad_done.validate!
        end.to raise_error(Sourced::Machine::DefinitionError, /on_done .*::Requested isn't a final state/)

        expect do
          machine do
            state(:placed) { children_done(LineItemMachine => :lines_done) }
            final :lines_done
          end.validate!
        end
          .to raise_error(Sourced::Machine::DefinitionError, /children_done .*LineItemMachine: no handler declares starts: .*LineItemMachine/)
        expect { machine { state(:placed) { children_done(lines: :lines_done) } } }
          .to raise_error(Sourced::Machine::DefinitionError, /children_done takes a child machine/)
      end

      it 'requires stopped machines to be named, after partition_by' do
        expect do
          Class.new(Sourced::Machine) do
            partition_by :order_id
            stopped :cancelled
          end
        end
          .to raise_error(Sourced::Machine::DefinitionError, /needs a name/)
      end

      it 'places a root final with its block' do
        child = machine(:order_id, :line_id) do
          started(:added) { command PrintLabel => :cancelled }
          stopped(:cancelled) { entry(nil) { |_line, _evt| nil } }
        end

        node = child.nodes.fetch(child::Cancelled)
        expect(node.final?).to be(true)
        expect(node.region.root?).to be(true)
        expect(node.entries.size).to eq(1)
        expect(child.stop_state).to eq(child::Cancelled)
      end

      it 'marks an already-placed root final' do
        child = machine(:order_id, :line_id) do
          started :added
          final(:cancelled) { entry(nil) { |_line, _evt| nil } }
          stopped self::Cancelled
        end

        expect(child.nodes.fetch(child::Cancelled).entries.size).to eq(1)
        expect(child.stop_state).to eq(child::Cancelled)
      end

      it 'rejects a block for a state already placed' do
        expect do
          machine(:order_id, :line_id) do
            started :added
            final :cancelled
            stopped(self::Cancelled) { entry(nil) { |_line, _evt| nil } }
          end
        end.to raise_error(Sourced::Machine::DefinitionError, /Cancelled is placed twice/)
      end

      it 'requires stopped to be a final of the root region' do
        expect do
          machine(:order_id, :line_id) do
            started(:added) { command PrintLabel => :cancelled }
            state :cancelled
            stopped self::Cancelled
          end
        end.to raise_error(Sourced::Machine::DefinitionError, /stopped .*Cancelled must be a final state of the root region/)

        expect do
          machine(:order_id, :line_id) do
            started :added do
              region(:sub) { final :cancelled }
            end
            stopped self::Cancelled
          end
        end.to raise_error(Sourced::Machine::DefinitionError, /must be a final state of the root region/)
      end

      it 'requires reactions to use types with all partition keys' do
        m = machine(:order_id, :line_id) { reaction(OrderPlaced => nil) { |_s, _e| nil } }
        expect do
          m.validate!
        end.to raise_error(Sourced::Machine::DefinitionError, /reaction .*OrderPlaced must declare line_id/)
      end
    end
  end
end
