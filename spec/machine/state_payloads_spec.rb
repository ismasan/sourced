# frozen_string_literal: true

require 'spec_helper'
require 'sourced/testing/rspec'

module MachineStatePayloadsTest
  class OrderMachine < Sourced::Machine
    partition_by :order_id

    Place = Command(:place) { attribute :amount, Integer }
    Pay = Command(:pay)

    Placed = State(:placed) do
      attribute :amount, Integer
    end
    Paid = State(:paid) do
      attribute :note, Sourced::Types::String.default('paid')
    end

    context { { amount: nil } }

    evolve(Placed) { |order, evt| order[:amount] = evt.payload.amount }

    initial do
      command Place => Placed do |_order, cmd|
        event Placed, amount: cmd.payload.amount
      end
    end

    state Placed do
      command Pay => Paid
    end

    final Paid
  end

  class ShopMachine < Sourced::Machine
    partition_by :order_id

    Open = Command(:open)

    class PaymentMachine < Sourced::Machine::Part
      part_of ShopMachine

      Pay = Command(:pay) { attribute :amount, Integer }
      Paid = State(:paid) { attribute :amount, Integer }

      initial { command(Pay => Paid) { |_shop, cmd| event Paid, amount: cmd.payload.amount } }
      final Paid
    end

    initial { command Open => :opened }
    state(:opened) { region :payment, PaymentMachine }
  end

  # Blockless entry and after take the entering state's attributes.
  class NotifyingMachine < Sourced::Machine
    partition_by :order_id

    Place = Command(:place) { attribute :amount, Integer }
    Notify = Command(:notify) { attribute :amount, Integer }
    Pay = Command(:pay) { attribute :card, String }
    Placed = State(:placed) { attribute :amount, Integer }
    Paying = State(:paying) { attribute :card, String }

    initial do
      command(Place => Placed) { |_order, cmd| event Placed, amount: cmd.payload.amount }
    end

    state Placed do
      entry Notify
      after(60 => Notify)
      command(Notify) { nil }
      # Entered only by Placed's events: its regions' states move among
      # themselves, so their events never enter Placed.
      region :payment do
        initial { command Pay => Paying }
        state Paying
      end
    end
  end

  # A child whose states are named like its generated messages.
  class FinishingChild < Sourced::Machine
    partition_by :order_id

    started :working
    stopped :finished
  end

  # Invalid: Stop moves to Dropped with no data to give it.
  class StoppedWithData < Sourced::Machine
    partition_by :order_id

    Go = Command(:go)
    Dropped = State(:dropped) { attribute :reason, String }

    initial { command Go => :working }
    state :working
    stopped Dropped
  end
end

RSpec.describe 'Sourced::Machine state payloads' do
  include Sourced::Testing::RSpec

  let(:order) { MachineStatePayloadsTest::OrderMachine }

  def build(&block)
    Class.new(Sourced::Machine) do
      partition_by :order_id
      consumer_group "machine_state_payloads_test.built_#{SecureRandom.hex(4)}"
      class_eval(&block)
    end
  end

  describe 'State(:name) { … }' do
    it 'declares the payload after the partition keys' do
      expect(order::Placed.payload_attribute_names).to eq(%i[order_id amount])
      expect(order::Placed.type).to eq('machine_state_payloads_test.order_machine.placed')
    end

    it "can't redeclare a state's payload" do
      expect do
        build do
          State(:placed)
          State(:placed) { attribute :amount, Integer }
        end
      end.to raise_error(Sourced::Machine::DefinitionError, /state :placed is already declared, so its payload can't be/)
    end

    {
      'an event, declared after' => proc {
        go = Command(:go)
        initial { command go => :placed }
        final :placed
        Event(:placed)
      },
      'a command, declared after' => proc {
        go = Command(:go)
        initial { command go => :placed }
        final :placed
        Command(:placed)
      },
      'a command, declared before' => proc {
        go = Command(:go)
        Command(:placed)
        initial { command go => :placed }
        final :placed
      }
    }.each do |what, definition|
      it "clashes with #{what}, with the same name" do
        expect { build(&definition).validate! }.to raise_error(Sourced::Machine::DefinitionError, /\.placed/)
      end
    end

    it "doesn't clash with a child's generated messages, typed under its machine segment" do
      child = MachineStatePayloadsTest::FinishingChild
      expect { child.validate! }.not_to raise_error
      expect([child::Finished.type, child.stop_state.type])
        .to eq(%w[machine_state_payloads_test.finishing_child.machine.finished machine_state_payloads_test.finishing_child.finished])
    end

    it "clashes with a part's event named like its compound state" do
      owner = build { Event(:audit) }
      Class.new(Sourced::Machine::Part) { part_of owner, prefix: 'audit' }
    rescue Sourced::Machine::DefinitionError => e
      expect(e.message).to match(/\.audit/)
    else
      raise 'expected a DefinitionError'
    end

    it "clashes with an event of the machine's of the same name" do
      expect do
        build do
          Event(:placed)
          State(:placed)
        end
      end.to raise_error(Sourced::Machine::DefinitionError, /is already/)
    end
  end

  describe 'event(State, **attrs)' do
    it 'appends the state with its payload, which evolves the context' do
      instance = order.new(order_id: 'o1')
      placed, = instance.decide(order::Place.new(payload: { order_id: 'o1', amount: 10 }))

      expect(placed).to be_a(order::Placed)
      expect(placed.payload.to_h).to eq(order_id: 'o1', amount: 10)
      expect(placed.transition.target).to eq('placed')
      expect(instance.context[:amount]).to eq(10)
    end

    it 'raises when the payload is invalid' do
      go = nil
      machine = build do
        go = Command(:go)
        gone = State(:gone) { attribute :amount, Integer }

        initial { command(go => gone) { |_context, _cmd| event gone } }
        final gone
      end

      expect { machine.new(order_id: 'o1').decide(go.new(payload: { order_id: 'o1' })) }
        .to raise_error(Sourced::Machine::InvalidEventError, /invalid .*gone: .*amount/)
    end
  end

  describe 'paths with no block to give a state data' do
    it 'take states whose other attributes are optional' do
      instance = order.new(order_id: 'o1')
      instance.decide(order::Place.new(payload: { order_id: 'o1', amount: 10 }))
      paid, = instance.decide(order::Pay.new(payload: { order_id: 'o1' }))

      expect(paid.payload.to_h).to eq(order_id: 'o1', note: 'paid')
    end

    {
      'always' => proc do
        go = Command(:go)
        gone = State(:gone) { attribute :amount, Integer }
        initial { command go => :passing }
        state(:passing) { always gone }
        final gone
      end,
      'done' => proc do
        go = Command(:go)
        gone = State(:gone) { attribute :amount, Integer }
        initial { command go => :working }
        state :working do
          region :a do
            initial { command go => :finished }
            final :finished
          end
          done gone
        end
        final gone
      end
    }.each do |path, definition|
      it "refuses #{path} to a state with required attributes" do
        expect { build(&definition).validate! }
          .to raise_error(Sourced::Machine::DefinitionError, /without a block, so it can't fill .*'s amount/)
      end
    end

    it 'refuses stopped at a state with required attributes' do
      expect { MachineStatePayloadsTest::StoppedWithData.validate! }
        .to raise_error(Sourced::Machine::DefinitionError, /stopped moves to .*Dropped without a block, so it can't fill .*'s reason/)
    end
  end

  describe 'arrows' do
    # @return [Sourced::Machine::CommandDef] the initial state's handler for +go+ => +outputs+
    def declared(&outputs)
      go = nil
      machine = build do
        go = Command(:go)
        gone = State(:gone)
        noted = Event(:noted)
        initial { command(go => instance_exec(gone, noted, &outputs)) { |_context, _cmd| nil } }
        final gone
      end
      machine.root.nodes.values.first.commands.fetch(go)
    end

    {
      'a data event or nil' => [->(_gone, noted) { noted | nil }, [nil], 1, true],
      'a data event, then a state' => [->(gone, noted) { noted | gone }, [:gone], 1, false],
      'a data event, a state and nil' => [->(gone, noted) { noted | gone | nil }, [:gone, nil], 1, true],
      'a state, a data event and nil' => [->(gone, noted) { gone | noted | nil }, [:gone, nil], 1, true],
      'an Array' => [->(_gone, noted) { [:gone, noted, nil] }, [:gone, nil], 1, true]
    }.each do |what, (outputs, targets, output_count, optional)|
      it "declares #{what}" do
        definition = declared(&outputs)

        expect(definition.targets.map { |t| t && t.state.state_name }).to eq(targets)
        expect(definition.outputs.size).to eq(output_count)
        expect(definition.optional?).to eq(optional)
      end
    end

    it 'holds declared data events to every partition key' do
      loose = Sourced::Event.define("machine_state_payloads_test.loose_#{SecureRandom.hex(4)}") { attribute :note, String }
      machine = build do
        go = Command(:go)
        gone = State(:gone)
        initial { command(go => gone | loose) { |_context, _cmd| event gone } }
        final gone
      end

      expect(machine.produced_messages).to eq([loose])
      expect { machine.validate! }.to raise_error(Sourced::Machine::DefinitionError, /output .* must declare order_id/)
    end

    it 'refuses a command among the outputs' do
      expect do
        build do
          go = Command(:go)
          other = Command(:other)
          initial { command(go => other) { |_context, _cmd| nil } }
        end
      end.to raise_error(Sourced::Machine::DefinitionError, /a handler appends events, got/)
    end
  end

  describe 'a blockless command' do
    # @return [Array(Class, Class)] the machine and its command
    def blockless(command_attrs, state_attrs)
      go = nil
      machine = build do
        go = Command(:go, &command_attrs)
        gone = State(:gone, &state_attrs)
        initial { command go => gone }
        final gone
      end
      [machine, go]
    end

    it "fills the state from the command's attributes of the same names" do
      machine, go = blockless(
        -> { attribute :amount, Integer; attribute :note, String },
        -> { attribute :amount, Sourced::Types::Numeric }
      )
      gone, = machine.new(order_id: 'o1').decide(go.new(payload: { order_id: 'o1', amount: 5, note: 'x' }))

      expect(gone.payload.to_h).to eq(order_id: 'o1', amount: 5)
    end

    it "leaves the state's optional attributes it doesn't have to their defaults" do
      machine, go = blockless(-> {}, -> { attribute :note, Sourced::Types::String.default('none') })
      gone, = machine.new(order_id: 'o1').decide(go.new(payload: { order_id: 'o1' }))

      expect(gone.payload.to_h).to eq(order_id: 'o1', note: 'none')
    end

    it "leaves out an optional attribute the command doesn't have" do
      machine, go = blockless(-> { attribute? :note, String }, -> { attribute? :note, String })
      gone, = machine.new(order_id: 'o1').decide(go.new(payload: { order_id: 'o1' }))

      expect(gone.payload.to_h).to eq(order_id: 'o1')
      expect(gone).to be_valid
    end

    {
      'a required attribute the command lacks' =>
        [-> {}, -> { attribute :amount, Integer }, /without a block, and .* has no amount to fill it/],
      'an attribute of another type' =>
        [-> { attribute :amount, String }, -> { attribute :amount, Integer }, /'s amount \(String\) can't fill .*:gone's \(Integer\)/],
      'an optional attribute for a required one' =>
        [-> { attribute? :amount, Integer }, -> { attribute :amount, Integer }, /'s amount \(Integer, optional\) can't fill/]
    }.each do |what, (command_attrs, state_attrs, message)|
      it "refuses #{what}" do
        expect { blockless(command_attrs, state_attrs).first.validate! }
          .to raise_error(Sourced::Machine::DefinitionError, message)
      end
    end

    it 'needs a block to append data events' do
      expect do
        build do
          go = Command(:go)
          noted = Event(:noted)
          gone = State(:gone)
          initial { command go => gone | noted }
          final gone
        end
      end.to raise_error(Sourced::Machine::DefinitionError, /=> .*:gone \| .* needs a block to choose what to append/)
    end
  end

  describe 'a blockless on' do
    it "fills the state from the event's attributes of the same names" do
      captured = nil
      machine = build do
        captured = Event(:captured) { attribute :amount, Integer }
        paid = State(:paid) { attribute :amount, Integer }
        initial { on captured => paid }
        final paid
      end
      instance = machine.new(order_id: 'o1')
      paid, = instance.__decide_on(captured.new(payload: { order_id: 'o1', amount: 7 }))

      expect(paid.payload.to_h).to eq(order_id: 'o1', amount: 7)
      expect(paid.transition.trigger).to eq(captured.type)
    end

    it 'fills the state from an event given through #to_message' do
      captured = nil
      machine = build do
        captured = Event(:captured) { attribute :amount, Integer }
        paid = State(:paid) { attribute :amount, Integer }
        initial { on captured => paid }
        final paid
      end
      wrapped = Class.new(SimpleDelegator) { def to_message = __getobj__ }
      paid, = machine.new(order_id: 'o1').__decide_on(wrapped.new(captured.new(payload: { order_id: 'o1', amount: 3 })))

      expect(paid.payload.to_h).to eq(order_id: 'o1', amount: 3)
    end

    it "refuses an event that can't fill the state" do
      expect do
        build do
          captured = Event(:captured)
          paid = State(:paid) { attribute :amount, Integer }
          initial { on captured => paid }
          final paid
        end.validate!
      end.to raise_error(Sourced::Machine::DefinitionError, /on .* moves to .*:paid without a block, and .* has no amount to fill it/)
    end
  end

  describe 'blockless entry and after' do
    let(:notifying) { MachineStatePayloadsTest::NotifyingMachine }

    it "dispatch their commands with the entering state's attributes" do
      instance = notifying.new(order_id: 'o1')
      placed, = instance.decide(notifying::Place.new(payload: { order_id: 'o1', amount: 5 }))
      dispatched = instance.__react(placed)

      expect(dispatched.map { |m| [m.class, m.payload.to_h] })
        .to eq([[notifying::Notify, { order_id: 'o1', amount: 5 }]] * 2)
    end

    it "aren't held to the events of states their state's regions enter" do
      expect { notifying.validate! }.not_to raise_error
    end

    it "refuse a command the events entering the state can't fill" do
      notify = nil
      machine = build do
        notify = Command(:notify) { attribute :amount, Integer }
        go = Command(:go)
        initial { command go => :waiting }
        state(:waiting) { entry notify }
      end

      expect { machine.validate! }
        .to raise_error(Sourced::Machine::DefinitionError,
                        /waiting's entry dispatches .* without a block, taking .*::Waiting.s attributes \(it enters waiting\), and .*::Waiting has no amount to fill it/)
    end

    it "check a part's default state against the compound state's event, which enters it" do
      owner = build {}
      part = Class.new(Sourced::Machine::Part) do
        part_of owner, prefix: 'checkout'
        notify = Command(:notify) { attribute :amount, Integer }
        started(State(:reviewing) { attribute :amount, Integer }) { entry notify }
      end
      owner.class_eval do
        go = Command(:go)
        initial { command go => part }
        state part
      end

      expect { owner.validate! }
        .to raise_error(Sourced::Machine::DefinitionError,
                        /checkout\.reviewing's entry dispatches .* without a block, taking .*'s attributes \(it enters checkout\.reviewing\), and .* has no amount to fill it/)
    end

    it 'leave exit to the partition keys, as the event at hand leaves the state' do
      machine = build do
        notify = Command(:notify) { attribute :amount, Integer }
        place = Command(:place) { attribute :amount, Integer }
        placed = State(:placed) { attribute :amount, Integer }
        initial { command place => placed }
        state(placed) { exit notify }
      end

      expect { machine.validate! }
        .to raise_error(Sourced::Machine::DefinitionError, /placed's exit dispatches .* without a block, so it can't fill .*'s amount/)
    end
  end

  describe "a part's states" do
    let(:shop) { MachineStatePayloadsTest::ShopMachine }
    let(:payment) { shop::PaymentMachine }

    it 'take a payload, typed under the owner and part prefixes' do
      expect(payment::Paid.type).to eq('machine_state_payloads_test.shop_machine.payment.paid')
      expect(payment::Paid.payload_attribute_names).to eq(%i[order_id amount])

      instance = shop.new(order_id: 'o1')
      instance.decide(shop::Open.new(payload: { order_id: 'o1' }))
      paid, = instance.decide(payment::Pay.new(payload: { order_id: 'o1', amount: 7 }))

      expect(paid).to be_a(payment::Paid)
      expect(paid.payload.to_h).to eq(order_id: 'o1', amount: 7)
      expect(paid.transition.target).to eq('opened.payment.paid')
    end
  end

  describe 'GWT .at(State, **attrs)' do
    it 'appends the state with its payload' do
      with_reactor(order, order_id: 'o1')
        .at(order::Placed, amount: 5)
        .when(order::Pay, order_id: 'o1')
        .then { |result| expect(result.context[:amount]).to eq(5) }
    end
  end
end
