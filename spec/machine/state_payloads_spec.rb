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
        to Placed, amount: cmd.payload.amount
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

      initial { command(Pay => Paid) { |_shop, cmd| to Paid, amount: cmd.payload.amount } }
      final Paid
    end

    initial { command Open => :opened }
    state(:opened) { region :payment, PaymentMachine }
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

  describe 'to(State, **attrs)' do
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

        initial { command(go => gone) { |_context, _cmd| to gone } }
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
      'a blockless command' => proc do
        go = Command(:go)
        gone = State(:gone) { attribute :amount, Integer }
        initial { command go => gone }
        final gone
      end,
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
