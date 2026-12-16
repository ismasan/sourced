# frozen_string_literal: true

require 'spec_helper'

# A command's guard (+if:+): its state accepts the command only where the
# guard passes, the configuration alone deciding, so a configuration from
# paths offers what the machine takes.
module MachineCommandGuardsTest
  def self.command(name) = Sourced::Command.define("machine_command_guards_test.#{name}") { reference :link_id, String }

  Save = command(:save)
  Fetched = command(:fetched)
  Pictured = command(:pictured)
  Refetch = command(:refetch)
  Note = command(:note)

  class LinkMachine < Sourced::Machine
    partition_by :link_id

    Saved = State(:saved)
    Settled = ->(machine) { machine.in?('saved.page.read') && machine.in?('saved.picture.taken') }

    context { {} }

    initial { command Save => Saved }

    state Saved do
      # Across regions: only once both have settled.
      command(Refetch => Saved, if: Settled, label: 'settled?') { event Saved }
      # A deeper guard failing leaves it to an ancestor.
      command(Note => Saved) { event Saved }

      region :page do
        initial { command Fetched => :read }
        state(:read) { command Note => :read, if: ->(machine) { machine.in?('saved.picture.taken') } }
      end
      region :picture do
        initial { command Pictured => :taken }
        state :taken
      end
    end
  end

  # Two regions take Go: the first moves away from where the second's guard passes.
  class RelayMachine < Sourced::Machine
    partition_by :link_id

    Go = MachineCommandGuardsTest.command(:go)

    initial { command Save => :running }

    state :running do
      region :a do
        initial { command Fetched => :ready }
        state(:ready) { command Go => :gone }
        state :gone
      end
      region :b do
        initial { command Pictured => :waiting }
        state(:waiting) { command Go => :moved, if: ->(machine) { machine.in?('running.a.ready') } }
        state :moved
      end
    end
  end

  RSpec.describe 'A command guard' do
    def cmd(klass) = klass.new(payload: { link_id: 'l1' })

    let(:link) { LinkMachine.new(link_id: 'l1') }

    it 'accepts the command only where it passes, and refuses it elsewhere' do
      link.decide(cmd(Save))
      expect(link.handles_command?(cmd(Refetch))).to be(false)
      expect(link.decide(cmd(Refetch))).to eq([])

      link.decide(cmd(Fetched))
      expect(link.available_commands).not_to include(Refetch)
      link.decide(cmd(Pictured))
      expect(link.available_commands).to include(Refetch)
      expect(link.decide(cmd(Refetch)).map(&:class)).to eq([LinkMachine::Saved])
      expect(link.machine.paths).to eq(%w[saved])
    end

    it "leaves a command to an ancestor where a deeper state's guard fails" do
      link.decide(cmd(Save))
      link.decide(cmd(Fetched))
      expect(link.decide(cmd(Note)).map { it.transition.target }).to eq(['saved']) # Saved's: the page's guard fails

      other = LinkMachine.new(link_id: 'l1')
      [Save, Fetched, Pictured].each { other.decide(cmd(it)) }
      expect(other.decide(cmd(Note)).map { it.transition.target }).to eq(['saved.page.read'])
    end

    it "is checked again before its handler runs, after a sibling region's" do
      relay = RelayMachine.new(link_id: 'l1')
      [Save, Fetched, Pictured].each { relay.decide(cmd(it)) }
      expect(relay.available_commands).to include(RelayMachine::Go)

      expect(relay.decide(cmd(RelayMachine::Go)).map { it.transition.target }).to eq(['running.a.gone'])
      expect(relay.machine.paths).to eq(%w[running running.a.gone running.b.waiting])
    end

    it 'is answered by a configuration built from paths, as by the machine' do
      expect(LinkMachine.configuration(%w[saved saved.page.read]).available_commands).not_to include(Refetch)
      expect(LinkMachine.configuration(%w[saved saved.page.read saved.picture.taken]).available_commands).to include(Refetch)
    end

    it 'is named in charts' do
      expect(LinkMachine.to_mermaid).to include('Refetch [settled?]')
      expect(LinkMachine.to_h.dig(:states, 'saved', :on, Refetch.type, :guard)).to eq('settled?')
    end

    it 'takes the configuration alone' do
      define = ->(guard) { Class.new(Sourced::Machine) { consumer_group 'command_guards_anon'; partition_by :link_id; initial { command Save => :saved, if: guard } } }
      expect { define.(:settled?) }.to raise_error(Sourced::Machine::DefinitionError, /if: takes a #call\(machine\)/)
      expect { define.(->(_context, _machine) { true }) }.to raise_error(Sourced::Machine::DefinitionError, /sees no context/)
      expect do
        Class.new(Sourced::Machine) { consumer_group 'command_guards_anon'; partition_by :link_id; initial { on Save => :saved, if: ->(_m) { true } } }
      end.to raise_error(Sourced::Machine::DefinitionError, /on takes no if:/)
    end
  end
end
