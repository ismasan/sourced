# frozen_string_literal: true

require 'spec_helper'
require 'json'

module MachineChartTest
  def self.command(name, *attrs) = Sourced::Command.define("machine_chart_test.#{name}") { attrs.each { |a| a.end_with?('_id') ? reference(a, String) : attribute(a, String) } }
  def self.event(name, *attrs) = Sourced::Event.define("machine_chart_test.#{name}") { attrs.each { |a| a.end_with?('_id') ? reference(a, String) : attribute(a, String) } }

  Open = command(:open, :trip_id)
  Note = command(:note, :trip_id)
  Noted = event(:noted, :trip_id)
  Settled = event(:settled, :trip_id)
  Quote = command(:quote, :trip_id)
  Book = command(:book, :trip_id)
  Reopen = command(:reopen, :trip_id)
  Remind = command(:remind, :trip_id)
  Pay = command(:pay, :trip_id)
  Ship = command(:ship, :trip_id)
  Cancel = command(:cancel, :trip_id)
  AddLeg = command(:add_leg, :trip_id, :leg_id)
  Confirm = command(:confirm, :trip_id, :leg_id)
  Capture = command(:capture, :trip_id, :charge_id)
  RequestHold = command(:request_hold, :trip_id)
  ConfirmHold = command(:confirm_hold, :trip_id)
  Agree = command(:agree, :trip_id)
  Revise = command(:revise, :trip_id)
  Finalise = command(:finalise, :trip_id)

  class LegMachine < Sourced::Machine
    partition_by :trip_id, :leg_id

    Added = State(:added)
    Confirmed = State(:confirmed)
    Dropped = State(:dropped)

    started Added do
      command Confirm => Confirmed
    end
    final Confirmed
    stopped Dropped
  end

  class ChargeMachine < Sourced::Machine
    partition_by :trip_id, :charge_id

    Requested = State(:requested)
    Captured = State(:captured)
    Declined = State(:declined)
    Voided = State(:voided)

    started Requested do
      command Capture => Captured
    end
    final Captured
    final Declined
    stopped Voided
  end

  class TripMachine < Sourced::Machine
    partition_by :trip_id

    Opened = State(:opened)
    Quoted = State(:quoted)
    Rejected = State(:rejected)
    Booked = State(:booked)
    AwaitingPayment = State(:awaiting_payment)
    PaymentFailed = State(:payment_failed)
    Paid = State(:paid)
    Shipped = State(:shipped)
    LegsDone = State(:legs_done)
    Done = State(:done)
    Cancelled = State(:cancelled)

    initial do
      command Open => Opened
    end

    state Opened do
      entry(Remind) { |_s, _evt| dispatch Remind }
      after(60 => Remind)
      command(Remind) { nil }
      command(Note => Noted) { |_s, _cmd| event Noted }
      command AddLeg, starts: LegMachine
      command Quote => Quoted | Rejected | nil do |_s, _cmd|
        event Quoted
      end
      children_done LegMachine => LegsDone
    end

    state Quoted do
      command Book => Booked
    end

    state Booked do
      region :payment do
        initial { command Pay => AwaitingPayment }
        state AwaitingPayment do
          start ChargeMachine do
            payload { |_s, _state| { charge_id: 'c1' } }
            on_done ChargeMachine::Captured => Paid, ChargeMachine::Declined => PaymentFailed
          end
        end
        state PaymentFailed do
          command Cancel => Cancelled
        end
        final Paid
      end
      region :shipping do
        initial { command Ship => Shipped }
        final Shipped
      end
      command Reopen => Opened
      done Done
    end

    final LegsDone
    final Rejected
    final Done
    final(Cancelled) { stops LegMachine }
  end

  # Handlers that start children, and a state that stops them.
  class StartingMachine < Sourced::Machine
    partition_by :trip_id

    initial { command Open => :opened }

    state :opened do
      command AddLeg, starts: LegMachine
      command(Quote => :quoted, starts: ChargeMachine | nil) { |_s, _cmd| nil; event :quoted }
      on(Settled => :quoted, starts: LegMachine) { |_s, _evt| start LegMachine, leg_id: 'l1'; event :quoted }
      command Cancel => :cancelled
    end

    state :quoted do
      children_done(LegMachine => :done, starts: ChargeMachine) { |_s| start ChargeMachine, charge_id: 'c1'; event :done }
    end

    final :done
    final(:cancelled) { stops LegMachine }
  end

  class TourMachine < Sourced::Machine
    partition_by :trip_id

    Reserving = State(:reserving)
    Confirmed = State(:confirmed)

    # Mounted twice, as two regions: one handle per state, at two paths.
    class SupplierMachine < Sourced::Machine::Part
      part_of TourMachine

      Holding = State(:holding)
      Held = State(:held)

      initial { command RequestHold => Holding }
      state Holding do
        command ConfirmHold => Held
      end
      final Held
    end

    # Starts at a compound state of its own.
    class PlanningMachine < Sourced::Machine::Part
      part_of TourMachine

      Finalised = State(:finalised)
    end

    class ItineraryMachine < Sourced::Machine::Part
      part_of PlanningMachine

      Outline = State(:outline)
      Agreed = State(:agreed)

      started Outline do
        command Agree => Agreed
      end
      state Agreed do
        command Revise => Outline
      end
    end

    class PlanningMachine
      started ItineraryMachine do
        command Finalise => Finalised
      end
      final Finalised
    end

    initial { command Open => PlanningMachine }
    state(PlanningMachine) { on_final PlanningMachine::Finalised => Reserving }
    state Reserving do
      region :hotel, SupplierMachine
      region :flights, SupplierMachine, on_final: { SupplierMachine::Held => Confirmed }
    end
    final Confirmed
  end

  RSpec.describe 'Sourced::Machine charts' do
    def t(name) = "machine_chart_test.#{name}"
    def message(klass, **extra) = klass.new(payload: { trip_id: 't1', **extra })

    def trip(*commands)
      TripMachine.new(trip_id: 't1').tap do |m|
        commands.each { |cmd| m.decide(cmd) }
      end
    end

    def at_awaiting_payment = trip(message(Open), message(Quote), message(Book), message(Pay))

    def finish_charge(trip, final)
      trip.evolve([ChargeMachine::Finished.new(payload: { trip_id: 't1', charge_id: 'c1', final: })])
      trip.__decide_eventless
      trip
    end

    # What a JSON round trip should give back: the same values, with String keys.
    def stringify(value)
      case value
      in Hash then value.to_h { |k, v| [k.to_s, stringify(v)] }
      in Array then value.map { |v| stringify(v) }
      else value
      end
    end

    # The hash with every status value blanked out, for comparing shapes.
    def shape(value)
      case value
      in Hash then value.to_h { |k, v| [k, k == :status ? :status : shape(v)] }
      in Array then value.map { |v| shape(v) }
      else :value
      end
    end

    describe '.to_h' do
      let(:chart) { TripMachine.to_h }

      it 'describes the machine and its root region' do
        expect(chart).to include(
          id: 'root', type: 'compound', initial: 'initial', machine: 'MachineChartTest::TripMachine',
          partition_by: ['trip_id'], start: nil, stop: nil, status: nil
        )
        expect(chart[:states].keys).to eq(%w[initial opened quoted booked legs_done rejected done cancelled])
      end

      it 'describes states and their transitions' do
        expect(chart[:states]['initial']).to include(id: 'initial', key: 'initial', type: 'initial')
        expect(chart[:states]['initial'][:on]).to eq(
          t(:open) => { kind: 'command', event: t(:open), label: 'Open', targets: ['opened'], outputs: [], optional: false, auto: true,
                        starts: [], starts_optional: false }
        )

        opened = chart[:states]['opened']
        expect(opened).to include(
          id: 'opened', key: 'opened', type: 'atomic', machine: 'MachineChartTest::TripMachine',
          entry: [{ dispatches: [t(:remind)], optional: false }], exit: [], after: [{ delay: 60, dispatches: [t(:remind)], optional: false }], on_done: nil, invoke: [], mounts: [], states: {}, status: nil,
          children_done: [{ id: 'machine_chart_test.leg_machine', targets: ['legs_done'], outputs: [], starts: [], starts_optional: false }]
        )
        expect(opened).not_to include(:message_type, :class)
        expect(opened[:on][t(:note)]).to include(targets: [], outputs: [Noted.type], optional: false, auto: false)
        expect(opened[:on][t(:remind)]).to include(targets: [], outputs: [], optional: true, auto: false)
        expect(opened[:on][t(:quote)]).to include(targets: %w[quoted rejected], optional: true, auto: false)
        expect(chart[:states]['done'][:type]).to eq('final')
      end

      it "describes regions, joins and states' children" do
        booked = chart[:states]['booked']
        expect(booked).to include(id: 'booked', type: 'parallel', on_done: 'done')
        payment = booked[:states]['payment']
        expect(payment).to include(id: 'booked.payment', key: 'payment', type: 'compound', initial: 'booked.payment.initial')
        expect(payment[:states].keys).to eq(%w[initial awaiting_payment payment_failed paid])
        expect(payment[:states]['awaiting_payment'][:id]).to eq('booked.payment.awaiting_payment')
        expect(payment[:states]['awaiting_payment'][:invoke]).to eq([
          { id: 'machine_chart_test.charge_machine', src: 'MachineChartTest::ChargeMachine',
            on_done: { 'captured' => 'booked.payment.paid', 'declined' => 'booked.payment.payment_failed' } }
        ])
        # A transition to an ancestor region's state is listed where it's taken
        expect(payment[:states]['payment_failed'][:on][t(:cancel)][:targets]).to eq(['cancelled'])
      end

      it 'describes children' do
        expect(chart[:children]).to eq([
          { id: 'machine_chart_test.leg_machine', machine: 'MachineChartTest::LegMachine', kind: 'spawn', state: nil,
            stop_on: ['cancelled'], status: nil },
          { id: 'machine_chart_test.charge_machine', machine: 'MachineChartTest::ChargeMachine', kind: 'invoke',
            state: 'booked.payment.awaiting_payment', stop_on: [], status: nil }
        ])
      end

      it 'starts a child machine at its start state, with its Stop' do
        chart = LegMachine.to_h
        expect(chart).to include(initial: 'added', start: 'added',
                                 stop: { event: 'machine_chart_test.leg_machine.machine.stop', label: 'Stop', targets: ['dropped'] })
        expect(chart[:states].keys).to eq(%w[added confirmed dropped])
      end

      it 'places a part mounted twice at two paths' do
        reserving = TourMachine.to_h[:states]['reserving']
        expect(reserving).to include(type: 'parallel', mounts: [
          { region: 'hotel', src: 'MachineChartTest::TourMachine::SupplierMachine', on_final: {} },
          { region: 'flights', src: 'MachineChartTest::TourMachine::SupplierMachine', on_final: { 'reserving.flights.held' => 'confirmed' } }
        ])
        hotel, flights = reserving[:states].values_at('hotel', 'flights')
        expect(hotel).to include(id: 'reserving.hotel', initial: 'reserving.hotel.initial')
        expect(flights).to include(id: 'reserving.flights', initial: 'reserving.flights.initial')
        expect(hotel[:states].keys).to eq(%w[initial holding held])
        expect(flights[:states].keys).to eq(%w[initial holding held])
        expect(hotel[:states]['holding']).to include(id: 'reserving.hotel.holding', machine: 'MachineChartTest::TourMachine::SupplierMachine')
        expect(hotel[:states]['holding'][:on][t(:confirm_hold)][:targets]).to eq(['reserving.hotel.held'])
        expect(flights[:states]['holding'][:on][t(:confirm_hold)][:targets]).to eq(['reserving.flights.held'])
      end

      it 'nests a compound start in a compound state' do
        planning = TourMachine.to_h[:states]['planning']
        expect(planning).to include(id: 'planning', type: 'compound', initial: 'planning.itinerary',
                                    mounts: [{ region: 'planning', src: 'MachineChartTest::TourMachine::PlanningMachine',
                                               on_final: { 'planning.finalised' => 'reserving' } }])
        expect(planning[:states].keys).to eq(%w[itinerary finalised])

        itinerary = planning[:states]['itinerary']
        expect(itinerary).to include(id: 'planning.itinerary', type: 'compound', initial: 'planning.itinerary.outline',
                                     machine: 'MachineChartTest::TourMachine::PlanningMachine')
        expect(itinerary[:on][t(:finalise)][:targets]).to eq(['planning.finalised'])
        expect(itinerary[:states].keys).to eq(%w[outline agreed])
        expect(itinerary[:states]['agreed']).to include(id: 'planning.itinerary.agreed', machine: 'MachineChartTest::TourMachine::ItineraryMachine')
        expect(itinerary[:states]['agreed'][:on][t(:revise)][:targets]).to eq(['planning.itinerary.outline'])
      end

      it "lists the children handlers start, and those a state stops" do
        chart = StartingMachine.to_h
        opened = chart[:states]['opened']
        leg, charge = 'machine_chart_test.leg_machine', 'machine_chart_test.charge_machine'

        expect(opened[:on][t(:add_leg)]).to include(targets: [], starts: [leg], starts_optional: false)
        expect(opened[:on][t(:quote)]).to include(targets: ['quoted'], starts: [charge], starts_optional: true)
        expect(opened[:on][t(:settled)]).to include(kind: 'event', targets: ['quoted'], starts: [leg], starts_optional: false)
        expect(opened[:on][t(:cancel)]).to include(starts: [], starts_optional: false)
        expect(chart[:states]['quoted'][:children_done]).to eq([{ id: leg, targets: ['done'], outputs: [], starts: [charge], starts_optional: false }])
        expect(chart[:states]['cancelled'][:stops]).to eq([leg])
        expect(opened[:stops]).to eq([])
        expect(chart[:children].map { |c| c.slice(:id, :kind, :stop_on) }).to contain_exactly(
          { id: leg, kind: 'spawn', stop_on: ['cancelled'] }, { id: charge, kind: 'spawn', stop_on: [] }
        )
      end

      it 'is JSON-serializable' do
        expect(JSON.parse(JSON.generate(chart))).to eq(stringify(chart))
        expect(JSON.parse(JSON.generate(TourMachine.to_h))).to eq(stringify(TourMachine.to_h))
      end
    end

    describe '#to_h' do
      it 'has the same shape as the definition, with statuses' do
        expect(shape(at_awaiting_payment.to_h)).to eq(shape(TripMachine.to_h))
      end

      it "fills in the machine's, regions' and states' status" do
        trip = at_awaiting_payment
        chart = trip.to_h
        booked = chart[:states]['booked']
        payment = booked[:states]['payment']

        expect(chart[:status]).to eq(
          active: true, current: 'booked', done: false,
          value: { 'booked' => { 'payment' => 'booked.payment.awaiting_payment', 'shipping' => 'booked.shipping.initial' } }
        )
        expect(chart[:states]['initial'][:status]).to eq(active: false, visited: true, entered_by: nil)
        expect(chart[:states]['opened'][:status]).to eq(active: false, visited: true, entered_by: nil)
        expect(chart[:states]['done'][:status]).to eq(active: false, visited: false, entered_by: nil)

        entered = trip.machine.entered_by
        expect(entered.transition).to have_attributes(trigger: t(:book), target: 'booked')
        expect(booked[:status]).to eq(
          active: true, visited: true,
          entered_by: { id: entered.id, type: t('trip_machine.booked'), at: entered.created_at.utc.iso8601(6) }
        )
        expect(payment[:status]).to eq(active: true, current: 'booked.payment.awaiting_payment', done: false)
        expect(payment[:states]['initial'][:status]).to include(active: false, visited: true)
        expect(booked[:states]['shipping'][:states]['initial'][:status]).to include(active: true, visited: true)
      end

      it "clears a region's visited states when its parent state is re-entered" do
        trip = finish_charge(at_awaiting_payment, 'declined')
        payment = trip.to_h[:states]['booked'][:states]['payment']
        expect(payment[:states]['awaiting_payment'][:status]).to include(visited: true)
        expect(payment[:status]).to include(current: 'booked.payment.payment_failed')

        [Reopen, Quote, Book].each { |klass| trip.decide(message(klass)) }
        payment = trip.to_h[:states]['booked'][:states]['payment']
        expect(payment[:states]['awaiting_payment'][:status]).to include(active: false, visited: false)
        expect(payment[:states]['payment_failed'][:status]).to include(active: false, visited: false)
        expect(payment[:status]).to eq(active: true, current: 'booked.payment.initial', done: false)
      end

      it 'keeps where an inactive region was left' do
        trip = finish_charge(at_awaiting_payment, 'declined')
        trip.decide(message(Cancel))
        payment = trip.to_h[:states]['booked'][:states]['payment']
        expect(payment[:status]).to eq(active: false, current: 'booked.payment.payment_failed', done: false)
        expect(trip.to_h[:status]).to include(done: true, value: 'cancelled')
      end

      it 'reflects what a decision just appended' do
        trip = trip(message(Open))
        trip.decide(message(Quote))                     # the block chooses with to
        expect(trip.to_h[:status][:current]).to eq('quoted')

        trip.decide(message(Book))                      # blockless: its only target
        expect(trip.to_h[:status][:current]).to eq('booked')
      end

      it "has no current position for a child machine that hasn't started" do
        expect(LegMachine.new(trip_id: 't1', leg_id: 'l1').to_h[:status]).to eq(active: true, current: nil, done: false, value: nil)
      end

      it "lists children's instances" do
        trip = trip(message(Open), message(AddLeg, leg_id: 'l1'), message(AddLeg, leg_id: 'l2'))
        trip.evolve([LegMachine::Finished.new(payload: { trip_id: 't1', leg_id: 'l1', final: 'confirmed' })])
        legs = trip.to_h[:children].find { |c| c[:id] == 'machine_chart_test.leg_machine' }
        expect(legs[:status]).to eq(instances: [
          { keys: { 'leg_id' => 'l1' }, state: 'confirmed', final: true },
          { keys: { 'leg_id' => 'l2' }, state: 'added', final: false }
        ])
      end

      it "fills in a nested compound start's status" do
        tour = TourMachine.new(trip_id: 't1')
        tour.decide(message(Open))
        chart = tour.to_h
        expect(chart[:status]).to include(current: 'planning', value: { 'planning' => { 'planning.itinerary' => 'planning.itinerary.outline' } })

        itinerary = chart[:states]['planning'][:states]['itinerary']
        expect(itinerary[:status]).to include(active: true, visited: true)
        expect(itinerary[:states]['outline'][:status]).to include(active: true, visited: true)
        expect(itinerary[:states]['agreed'][:status]).to include(active: false, visited: false)

        tour.decide(message(Agree))
        itinerary = tour.to_h[:states]['planning'][:states]['itinerary']
        expect(itinerary[:states]['agreed'][:status]).to include(active: true)
        expect(tour.to_h[:status][:value]).to eq('planning' => { 'planning.itinerary' => 'planning.itinerary.agreed' })
      end

      it 'fills in each placement of a part mounted twice' do
        tour = TourMachine.new(trip_id: 't1')
        [Open, Finalise, RequestHold].each { |klass| tour.decide(message(klass)) }
        expect(tour.to_h[:status][:value]).to eq(
          'reserving' => { 'hotel' => 'reserving.hotel.holding', 'flights' => 'reserving.flights.holding' }
        )

        tour.decide(message(ConfirmHold))
        expect(tour.to_h[:status]).to include(current: 'confirmed', done: true)
        reserving = tour.to_h[:states]['reserving']
        expect(reserving[:states]['hotel'][:status]).to eq(active: false, current: 'reserving.hotel.held', done: true)
        expect(reserving[:states]['flights'][:status]).to eq(active: false, current: 'reserving.flights.held', done: true)
      end

      it 'is JSON-serializable' do
        trip = at_awaiting_payment
        expect(JSON.parse(JSON.generate(trip.to_h))).to eq(stringify(trip.to_h))
      end
    end

    describe '.to_mermaid' do
      it "notes data-only starts on an initial position: the root's as an initial state, a region's on its composite" do
        leg = LegMachine
        root = Class.new(Sourced::Machine) do
          def self.name = 'MachineChartTest::InitialNotes'
          partition_by :trip_id
          initial do
            command AddLeg, starts: leg
            command Open => :opened
          end
          state :opened do
            region :legs do
              initial { command AddLeg, starts: leg }
            end
          end
        end

        expect(root.to_mermaid).to eq(<<~MERMAID.chomp)
          stateDiagram-v2
            state "initial" as initial
            state "opened" as opened
            [*] --> initial
            initial --> opened : Open
            note right of initial
              AddLeg / starts LegMachine
            end note
            note right of opened
              AddLeg / starts LegMachine
            end note
        MERMAID
      end

      it "labels handlers' edges with what they start, and notes data-only starts and stops" do
        expect(StartingMachine.to_mermaid).to eq(<<~MERMAID.chomp)
          stateDiagram-v2
            state "opened" as opened
            state "quoted" as quoted
            state "done" as done
            state "cancelled" as cancelled
            [*] --> opened : Open
            opened --> quoted : Quote / starts ChargeMachine | nil
            opened --> cancelled : Cancel
            opened --> quoted : on Settled / starts LegMachine
            quoted --> done : children_done LegMachine / starts ChargeMachine
            done --> [*]
            cancelled --> [*]
            note right of opened
              AddLeg / starts LegMachine
            end note
            note right of cancelled
              stops LegMachine
            end note
        MERMAID
      end

      it 'draws a part mounted twice once per region, and a nested compound start' do
        expect(TourMachine.to_mermaid).to eq(<<~MERMAID.chomp)
          stateDiagram-v2
            state "planning" as planning {
              state "itinerary" as planning_itinerary {
                state "outline" as planning_itinerary_outline
                state "agreed" as planning_itinerary_agreed
                [*] --> planning_itinerary_outline
                planning_itinerary_outline --> planning_itinerary_agreed : Agree
                planning_itinerary_agreed --> planning_itinerary_outline : Revise
              }
              state "finalised" as planning_finalised
              [*] --> planning_itinerary
              planning_itinerary --> planning_finalised : Finalise
              planning_finalised --> [*]
            }
            state "reserving" as reserving {
              state "hotel" as reserving_hotel {
                state "holding" as reserving_hotel_holding
                state "held" as reserving_hotel_held
                [*] --> reserving_hotel_holding : RequestHold
                reserving_hotel_holding --> reserving_hotel_held : ConfirmHold
                reserving_hotel_held --> [*]
              }
              --
              state "flights" as reserving_flights {
                state "holding" as reserving_flights_holding
                state "held" as reserving_flights_held
                [*] --> reserving_flights_holding : RequestHold
                reserving_flights_holding --> reserving_flights_held : ConfirmHold
                reserving_flights_held --> [*]
              }
            }
            state "confirmed" as confirmed
            [*] --> planning : Open
            planning_finalised --> reserving : on_final
            reserving_flights_held --> confirmed : on_final
            confirmed --> [*]
        MERMAID
      end
    end
  end
end
