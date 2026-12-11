# frozen_string_literal: true

# Expected transitions for machine specs:
#
#   moved(OrderMachine, 'order.place', from: 'initial', to: 'placed', entered: %w[placed], order_id: 'o1')
module MachineHelpers
  # A message's own metadata (its transition, for a state event).
  def local_metadata(message) = message.metadata[Sourced::Message::LOCAL_METADATA_KEY]

  # A child's +Started+, as its parent's start appends it: +payload+ is the
  # child's keys, +input+ and +parent_state+.
  def started(child, to:, entered: [to], **payload)
    child::Started.new(
      payload:,
      metadata: Sourced::Machine::Transitional.metadata(trigger: 'start', source: 'initial', target: to, exited: [], entered:)
    )
  end

  # The event +machine+ appends for a transition to the state at +to+, as
  # a decision would build it. +exited+ defaults to none, +entered+ to the
  # target alone.
  def moved(machine, trigger, from:, to:, exited: [], entered: [to], **keys)
    klass = machine.tree.node_at(to).key
    klass.new(
      payload: keys,
      metadata: Sourced::Machine::Transitional.metadata(trigger:, source: from, target: to, exited:, entered:)
    )
  end
end
