# Sourced — Stream-less Event Sourcing

Sourced is a Ruby library for aggregateless, stream-less event sourcing. Events go into a flat, globally-ordered log. Consistency context is assembled dynamically by querying relevant facts via key-value pairs extracted from event payloads, rather than being pre-assigned to fixed streams.

[![Ruby Users Forum](https://img.shields.io/discourse/topics?server=https%3A%2F%2Fwww.rubyforum.org&style=flat&logo=discourse&label=Ruby%20Users%20Forum)](https://www.rubyforum.org/tag/sourced)

## Core Concepts

- **No streams or aggregates** — all messages share a single append-only log with auto-increment positions.
- **Partitioning by attributes** — reactors declare which payload attributes define their consistency boundary (e.g. `partition_by :course_id`). The store uses these to build the selectors it reads and to claim work.
- **Decide → Evolve → React** — reactors handle commands, evolve context from history, and react to events.
- **Optimistic concurrency** — reads return a `ConsistencyGuard` that detects conflicting writes at append time.

A student enrols in a course from a form, a read model keeps the course roster, and an automation notifies the student:

```mermaid
eventmodeling

tf 01 ui EnrolmentForm [[EnrolmentForm]]
tf 02 cmd EnrolStudent [[EnrolStudent]]
tf 03 evt StudentEnrolled [[StudentEnrolled]]
tf 04 rmo CourseRoster [[CourseRoster]]
tf 05 pcr StudentNotifier
tf 06 cmd NotifyStudent [[NotifyStudent]]
tf 07 evt StudentNotified [[StudentNotified]]

data EnrolmentForm {
  course_id: 'c1'
  student_id: 's1'
}

data EnrolStudent {
  course_id: 'c1'
  student_id: 's1'
}

data StudentEnrolled {
  course_id: 'c1'
  student_id: 's1'
}

data CourseRoster {
  course_id: 'c1'
  students: ['s1']
}

data NotifyStudent {
  student_id: 's1'
}

data StudentNotified {
  student_id: 's1'
}
```

In Sourced, a [Decider](#deciders) handles `EnrolStudent` and appends `StudentEnrolled` to the log, a [projector](#projectors) evolves the `CourseRoster` read model from it, and the projector's [reaction](#reactions) dispatches `NotifyStudent`, which another reactor handles in turn.

## Messages

Messages have no `stream_id` or `seq` — they get a global `position` when stored.

```ruby
# Define base classes for your domain (optional but recommended)
class MyEvent < Sourced::Event; end
class MyCommand < Sourced::Command; end

# Define typed messages with payload attributes
CreateCourse = MyCommand.define('courses.create') do
  reference :course_id, String
  attribute :course_name, String
end

CourseCreated = MyEvent.define('courses.created') do
  reference :course_id, String
  attribute :course_name, String
end
```

Attributes are declared with **native Ruby types**. The store's codec turns values into
JSON and back:

```ruby
CourseScheduled = MyEvent.define('courses.scheduled') do
  reference :course_id, String
  attribute :starts_on, Date         # stored as "2026-01-02"
  attribute :published_at, Time      # stored as ISO 8601, microseconds kept
  attribute :level, Types::Symbol    # stored as "beginner"
  attribute :price, Types::Decimal   # stored as "19.99", precision kept
end

event = CourseScheduled.new(payload: { starts_on: Date.new(2026, 1, 2), ... })
store.append(event)

messages, = store.read(Sourced::Selector[CourseScheduled].by(:course_id).bind(course_id: 'c1'))
messages.first.payload.starts_on   # => #<Date 2026-01-02>
```

See [Codecs](#codecs) for the types covered out of the box and how to add your own.

### References

The store indexes a message by its payload's **references**: the attributes that point at something, which reactors partition by and selectors read with. Other attributes (text, dates, amounts) are payload only.

```ruby
DoSomething = MyCommand.define('do.something') do
  attribute :user_id, Types::UUID::V4               # a reference: UUIDs always are
  attribute :account_name, Types::String.reference  # a reference
  reference :region, String                         # the same, shorter
  reference? :seq, Integer                          # optional
  attribute :amount, Integer                        # not a reference
end

DoSomething.reference_attribute_names # => [:user_id, :account_name, :region, :seq]
```

References are Strings or Integers (nil allowed): `.reference` raises `Sourced::Message::ReferenceTypeError` for other types. A selector part keyed by an attribute that isn't a reference reads nothing, so the partition keys a reactor's messages declare must be references, which `PartitionSchema.check!` enforces when the reactor is registered. Messages defined with a reactor's `Command` / `Event` helpers declare its partition keys as references. Tags are indexed too, except for message types an id-partitioned queue handles, which are indexed by message id.

### Message features

- **Auto-generated UUIDs** for `id`, `causation_id`, and `correlation_id`
- **Causal tracing** via `#correlate(other_message)` — sets `causation_id` and `correlation_id`
- **Indexed references** — `#extracted_keys` returns `[["course_id", "c1"]]` from the payload's [references](#references) and tags, used by the store to index messages for querying
- **Registry** — `Sourced::Message.registry` indexes defined types. Use `.from(type: "courses.created", payload: {...})` to instantiate from a type string.
- **Typed payloads** — Plumb/Types DSL for attribute coercion and validation

## Store

`Sourced::Store` is an SQLite-backed store (via Sequel) providing the flat message log, key-pair indexing, and consumer group management.

```ruby
require 'sequel'

db = Sequel.sqlite('my_app.db')
store = Sourced::Store.new(db)
store.install!                 # creates the tables and sets WAL mode (idempotent; apps use a migration, see Database setup)
store.message_codec.compile!   # what Sourced does when it boots
```

### Appending messages

```ruby
cmd = CreateCourse.new(payload: { course_id: 'c1', course_name: 'Algebra' })
position = store.append(cmd)  # returns the assigned position
```

### Reading with selectors

A `Sourced::Selector` describes what to read: message types, the partition keys
that scope them, and the values bound to those keys. A message of one of the
types is selected when every one of the keys it carries (in its payload or tags)
has the bound value, so a message carrying only some of the keys is read into
every partition sharing them.

```ruby
# The messages for course c1
selector = Sourced::Selector[CourseCreated, StudentEnrolled].by(:course_id).bind(course_id: 'c1')

result = store.read(selector)
result.messages  # => [PositionedMessage, ...]
result.guard     # => ConsistencyGuard (for optimistic concurrency)
```

Selectors are frozen values and compose with `+`, which reads what either side
selects, even with different keys. One read and one guard cover them all:

```ruby
selector = Sourced::Selector[CourseCreated].by(:course_id) +
           Sourced::Selector[UserRegistered].by(:user_id)

store.read(selector.bind(course_id: 'c1', user_id: 'u1'))
```

`bind` ignores values for keys a selector doesn't have, and can be called in
steps. `by` and `Selector[]` also take values, scoping and binding in one go:
`Sourced::Selector[CourseCreated, StudentEnrolled, course_id: 'c1']` is
`Sourced::Selector[CourseCreated, StudentEnrolled].by(course_id: 'c1')`, which is
the first example's `.by(:course_id).bind(course_id: 'c1')`. Reading a selector with a key that has no value raises
`Sourced::Selector::UnboundKeyError`: to read every value of a key, leave it
out of `by`. A selector without keys (`Sourced::Selector[CourseCreated]`) reads
every message of its types.

### Optimistic concurrency

```ruby
result = store.read(selector)

# ... later, append with conflict detection
store.append(new_events, guard: result.guard)
# raises Sourced::ConcurrentAppendError if conflicting messages
# were appended after the read
```

### Delayed messages

Scheduling is transparent: stamp a message with a future time via `#at(time)` and just `append` it. `append` is the single write path — a message dated in the future is deferred to a separate `sourced_scheduled_messages` table and promoted into the main log when its time passes; a message dated now or in the past is appended immediately.

```ruby
cmd = SendReminder.new(payload: { course_id: 'c1' }).at(Time.now + 3600)
store.append(cmd)  # created_at in the future → deferred, not appended for immediate consumption

# Normally the scheduled_messages.poller component promotes due messages
# automatically. In tests or scripts, do it manually:
store.update_schedule!  # => number of messages promoted
```

There is no separate scheduling method — appending a future-dated message *is* scheduling it. In a reaction handler, `dispatch(Cmd, ...).at(time)` produces a future-dated message, so the same `append` pipeline schedules it — see [Reactions](#reactions).

### Browsing the global log

`read_all` paginates the entire message log, or only what a selector selects (`store.read_all(Sourced::Selector[CourseCreated], limit: 20)`). It returns a `ReadAllResult` with `messages` and `last_position` (the current max position in the store), so clients know whether more pages exist.

```ruby
# First page (default limit: 50, ascending order)
result = store.read_all(limit: 20)
result.messages       # => [PositionedMessage, ...]
result.last_position  # => 100 (max position in the store)

# Next page — pass the last message's position as cursor
result = store.read_all(from_position: result.messages.last.position, limit: 20)

# Check if there are more pages
has_more = result.messages.any? && result.messages.last.position < result.last_position

# Destructuring is also supported
messages, last_position = store.read_all(limit: 20)
```

Use `order: :desc` for reverse-chronological browsing (newest first). Pagination works the same way — `from_position` fetches messages *before* the given position.

```ruby
result = store.read_all(order: :desc, limit: 20)

# Next page of older messages
result = store.read_all(from_position: result.messages.last.position, order: :desc, limit: 20)
```

#### Iterating all messages with `to_enum`

`ReadAllResult#to_enum` returns a lazy `Enumerator` that transparently fetches subsequent pages as you iterate, using the same `order` and `limit` from the original query.

```ruby
# Iterate all messages in pages of 50
store.read_all(limit: 50).to_enum.each do |msg|
  puts "#{msg.position}: #{msg.type}"
end

# Works with Enumerable methods
store.read_all(order: :desc, limit: 100).to_enum.map(&:type)

# Supports lazy enumeration — stops fetching pages once satisfied
store.read_all(limit: 20).to_enum.lazy.select { |m|
  m.type == 'courses.created'
}.first(5)
```

## Reactors

Sourced provides four reactor base classes that share the same lifecycle (claim → evolve → handle → append → ack) and the same consumer-group machinery:

- [Deciders](#deciders) — handle commands, enforce invariants, produce events
- [Projectors](#projectors) — build read models by consuming events, and persist them
- [Durable workflows](#durable-workflows) — imperative orchestrations whose steps are memoised across re-entries
- [Machines](#machines) — statecharts: commands accepted per state, parallel regions, timers and child machines

Any reactor can produce follow-up messages via [Reactions](#reactions), and run side effects via [Sync and after-sync blocks](#sync-and-after-sync-blocks).

### Deciders

Deciders handle commands, enforce invariants, and produce events. They rebuild context from event history before each decision.

```ruby
class CourseDecider < Sourced::Decider
  # Defines the consistency boundary
  partition_by :course_name

  # Initial context factory (takes no arguments)
  context do
    { name_taken: false }
  end

  # Evolve context from events (rebuilds history).
  # Evolve blocks run in the reactor's projection, not the reactor itself:
  # see Projectors below.
  evolve CourseCreated do |context, _event|
    context[:name_taken] = true
  end

  # Command handler — enforce invariants, then produce events
  command CreateCourse => CourseCreated do |context, cmd|
    raise "Course '#{cmd.payload.course_name}' already exists" if context[:name_taken]

    event CourseCreated,
      course_id: cmd.payload.course_id,
      course_name: cmd.payload.course_name
  end
end
```

A command declares what its handler may emit: `command Cmd => Event`, a union (`=> Created | Rejected`), and `| nil` when it may emit nothing. Emitting anything else raises `Sourced::Decider::UndeclaredEventError`, as does emitting nothing without `| nil`.

```ruby
command AddItem => ItemAdded | ItemRejected do |context, cmd|
  if context[:closed]
    event ItemRejected, cart_id: cmd.payload.cart_id
  else
    event ItemAdded, cart_id: cmd.payload.cart_id, sku: cmd.payload.sku
  end
end
```

#### Reading history through a selector

A Decider can read its history through a [Selector](#reading-with-selectors) instead of an inline projector: its handlers then get the partition's messages of the selector's types, in order.

```ruby
class Carts < Sourced::Decider
  partition_by :cart_id

  evolve Sourced::Selector[CartStarted, ItemAdded, CartCheckedOut]

  command AddItem => ItemAdded do |history, cmd|
    event ItemAdded, cart_id: cmd.payload.cart_id, sku: cmd.payload.sku
  end
end
```

#### Asserting history

`Sourced::Assertion` builds quick predicates over a list of messages, by type, for a handler to check the history it got and emit a domain error event when a rule doesn't hold. `Assertion[...]` takes the built-ins, all of which must hold:

| | holds when the history |
|---|---|
| `Assertion[A, B]` | includes A and B |
| `Assertion[A..]` | starts with A |
| `Assertion[..A]` | ends with A |
| `Assertion[A.., ..B]` | starts with A and ends with B |
| `Assertion[]` | is empty |

A range with both ends, or an exclusive one (`A...`), raises `ArgumentError`; Ruby can't build `A..B` for two event classes anyway.

`+` is *and*, `-` is *and not*, `|` is *or* and `~` is *not*. The built-ins are also named: `is_empty`, `includes(T)`, `excludes(T)`, `starts_with(T)` and `ends_with(T)`, and all but `is_empty` chain as *and*: `Assertion.includes(A).includes(B).ends_with(C)`. `holds?(history)` evaluates one, and so does `===`, for `case` / `when`.

```ruby
Open = Sourced::Assertion[CartStarted] - Sourced::Assertion[..CartCheckedOut] # not checked out, or reopened since

class Carts < Sourced::Decider
  partition_by :cart_id

  evolve Sourced::Selector[CartStarted, ItemAdded, CartCheckedOut, CartReopened]

  command AddItem => ItemAdded | ItemRejected do |history, cmd|
    next event(ItemRejected, cart_id: cmd.payload.cart_id, reason: 'cart not open') unless Open === history

    event ItemAdded, cart_id: cmd.payload.cart_id, sku: cmd.payload.sku
  end
end
```

The rejection is a declared output, so it's in the log for other reactors to react to, and in the Topology. An assertion takes an Array of messages (a selector source's context), and raises `ArgumentError` for anything else, ex. an inline projector's context. It isn't a source: `evolve` takes selectors and projectors only.

#### Single-command decisions

For a boundary of its own per command, `Sourced::Decider(source, Command => outputs) { }` builds a Decider that decides just that command. Its consumer group is the command's type, its partition keys are the source selector's (chain `.partition_by(...)` for a source without keys), and the block is its handler:

```ruby
AddItem = Sourced::Decider(
  Sourced::Selector[CartStarted, ItemAdded, CartCheckedOut].by(:cart_id),
  AddItemToCart => ItemAdded
) do |history, cmd|
  event ItemAdded, cart_id: cmd.payload.cart_id, sku: cmd.payload.sku
end

Reserve = Sourced::Decider(StockProjector, ReserveStock => StockReserved | ReservationRejected) do |stock, cmd|
  # ...
end.partition_by(:sku)

Sourced.register(AddItem)
```

Without a source, the block takes only the command (as any one-argument `command` block does), and without partition keys the decision is an id-partitioned queue.

#### Partition schemas and reactor messages

`partition_by` keys are Strings unless typed: `partition_by :order_id, item_id: Types::Integer`. `Command` and `Event` define messages typed `"<message_prefix>.<name>"` (the prefix defaults to the `group_id`, so `Shop::Orders` gives `shop.orders`; declare `message_prefix 'orders'` to keep stored types stable across renames), with the partition keys declared before the block's attributes:

```ruby
class Orders < Sourced::Decider
  partition_by :order_id, item_id: Types::Integer

  AddItem = Command(:add_item) do   # 'orders.add_item', with order_id and item_id
    attribute :quantity, Integer
  end

  ItemAdded = Event(:item_added) do
    attribute :quantity, Integer
  end
end
```

`partition_by`, `consumer_group` and `message_prefix` must come before the first `Command` / `Event`.

Hand-defined messages work too, and every handled message is checked against the schema when the reactor is registered with a Router (and by the GWT test helpers), raising `Sourced::DefinitionError`:

- commands, reactions, a Decider's declared outputs and a machine's `on` events must declare every key, as required attributes;
- other evolved events must declare at least one key: the store reads a message into a partition when the keys it declares match, so events carrying some of the keys are fine;
- each declared key must be the schema's type or a stricter one (`String.present` passes for `String`; `Integer` doesn't);
- at least one handled message must declare every key, or no partition is ever created.

#### Synchronous command handling

`Sourced.handle!` loads history, runs the decider, and appends the command + events in one call and one transaction. The stored command is marked as handled by the decider's consumer group (`metadata[:handled_by]`), so its workers skip it but still claim the events it produced and run reactions to them. Designed for web controllers. It uses `Sourced.store`, so Sourced must be started (or pass `store:`).

```ruby
cmd = CreateCourse.new(payload: { course_id: 'c1', course_name: 'Algebra' })
cmd, decider, events = Sourced.handle!(CourseDecider, cmd)

if cmd.valid?
  # Success — events were appended
else
  # Validation failure — cmd.errors has details
end
```

Raises `Sourced::ConcurrentAppendError` on conflicts, or `RuntimeError` on domain invariant violations (e.g. "Course already exists"). For a reactor registered with `Sourced.register` whose consumer group isn't in the store yet (Sourced not started, or a `store:` it isn't registered in), it raises `Sourced::ConsumerGroupNotRegisteredError` without appending the command: silently not advancing the offset would have a worker decide the command again later. A command the decider doesn't handle in its current state raises `Sourced::CommandNotHandledError` without appending anything.

`Decider.call(history, command)` decides without a store, for specs and scripts: it evolves `history` (messages, or a `ReadResult`), refuses as `handle!` does, and returns the events.

```ruby
Carts.call([cart_started], AddItem.new(payload: { cart_id: 'c1', sku: 'apple' })) # => [ItemAdded]
```

#### CommandContext

`Sourced::CommandContext` is a factory for building Sourced commands from raw Hash attributes (e.g. HTTP params), injecting defaults like `metadata`.

```ruby
# In a web controller, build a context with shared metadata
ctx = Sourced::CommandContext.new(
  metadata: { user_id: session[:user_id] }
)

# Build from a type string + payload hash (e.g. from JSON params)
cmd = ctx.build(type: 'courses.create', payload: { course_id: 'c1', course_name: 'Algebra' })
cmd.metadata[:user_id] # => session[:user_id]

# Or pass an explicit command class
cmd = ctx.build(CreateCourse, payload: { course_id: 'c1', course_name: 'Algebra' })
```

String keys are automatically symbolized, so `ctx.build('type' => '...', 'payload' => { ... })` works too.

##### Callback hooks (`on` and `any`)

Subclass `CommandContext` and register class-level hooks to enrich or transform commands at build time — e.g. injecting session data or adding metadata from the request scope.

- **`on(MessageClass, ...)`** — runs for one or more command types. Multiple `on` calls for the same class accumulate (all blocks run in registration order).
- **`any`** — runs for all commands (multiple blocks allowed, executed in order)

Both receive the `app` scope and the command, and must return the (possibly modified) command. `on` blocks run before `any` blocks. Blocks are evaluated in the context of the `CommandContext` instance, so they can call private helper methods defined on the subclass.

```ruby
class AppCommandContext < Sourced::CommandContext
  # Enrich a specific command with data from the app scope
  on CreateCourse do |app, cmd|
    cmd.with_payload(created_by: app.current_user.id)
  end

  # Same block for multiple command types
  on EnrolStudent, DropStudent do |app, cmd|
    cmd.with_metadata(campus: app.current_campus)
  end

  # Additional block for EnrolStudent — both blocks run in order
  on EnrolStudent do |app, cmd|
    cmd.with_metadata(enrolment_source: 'web')
  end

  # Add metadata to every command
  any do |app, cmd|
    cmd.with_metadata(
      request_id: app.request_id,
      session_id: app.session_id
    )
  end
end
```

Pass the request-scoped `app` object at construction time:

```ruby
# In a web controller
ctx = AppCommandContext.new(
  metadata: { user_id: session[:user_id] },
  app: self  # e.g. Sinatra app instance, Rack env wrapper, etc.
)

cmd = ctx.build(type: 'courses.create', payload: { course_id: 'c1', course_name: 'Algebra' })
cmd.metadata[:request_id]  # => set by the `any` hook
```

`app` defaults to `nil`, so existing callers without hooks are unaffected. Hooks are inherited by subclasses.

Since blocks run in instance context, you can extract shared logic into private methods:

```ruby
class AppCommandContext < Sourced::CommandContext
  on CreateCourse do |app, cmd|
    cmd.with_metadata(user_id: build_user_id(app))
  end

  private

  def build_user_id(app)
    "user-#{app.session_id}"
  end
end
```

##### Scoping to a command subset

By default, `CommandContext` looks up types in `Sourced::Command.registry`. Pass a `scope:` to restrict lookups to a specific command subclass — attempts to build commands outside the scope raise `Sourced::Message::UnknownMessageError`.

```ruby
class PublicCommand < Sourced::Command; end

CreateCourse = PublicCommand.define('courses.create') do
  reference :course_id, String
  attribute :course_name, String
end

# Only PublicCommand subclasses are allowed
ctx = Sourced::CommandContext.new(scope: PublicCommand)
ctx.build(type: 'courses.create', payload: { ... })  # OK
ctx.build(type: 'admin.delete_all', payload: {})      # raises Sourced::Message::UnknownMessageError
```

#### Loading a decider's context

```ruby
decider, read_result = Sourced.load(CourseDecider, course_name: 'Algebra')
decider.context  # => { name_taken: true }
```

For partitions with long histories, a Decider can store its context every so often, so claims read only the history after it: see [Decider snapshots](#decider-snapshots).

### Projectors

`Sourced::Projector` reactors build read models: for each partition they claim, they run their [inline projector](#inline-projectors) over the claimed events and persist the projection. Two flavours:

#### EventSourced projector

Rebuilds context from full history on every batch (like deciders).

```ruby
class CourseCatalogReadModel < Sourced::Projector::EventSourced
  partition_by :course_id

  context do
    { course_id: nil, course_name: nil, students: [] }
  end

  evolve CourseCreated do |context, event|
    context[:course_id] = event.payload.course_id
    context[:course_name] = event.payload.course_name
  end

  evolve StudentEnrolled do |context, event|
    context[:students] << event.payload.student_id
  end

  # Sync block runs within the store transaction after evolving
  sync do |context:, messages:, **|
    next unless context[:course_id]
    # Write projection to disk, database, cache, etc.
    File.write("projections/#{context[:course_id]}.json", context.to_json)
  end

  # After-sync block runs after the transaction commits.
  # Use for side effects that should only happen on successful commit
  # (e.g. sending emails, HTTP calls, pushing to external queues).
  after_sync do |context:, messages:, **|
    NotificationService.notify("Course #{context[:course_name]} updated")
  end
end
```

#### StateStored projector

Loads persisted context via the `load_context` block, evolves only new (unprocessed) messages on top of it. `load_context` runs in the reactor's scope, so it can read your storage; when it returns `nil`, the `context` block builds the initial context.

```ruby
class MyReadModel < Sourced::Projector::StateStored
  partition_by :course_id

  context do
    { course_id: nil, students: [] }
  end

  # Load existing context from your storage
  load_context do |partition_values|
    MyDB.find(partition_values[:course_id])
  end

  evolve StudentEnrolled do |context, event|
    context[:course_id] = event.payload.course_id
    context[:students] << event.payload.student_id
  end

  sync do |context:, messages:, **|
    MyDB.upsert(context)
  end
end
```

### Durable workflows

`Sourced::DurableWorkflow` models long-running, side-effect-heavy workflows as an imperative `execute` method whose steps are memoised across re-entries. A workflow instance is identified by a `workflow_id` (auto-assigned) which doubles as its partition key.

Subclassing `DurableWorkflow` auto-registers a full lifecycle event set (`WorkflowStarted`, `StepStarted`, `StepComplete`, `StepFailed`, `ContextUpdated`, `WaitStarted`, `WaitEnded`, `WorkflowComplete`, `WorkflowFailed`) under the class name.

```ruby
class GreetingTask < Sourced::DurableWorkflow
  def execute(name)
    ip = resolve_ip
    location = geolocate(ip)
    "Hello #{name}, your IP is #{ip} and its location is #{location}"
  end

  durable def resolve_ip
    IPResolver.resolve
  end

  def geolocate(ip)
    Geolocator.locate(ip)
  end
  # retry the step up to 3 times before failing the workflow
  durable :geolocate, retries: 3
end
```

`durable` wraps a method so its result is memoised (via `StepComplete` events) and its failures are recorded (`StepFailed`). Re-entering `execute` replays past steps from memory instead of re-running their side effects. The `durable def foo; ...; end` form works because `def` returns the method's symbol.

#### Starting and observing a workflow

```ruby
# Register the workflow so the Dispatcher drives it forward
Sourced.register(GreetingTask)

# Start a new run — appends WorkflowStarted and returns a Waiter
waiter = GreetingTask.execute('Ada', store: Sourced.store)
waiter.workflow_id  # => "workflow-<uuid>"

# Block until the workflow reaches a terminal state (:complete or :failed)
instance = waiter.wait(timeout: 30)
instance.status  # => :complete
instance.output  # => "Hello Ada, your IP is ... and its location is ..."
```

#### Rehydrating from the store

```ruby
instance = GreetingTask.load('workflow-abc-123')
instance.status   # => :started | :complete | :failed
instance.context  # => hash set via the `context` DSL
```

#### Initial context

```ruby
class IndexPages < Sourced::DurableWorkflow
  context do
    { visited: [] }
  end

  def execute(urls)
    urls.each { |u| fetch(u) }
  end

  durable def fetch(url)
    # ... returns parsed page
    context[:visited] << url
  end
end
```

The `context` block runs once per replay and seeds `#context`, which is persisted as `ContextUpdated` events whenever it changes.

#### Waiting inside a workflow

Inside `execute`, `wait(seconds)` suspends the run by appending `WaitStarted` with an `at:` time. The `ScheduledMessagePoller` resumes the workflow by promoting the corresponding `WaitEnded` when the time elapses.

```ruby
def execute
  notify_started
  wait(300)          # sleep for 5 minutes
  notify_finished
end
```

### Inline projectors

A reactor's `context` and `evolve` declarations define an inline projector, a `Sourced::Projector::Inline` subclass: the definition of how a projection, a plain in-memory object, builds context from events. An inline projector knows nothing about stores, partitions, commands or side effects. A reactor's inline projector is `Reactor.projector`, and its built-up projection is `reactor.projection`. Evolve blocks run in the projection's scope, so they can't reach the reactor's methods or collaborators, such as a database.

A projection's context is a function of the events it evolves. The `context` block takes no arguments: identifying values, such as a cart's id, come from the events, so set them in `evolve` blocks, or once in a `before_evolve` block (below) when any of several events can come first. A `context` block that declares arguments (`context { |values| ... }`, even `|_|`) raises `ArgumentError` when the class loads.

An inline projector can also be its own class, unit-tested on its own and shared between reactors:

```ruby
class CartProjector < Sourced::Projector::Inline
  context do
    { cart_id: nil, items: [] }
  end

  evolve ItemAdded do |context, event|
    context[:cart_id] = event.payload.cart_id
    context[:items] << event.payload.item_id
  end
end

projection = CartProjector.new
projection.evolve([item_added])
projection.context # => { cart_id: 'c1', items: ['i1'] }
```

Handlers (`evolve`, `reaction`, `command`) are declared for a message class, or for anything whose `to_message_class` returns one (a machine part stands for its `Part::State`); anything else raises `ArgumentError`. Messages are dispatched by `message.to_message.class`, so a wrapper that implements `#to_message` reaches the wrapped message's handler, and the handler receives the wrapper.

`before_evolve` runs a block before the handler of every event the projection handles (events without a handler are still skipped), for changes common to all of them:

```ruby
class CartProjector < Sourced::Projector::Inline
  context { { cart_id: nil, items: [], updated_at: nil } }

  before_evolve do |context, event|
    context[:cart_id] ||= event.payload.cart_id
    context[:updated_at] = event.created_at
  end

  evolve ItemAdded do |context, event|
    context[:items] << event.payload.item_id
  end
end
```

Reactors adopt it with `evolve`:

```ruby
class CartListing < Sourced::Projector::EventSourced
  partition_by :cart_id
  evolve CartProjector

  sync { |context:, **| MyDB.upsert(context) }
end
```

A reactor uses an adopted projector as it is, so it declares no `context` / `evolve` / `before_evolve` of its own (they raise `ArgumentError`). To extend a projector, subclass it and adopt the subclass:

```ruby
class ClosableCartProjector < CartProjector
  evolve CartClosed do |context, _event|
    context[:closed] = true
  end
end

class Carts < Sourced::Decider
  partition_by :cart_id
  evolve ClosableCartProjector

  command AddItem => ItemAdded do |context, cmd|
    raise 'Cart closed' if context[:closed]
    event ItemAdded, cart_id: cmd.payload.cart_id, item_id: cmd.payload.item_id
  end
end
```

`Sourced.load` reads a projection's context straight from the log, without a reactor. The attributes you pass are its partition:

```ruby
cart, read_result = Sourced.load(CartProjector, cart_id: 'c1')
cart.context # => { cart_id: 'c1', items: [...] }
```

This reads the partition's whole history on every call, so it suits small partitions; persist larger ones with a [projector](#projectors).

### Machines

`Sourced::Machine` is Sourced's take on [statecharts](https://statecharts.dev). A machine's position is made of named **states**, declared with `State(:name)` and placed in the chart with `initial`, `state`, `final`, `started` and `stopped`. Each state lists the commands it accepts and what each may append: the states it may move to, and other events. A state is a domain event: every move appends one of the target state's class, carrying the facts of the move in its payload, and its transition in metadata. Other events a handler appends are data, which only change the domain `context`.

```mermaid
stateDiagram-v2
  state "placed" as placed {
    state "paying" as placed_payment_paying
    state "rejected" as placed_payment_rejected
    state "paid" as placed_payment_paid
    [*] --> placed_payment_paying : StartPayment
    [*] --> placed_payment_rejected : StartPayment
    placed_payment_paying --> placed_payment_paid : on PaymentCaptured
    placed_payment_paid --> [*]
    --
    state "packed" as placed_shipping_packed
    state "shipped" as placed_shipping_shipped
    [*] --> placed_shipping_packed : PackItem
    placed_shipping_packed --> placed_shipping_shipped : DispatchShipment
    placed_shipping_shipped --> [*]
  }
  state "completed" as completed
  state "cancelled" as cancelled
  [*] --> placed : PlaceOrder
  placed --> cancelled : CancelOrder
  placed --> completed : done
  placed_payment_paying --> cancelled : ExpirePayment
  completed --> [*]
  cancelled --> [*]
```

This diagram was generated from the code below:

```ruby
class OrderMachine < Sourced::Machine
  partition_by :order_id # before any state: their classes take the keys

  # OrderMachine::Placed, type 'order_machine.placed': a domain event
  Placed    = State(:placed) { attribute :total, Integer }
  Paying    = State(:paying)
  Rejected  = State(:rejected)
  Paid      = State(:paid)
  Packed    = State(:packed)
  Shipped   = State(:shipped)
  Completed = State(:completed)
  Cancelled = State(:cancelled)

  # Domain context, as in a Decider: any object, mutated by evolve handlers.
  # Like any projection's, the context block takes no arguments.
  context { OrderState.new }
  # Evolve data context with event history for this machine
  evolve(Placed) { |order, evt| order.total = evt.payload.total }
  evolve(PaymentInfoAdded) { |order, evt| order.card = evt.payload.card }
  evolve(ItemPacked) { |order, evt| order.packed << evt.payload.sku }

  # The initial state (a new machine)
  initial do
    # What commands are allowed in this state, and what they may append
    # (states they transition to, and data events), as a Decider's command.
    # Without a block, Placed takes PlaceOrder's total
    command PlaceOrder => Placed
  end

  # The Placed state has "regions"
  # ie sub-states that can both be active at the same time
  state Placed do
    # Allow the CancelOrder command which transitions to Cancelled
    # No custom block needed here
    command CancelOrder => Cancelled

    # The :payment region is an embedded state machine with its own lifecycle
    # A payment can start its payment workflow, or rejected
    region :payment do
      # On its initial state, a payment accepts the StartPayment command
      # which is validated and can lead to Paying or Rejected states
      initial do
        command StartPayment => Paying | Rejected | PaymentInfoAdded do |order, cmd|
          if order.total.positive?
            event PaymentInfoAdded, card: cmd.payload.card
            event Paying
          else
            event Rejected
          end
        end
      end

      state Paying do
        # When a payment transitions to Paying
        # it immediately dispatches the ChargeCard command (handling not shown here)
        entry(ChargeCard) { |order, _evt| dispatch ChargeCard, card: order.card }  # order_id filled in

        # Schedule an ExpirePayment command to be dispatched in one hour
        # If by the time the command arrives the machine has moved on from the Paying state
        # the ExpirePayment command is just ignored
        after('1h' => ExpirePayment)        # order_id filled in

        # React to external events appended by other reactors
        on PaymentCaptured => Paid          # appended by a payments reactor

        # Cancel the payment when ExpirePayment is dispatched, either manually or by the 1hr schedule above
        command ExpirePayment => Cancelled  # an ancestor region's state: exits both regions
      end

      state Rejected
      final Paid
    end

    # Shipping has its own life cycle
    region :shipping do
      initial do
        command PackItem => Packed | ItemPacked do |order, cmd|
          event ItemPacked, sku: cmd.payload.sku
          event Packed if order.all_packed?  # else stays put
        end
      end
      state(Packed) { command DispatchShipment => Shipped }
      final Shipped
    end

    # Once every region is final, transition the machine to this state
    done Completed
  end

  # The two states that "finish" this machine's life cycle
  final Completed
  final Cancelled
end

order = OrderMachine.new(order_id: 'o1')
order.decide(PlaceOrder.new(payload: { order_id: 'o1', total: 10 }))
order.decide(StartPayment.new(payload: { order_id: 'o1', card: '4242' }))
order.machine.value
# => { OrderMachine::Placed => { payment: OrderMachine::Paying, shipping: :initial } }
```

**States are event classes.** `State(:paying)` generates a `Sourced::Machine::State` subclass and returns it: it's the handle the chart places and transitions target, and the event appended whenever the machine moves there. Its type is `<prefix>.<name>`, the same namespace as the machine's `Command(:name)`s and `Event(:name)`s (`validate!` raises `Sourced::Machine::DefinitionError` when a state's type is another message's), where the prefix comes from the machine's `group_id` (its class name, lowercase and dot-separated, unless `consumer_group 'orders'` fixes it), so declare `partition_by` and `consumer_group` before any state. The constant is yours to name and rename; the state's name is what's stored. Placing a Symbol (`state :outline`, `final :done`) declares the state and sets its constant (`Outline`). A state event's payload is the partition keys, then whatever its block declares, as an event's:

```ruby
Placed = State(:placed) do
  attribute :amount, Integer
end

initial do
  command PlaceOrder => Placed do |_order, cmd|
    event Placed, amount: cmd.payload.total   # the state's payload; its keys are filled in
  end
  # an event takes the attributes it declares from a payload given whole:
  # event Placed, cmd.payload
  # without a block, a state takes the command's attributes of the same names:
  # command Pay => Paid
end

evolve(Placed) { |order, evt| order[:amount] = evt.payload.amount }
```

A blockless `command` or `on` fills its state from the trigger's attributes of the same names: `validate!` raises `Sourced::Machine::DefinitionError` unless each one the state takes is a subtype of the state's (required where the state's is), and the state's others are optional. Elsewhere the machine moves without a block (`always`, `done`, a blockless `children_done`, `on_final`, a `start`'s `on_done`, `stopped`) and the state is built from the partition keys, so `validate!` raises for a target with required attributes beyond them. GWT `.at(Placed, amount: 10)` positions a machine with the state's payload.

Where the machine went is its `transition`, kept in the event's local metadata (`metadata[:__local][:transition]`, typed, and never copied onto messages correlated from it):

```ruby
# order_machine.paying
evt.payload.to_h  # => { order_id: 'o1' }
evt.transition    # => #<Sourced::Machine::Transition [valid] trigger:"orders.start_payment"
                  #      source:"placed.payment.initial" target:"placed.payment.paying"
                  #      exited:[] entered:["placed.payment.paying"]>
```

A state event can't be built without its transition (`Machine::MissingTransitionError`): machines build them as they move, and specs position a machine with GWT `.at`.

`trigger` is the command or event type that moved the machine, or `'always'`, `'done'`, `'on_final'`, `'start'`, `'stop'`, `'children_done <child class name>'`. `source` and `target` are paths: state and region names joined with dots from the root, a compound state's sub-states directly under it (`working.progressed`). `exited` (innermost first) and `entered` (outermost first) are every state the move left and entered. Loading a machine replays these paths; transition rules aren't re-run.

A handler declares what it appends, as a [Decider](#decider)'s command does: states and data events, and `nil` when it may append nothing. `event` appends each, in the block's order: a state (its class, Symbol name, part or `.history`) moves the machine there, with the state's payload (`event Placed, amount: 10`), at most once per handler (else `Sourced::Machine::TransitionError`). A `children_done` handler must move the machine (else `Sourced::Machine::TransitionError`), as its join holds until the machine leaves the state. Appending anything the arrow doesn't list, or nothing without `nil`, raises `Sourced::Machine::UndeclaredEventError` (a `Sourced::UndeclaredOutputError`), so the declarations are the machine's flow, drawn by the topology and `to_h` (`outputs`).

| Form | Block | Appends |
|---|---|---|
| `command Cmd => A` | none | moves to `A`, its attributes from `Cmd`'s |
| `command Cmd => A | Noted do … end` | required | what the block appends: at least one of them |
| `command Cmd => A | B | nil do … end` | required | what the block appends, or nothing |
| `command Cmd do … end` | required | nothing (same as `=> nil`): validate, raise to reject |

Outputs can be unions (`A | Noted | nil`, `nil` last) or Arrays (`[:a, :b, Noted, nil]`). Partition keys are filled in on every event a machine emits and every message it dispatches. An event it appends must declare every partition key, as a reference: one declaring only some would be read into every partition sharing them. `validate!` checks the data events handlers declare (`Machine.produced_messages`, as a Decider's outputs), raising `Sourced::Machine::DefinitionError`; appending one with another partition's value raises `Sourced::Machine::InvalidEventError`. Dispatched messages aren't checked, since they're for other reactors' partitions.

How it runs:

- **One reactor, one consumer group.** Every message for a partition is decided one at a time, under one consistency guard, so regions never run concurrently and share the domain context.
- **Commands go to the deepest active states that accept them**: a state's handler runs only when none of its active regions accepts the command. Handlers in sibling regions run in definition order. A command no active state accepts makes `Sourced.handle!` raise `Sourced::CommandNotHandledError`; workers ack it with no events.
- **Guarded commands**: `command Refetch => Fetching, if: ->(machine) { … }, label: 'settled?'` accepts the command only where the guard passes. It's called with the configuration alone (`in?`, `current`, `paths`), never the context, so a `Configuration` built from stored paths (`MyMachine.configuration(paths)`) answers `available_commands` as the loaded machine does: a listing offers what each record takes. Where it fails, the state doesn't accept the command: an ancestor accepting it handles it, or it's refused. A Symbol, or a `#call(context, machine)`, raises `Sourced::Machine::DefinitionError`, as does `if:` on an `on`. Use it for what one state can't say alone, such as a condition across regions; a state that never takes a command simply doesn't declare it. Charts show the label: `Refetch [settled?]`.
- **Targets** are states of the handler's region or an ancestor's, or below the handler's own state; never a sibling region's. A transition exits what's active below the innermost region holding both ends, innermost first, and enters the path down to the target, outermost first, then each compound state's start and each region's initial position.
- **Regions** start at `initial` each time their state is entered; states of an inactive region are ignored.
- **`done Completed`** joins: once every region of the state is final, the machine moves on in the same decision. Several guarded `done`s are tried in order (`done Delivered, if: :all_confirmed?` then `done Partial`); with none passing, the machine stays.
- **`always Target, if: guard`** moves the machine as soon as its state is entered, and after every later decision while it's active: the first passing `always` wins. A state with an unguarded `always` is *transient*: it's left in the decision that enters it, so it can't accept commands or events, have timers, regions, joins or start children.

  ```ruby
  state Reviewing do
    always Cancelled, if: ->(trip, _machine) { trip.any?('cancelled') }
    always Refused, if: :any_refused?        # a Symbol is sent to the domain context
    always Confirmed, if: AllConfirmed       # anything with #call(context, machine)
    always Shipped, if: ->(_trip, machine) { machine.in?(Paid) }, label: 'paid?' # machine: the configuration; label: names it in charts
    always AwaitingSuppliers
  end
  ```
- **`on Event => Target`** moves the machine when it claims an event another reactor appended, while the state is active. It's decided like a command (same outputs, `event`, `nil`; the block gets `(context, event)`), under the claim's guard, and never while replaying. The event must carry the machine's partition keys. Another machine's state is such an event: `on OrderMachine::Paid => Packing` moves each time that machine enters `Paid` (a self-transition enters it again), so a machine can follow another's chart. Its own states, and its parts', are refused: they move it.
- **Eventless steps** (`always`, mounted parts' `on_final`, `done`, `children_done`, starting states' children) run after every decision until none applies, each appending its own state event, all in the decision's transaction. Guards see the context with the decision's events applied.
- **Entry and exit actions are reactions**, run when the machine claims the state event, after the deciding transaction committed, and see the latest state. A transient state's entry actions run after the machine has already left it. They're skipped while replaying. See [Entry and exit actions](#entry-and-exit-actions).
- **`after(delay => Command)`** dispatches commands delivered that long after the state was entered. The delay is seconds (`after(3600 => Expire)`) or a duration string, as `Message#at` takes it (`'1h'`, `'1h30m'`, `'P1D'`), up to weeks: months and years vary in length, so `after('1M' => …)` raises `Machine::DefinitionError` (give days, `'30d'`). The delay can also be computed from the context when the timer starts (as a block gets it), by a `#call(context)` returning seconds or a duration string: `after ->(ctx) { ctx[:sos_delay] } => SendSOS`. It's read once per entry (a later change to the context doesn't reschedule), and anything else it returns, `nil` included, raises `Machine::TimerError` in the reaction; `to_h` shows it as `delay: nil, computed: <its name>`. The commands are declared, so they show in the topology and `to_h`, and some state must accept them. Without a block, each takes the attributes of the same names from the state event that entered the state, and the partition keys, checked by `validate!` as `entry`'s are. A block dispatches them itself: only the declared ones, and at least one unless it declares `| nil`, as entry and exit actions (else `React::UndeclaredMessageError`): `after('1h' => Remind | Expire) { |order, _evt| dispatch Remind, email: order[:email] }`, `after('1h' => Remind | nil) { … }`. A timer command delivered after the machine has left that state entry is refused, even where the command is accepted, so timers never need cancelling.
- **History**: `Working.history` targets a state with regions at the states its regions were last in (`Working.history(deep: true)` restores everything below it); regions with no history take their default entry. History is rebuilt from `exited` on replay.
- `machine` (in handlers) is a read-only view of the configuration: `machine.value`, `machine.paths`, `machine.in?(OrderMachine::Paying)`, `machine.in?(:payment, OrderMachine::Paying)`, `machine.in?('placed.payment.paying')`, `machine.current(:payment)`, `machine.entered_by`, `machine.children(LineItemMachine)`.
- `available_commands` lists the command classes the active states accept (and a child's `Stop` while it applies), as a frozen Set kept until the machine next transitions. Ex. to show the actions a UI offers:

  ```ruby
  order, _ = Sourced.load(OrderMachine, order_id: 'o1') # placed, paying
  order.available_commands
  # => #<Set: {CancelOrder, ExpirePayment, PackItem}>
  ```

  It lists what the states declare: a handler can still reject a command by raising or stay put with `| nil`, and a timer command is refused once its state entry is left (`handles_command?` checks that).

#### Entry and exit actions

A state's `entry` and `exit` blocks declare what they may dispatch, as reactions do: a message class, a union of them, `| nil` when the block may dispatch nothing, or `nil` for one that never dispatches. Each block gets the domain context and the state event being claimed: for `entry`, the event that entered the state, and for `exit`, the event of the move that left it.

```ruby
state Paid do
  entry SendReceipt do |order, entered|            # entered: the OrderMachine::Paid event
    dispatch SendReceipt, total: order.total
  end

  entry NotifyWarehouse                            # no block: built from the entering event

  exit ReleaseStock | nil do |order, _left_by|     # the event of the state it moved to
    dispatch ReleaseStock, skus: order.skus if order.skus.any?
  end
end
```

- **Checked one by one.** Dispatching a message the action doesn't declare, or nothing without `| nil`, raises `Sourced::React::UndeclaredMessageError`. A block that uses braces needs its declaration in parentheses, as in `entry(SendReceipt) { … }`, because `entry SendReceipt { … }` passes the block to `SendReceipt`. `entry` or `exit` without a declaration raises `Sourced::Machine::DefinitionError`.
- **Without a block,** `entry Notify` dispatches each declared message with the attributes of the same names from the state event that entered the state (what a block gets as its second argument), and the partition keys. That event isn't always the state's own: a transition to a deeper state enters its ancestors with the deeper state's event, and entering a part's compound state enters its default states with the compound state's. `validate!` checks each message against every state event that can enter the state, as a blockless `command` is checked against its trigger, and raises `Sourced::Machine::DefinitionError` naming the event that can't fill it; add a block there. `exit Notify | Archive` takes the partition keys only, since the event at hand is the one leaving the state. `| nil` and `nil` need a block, since they leave the choice to it.
- **Order.** For each state event it claims, the machine runs, in order:
  1. the exit actions of the states the move left, innermost first, also stopping the children those states started;
  2. the entry actions and timers of the states it entered, outermost first: a state's `entry` actions in declaration order, then its `after` timers;
  3. any `reaction` to the event.

  A state can declare several `entry` and `exit` actions. The initial position is never entered, so it takes no entry actions or timers.
- **A machine's `reaction`s** ([Reactions](#reactions)) can react to its own state events (`reaction OrderMachine::Paid => NotifyAccounts do … end`) or to any event it claims. They run after the actions, and each one is held to its own declaration: what entry, exit and timer actions dispatch isn't counted against a reaction.

**Read-only configurations.** A machine's configuration is the paths of its active states: JSON-native strings, outermost first, that can be stored and read back later without loading the machine's history. `machine.paths` returns them from an instance, and `OrderMachine.configuration(paths)` reads them back against the machine's definition:

```ruby
order, _ = Sourced.load(OrderMachine, order_id: 'o1')
paths = order.machine.paths # => ["placed", "placed.payment.paying"]
# ... stored as JSON, with a record, in a cache …

config = OrderMachine.configuration(paths)
config.available_commands # => #<Set: {CancelOrder, ExpirePayment, PackItem}>
config.value              # => { OrderMachine::Placed => { payment: OrderMachine::Paying, shipping: :initial } }
config.in?(OrderMachine::Paying) # => true
```

An instance's `machine` is a configuration too, read live: it changes as the instance decides. `configuration(paths)` is detached, and the same at any point.

A projection can keep the paths without loading the machine at all. Each state event's `exited` and `entered` paths update them, so the projection evolves `OrderMachine.transition_classes`: every event class a move of the machine appends, including its parts' states and, for a child machine, `Started`. For example, for every record a listing shows:

```ruby
class OrderListing < Sourced::Projector::StateStored
  partition_by :order_id

  context { {} }

  OrderMachine.transition_classes.each do |klass|
    evolve(klass) do |order, evt|
      order[:machine] = (order.fetch(:machine, []) - evt.transition.exited) | evt.transition.entered
    end
  end
end

OrderMachine.configuration(order[:machine]).available_commands
```

A `Sourced::Machine::Configuration` is read-only: `paths`, `value`, `in?`, `current`, `final?`, `available_commands` and `handled_commands`, every command the machine accepts in any state (a Set of `OrderMachine.handled_commands`), ex. to tell commands that aren't available now from ones the machine never takes. An instance has `available_commands` and `handled_commands` too, and its `machine` adds `entered_by` and `children`. Code that takes either an instance or a configuration calls `to_machine_config`: an instance returns its `machine`, a configuration itself.

```ruby
def command_buttons(order) = order.to_machine_config.available_commands

command_buttons(order)                                 # a loaded instance
command_buttons(OrderMachine.configuration(record[:machine])) # stored paths
```

It has no domain context, history or children, so it tells what the active states accept, not whether a command would succeed. Stored paths depend on state and region names, as stored state events do: paths that don't resolve raise `UnresolvablePathError`; an initial position, a state in an inactive region, or two states in one region raise `ArgumentError`.

Instances, configurations and views match states in `case` / `in` (and `case` / `when`), ex. to render a UI by state. A state (or part) matches where it's active, as `in?`, ancestors included, so the first matching branch wins and more specific states go first. A Hash pattern names regions: each active region by name (the root region is `:root`), at its current state or `:initial`.

```ruby
case order # an instance, or OrderMachine.configuration(record[:machine])
in { payment: OrderMachine::Paid, shipping: OrderMachine::Shipped } then render_complete
in { payment: OrderMachine::Paying | :initial } then render_payment_form
in OrderMachine::Cancelled then render_cancelled
in OrderMachine::Placed then render_placed
end
```

A union of states matches where any of them is active, so it can be named once and matched by its constant (or pinned, `in ^settled`):

```ruby
Settled = OrderMachine::Shipped | OrderMachine::Cancelled

case order
in Settled then render_settled
in OrderMachine::Placed then render_placed
end
```

`in?` takes one too: `order.machine.in?(Settled)`, as a command's guard would ask.

A region that isn't active doesn't match. Region names are unique within a machine, but a part's own regions are named in the part, so two active regions can share a name, ex. a part mounted twice: a pattern naming it raises `Sourced::Machine::AmbiguousRegionError` (match by path, with `in?(path)`). State classes still match their events as classes do (`OrderMachine::Placed === event`).

`OrderMachine.at(paths, context, **partition_values)` is an instance at the given paths, on the given context, to decide commands against a configuration stored as paths without loading the machine's history. Handlers run as they do on any instance: keep the paths it moves to and its context, and the events it returns if you want them.

```ruby
order = OrderMachine.at(record[:machine], record[:context], order_id: 'o1')
raise "can't cancel" unless order.handles_command?(cancel)

order.decide(cancel)
record[:machine] = order.machine.paths # => ["cancelled"]
record[:context] = order.context
```

The context is used as given, so deciding evolves that object; without one, it's the `context` block's. Store and read it in whatever form the context's values allow (ex. through `Plumb::Codec::JSON` for a typed Hash). The instance has no history, children or events that entered its states (so a placed state's `start` counts its child as not started yet). It raises `Sourced::MissingPartitionKeyError` without a value for each partition key, and the same errors as `configuration(paths)` for paths that are no configuration.

Definitions are checked when the machine is registered (or first instantiated), raising `Sourced::Machine::DefinitionError`: targets, partition keys, unplaced states, transient states, unreachable guards. After that, the machine's `context`, `evolve`, `before_evolve`, `reaction` and `State` raise too: what it reads is fixed. A stored path that no longer names a state raises `Sourced::Machine::UnresolvablePathError` with the event's type and id, so a state or region name that stored events use can't change (rename the constant instead).

#### Child machines

Regions are for modelling. For work that runs in parallel, a machine starts **child machines**: separate reactors in their own partitions, keyed by the parent's keys plus their own. A handler or a state can start one, and **a child lives as long as the scope that started it**: a handler is a moment, so its children run independently until they finish or a state `stops` them; a state lasts, so its child is stopped when the state is left.

```ruby
class LineItemMachine < Sourced::Machine
  partition_by :order_id, :line_id

  Added    = State(:added)
  Reserved = State(:reserved)
  Picked   = State(:picked)

  context { LineState.new }
  
  evolve(OrderPlaced) do |line, evt| # the parent's fact
    line.currency = evt.payload.currency
  end

  started Added do # where the parent starts it
    entry(ReserveStock) { |line, _evt| dispatch ReserveStock }
    command StockReserved => Reserved
  end
  
  state(Reserved) do
    command PickLine => Picked
  end
  
  final Picked

  stopped :dropped # generates Stop, Started and Finished
end

class OrderMachine < Sourced::Machine
  partition_by :order_id
  # ...

  state Placed do
    command AddLine, starts: LineItemMachine # one line, keyed by the payload's line_id

    command Ship, starts: ParcelMachine | nil do |order, _cmd|
      order.parcels.each { |id| start ParcelMachine, parcel_id: id }
    end

    children_done LineItemMachine => LinesDone # once every started line is final

    command CancelOrder => Cancelled
  end

  final Cancelled do
    stops LineItemMachine # live lines are sent Stop
  end

  state AwaitingPayment do
    # One child per entry of AwaitingPayment, stopped when it's left
    start PaymentMachine do
      payload { |_order, _state| { payment_id: SecureRandom.uuid } }
      on_done PaymentMachine::Captured => Paid
      on_done PaymentMachine::Declined => PaymentFailed
    end
  end
end
```

`stopped` generates three messages, typed under the child's prefix and a `machine` segment (`<prefix>.machine.started`, `.machine.finished`, `.machine.stop`), so they never share a type with the child's own states: `Started` (appended by the parent's `start`, entering the child's `started` state; `start`'s attributes beyond the child's keys are its `input`), `Finished` (appended when the child reaches a root final), and the `Stop` command, accepted from any started, non-final position. The constants `Started`, `Finished` and `Stop` are reserved for them. `stopped` places a root final, taking a block as `final` does (`stopped Dropped do entry(Notify) { … } end`); without one, it marks the root final already placed under that handle, or places a bare one. The parent evolves only its children's `Started` and `Finished`: `machine.children(LineItemMachine)` returns `ChildRef`s (`keys`, `state`, `final?`), and `machine.children` all of them, by machine.

**Started by handlers.** A handler (`command`, `on` or `children_done`) declares the children it may start with `starts:`, a machine or a union of them built with `|` (`nil` last), and starts them with `start Child, **payload` in its block. Starts are counted after the block runs: too few, or starting a machine `starts:` doesn't name, raises `Sourced::Machine::StartError`.

| Declaration | With a block | Without a block |
|---|---|---|
| `starts: A` | at least one `A` | exactly one `A`, from the message |
| `starts: A | B` | at least one of them | `DefinitionError` (which one?) |
| `starts: A | nil` | any number of `A` | `DefinitionError` (nothing decides) |

Without a block, the child's keys are the message's attributes named by its partition keys, and its `input` the rest of the payload, without either machine's keys (the message must declare the child's keys beyond the parent's). `stops Child` in a state's block sends `Stop` to every running child of that machine when the state is entered; some handler must declare `starts: Child`. `children_done Child => Target` moves the parent once every started child of that machine is final.

**Started by a state.** `start Child do … end` in a state's block runs one child per entry of the state: it's started in the decision that enters the state and sent `Stop` when the state is left. The block requires `payload { |context, state| … }`, which returns the child's `Started` payload (its keys, the rest as `input`), where `state` is the event that entered the state. It's called once, and its result is recorded in `Started`. `on_done Final => Target` (one or more) maps the child's root finals onto targets of the state, with the child's `Finished` type as the move's `trigger`. A child with no `on_done` runs until it finishes or the state is left. There's no guard: to start a child only sometimes, route through a transient state, so the condition is a state the chart shows:

```ruby
state Confirmed do
  always AwaitingPayment, if: :payment_due?   # starts PaymentMachine
  always Paid
end
```

A machine is a child in one role: started by handlers (any number of them), or by one state.

Registering a machine registers the children it starts too (including those started by its parts, and children's own children), so `Sourced.register(OrderMachine)` also registers `LineItemMachine`. A `Sourced::Router` built directly routes to them too: it registers the reactors it's given in a `Sourced::Registry` of its own. Unregistering a child while its machine stays registered raises `Sourced::Registry::MissingReactorsError`.

A child is only woken by messages carrying all of its partition keys: its own events, the parent's `Started`, and `Stop`. Parent facts with fewer keys (`OrderPlaced`) are in the child's partition reads, so it can evolve them, but they never wake it.

#### Machine parts

A big machine's chart can be split into **parts**: `Sourced::Machine::Part` classes that each hold a piece of one machine's chart (its *owner*). A part runs as part of its owner: in its partition, decided with it under one guard, on its domain context. Unlike a child machine, a part isn't a reactor: it's never registered, instantiated or run on its own. `chart_owner` names the machine whose chart a definition is: a machine itself, a part its owner (`OrderMachine::Delivery.chart_owner # => OrderMachine`).

**A region** can be a part, starting at its `initial` position each time the state is entered:

```ruby
class OrderMachine < Sourced::Machine
  partition_by :order_id
  context { OrderState.new }

  class PaymentMachine < Sourced::Machine::Part
    part_of OrderMachine                    # first: the part takes its owner's keys and prefix

    Capture   = Command(:capture)           # order_machine.payment.capture, with :order_id
    CardAdded = Event(:card_added) { attribute :card, String }

    Captured = State(:captured)             # order_machine.payment.captured
    Expired  = State(:expired)

    evolve(CardAdded) { |order, evt| order.card = evt.payload.card } # the owner's context

    initial do
      command Capture => Captured
    end

    final Captured
    final Expired
  end

  # ...
  state Placed do
    region :payment, PaymentMachine, on_final: { PaymentMachine::Expired => Cancelled }
    region :shipping do # inline regions and parts mix
      # ...
    end
    done Completed
  end
end
```

**A part is also its own compound state**, `Part::State`: a state class generated by `part_of`, typed `<owner prefix>.<part prefix>` with the owner's keys. `state Part` places it, its sub-states the part's states, entered at the part's `started` state:

```ruby
class OrderMachine < Sourced::Machine
  # ...
  class Working < Sourced::Machine::Part
    part_of OrderMachine                      # Working::State: order_machine.working

    Started    = State(:started)
    Progressed = State(:progressed)
    Done       = State(:done)

    started(Started) { command Progress => Progressed }
    state(Progressed) { command Finish => Done }
    final Done
  end

  initial { command Place => Working } # the part stands for its compound state

  state Working do
    on_final Working::Done => Ready
    command Cancel => Cancelled               # the compound state's own commands
  end
end
```

Entering it enters the part at its start too (one `Working::State` event, `entered: ['working', 'working.started']`), and runs both states' entry actions, outermost first. Commands go to the deepest state that accepts them (`Progress` to the part, `Cancel` to the compound state); leaving it exits the part first. `machine.value` is `{ Working::State => Working::Progressed }`. A part's start can itself be compound (`started Open`), to any depth.

The part class goes wherever a state does: handler targets (`=> Working`, `=> Working | Other`, `=> Working | nil`), `event(Working)`, `always`, `done`, `on_final`, `children_done`, `machine.in?(Working)`, and `Working.history` / `.history(deep: true)`. As a handler declaration it stands for `Working::State` too: `evolve(Working)` or `reaction(Working)`, in any projection or reactor, handle `Working::State` events, appended only by transitions to the compound state itself (entering the part), not by transitions to one of its sub-states (`Progress` appends `Working::Progressed`). In paths, the compound state is named after the last segment of the part prefix (`working`), so a machine can't place two parts whose prefixes end the same way, and an owner's own state can't share a part's prefix (`State(:working)` and `Working` would share a type): both raise `Sourced::Machine::DefinitionError`. A compound state can't be final.

Rules for parts:

- **Messages and states**: `Command(:name)` / `Event(:name)` in a part are typed `<owner prefix>.<part prefix>.<name>` and declare the owner's partition keys first; its states are typed the same way, `<owner prefix>.<part prefix>.<name>`. The part prefix defaults to the class name relative to the owner, underscored, without a trailing `Machine` (`OrderMachine::PaymentMachine` → `payment`); `part_of OrderMachine, prefix: 'billing'` sets another. A part declared `part_of` another part belongs to that part's owner, its prefix nested under the enclosing part's. The owner appends a part's state classes as they are (`OrderMachine::PaymentMachine::Captured === evt`, `OrderMachine::Working::State === evt`). A part can be mounted any number of times in its owner's chart, sharing its classes (paths tell the placements apart), but each machine places a part's compound state once.
- **Context**: a part's `evolve(Event) { |context, evt| … }` blocks run on the owner's context, and its handlers receive it. An event is evolved by one block, across the owner and its parts. So an owner whose parts declare `evolve` blocks needs an inline projector context; one that evolves through a selector source (`evolve SomeSelector`) raises `Sourced::Machine::DefinitionError`.
- **Escalation**: a part's targets are its own states. It reaches the owner through its root finals, which `on_final` maps onto the owner's states, in the deciding decision: the `on_final:` keyword for a region, `on_final Final => Target` in a compound state's block (one line per mapping, or one Hash). Unmapped finals leave the part there. When a decision both makes a region reach a mapped final and completes the owner's `done` join, `on_final` wins. (`done` is the state's own completion, and `start … on_done` a child finishing; `on_final` is an exit from the part.)
- **Handlers run on the owner's instance**: `event`, `dispatch` and `machine` are the owner's. A part's states may have entry, exit and `after` actions, and may start children.
- **Not allowed**: `partition_by`, `consumer_group`, `context`, reactions, sync blocks and `stopped` (they're the owner's); mounting a part outside its owner's chart, starting it as a child, or registering it. Mounting a `Sourced::Machine` raises `Sourced::Machine::DefinitionError`: reuse a machine with its own partition as a child.

A part can be built anonymously, with `part_of`'s `prefix:` (there's no class name to derive it from). Constants assigned in a `Class.new` block are lexical, so set them on the part with `self::`:

```ruby
part = Class.new(Sourced::Machine::Part) do
  part_of OrderMachine, prefix: 'review'
  self::Approve = Command(:approve)
  approve = self::Approve
  started(:pending) { command approve => :approved }
  final :approved
end
```

`Sourced.topology` describes machines' commands, states and actions, and `OrderMachine.to_mermaid` draws the machine as a Mermaid state diagram.

For partitions with long histories, a machine can store its state every so often, so claims read only the history after it: see [Machine snapshots](#machine-snapshots).

### Reactions

Both deciders and projectors can react to events to produce follow-up messages, enabling workflow orchestration. A reaction declares what it may append, as a command handler does: `reaction Event => Command`, `=> Command | Other`, with `| nil` when it may append nothing. Reaction blocks queue messages via the `dispatch` helper rather than returning them — `dispatch` correlates each message with the triggering event, tags it with the reactor's `group_id` as `metadata[:producer]`, and returns a chainable `Dispatcher`.

```ruby
class EnrolmentDecider < Sourced::Decider
  partition_by :course_id

  # ... evolve and command handlers ...

  # Dispatch a follow-up message by class
  reaction StudentEnrolled => NotifyStudent do |context, event|
    dispatch(NotifyStudent, student_id: event.payload.student_id)
  end

  # Dispatch multiple messages from one block
  reaction OrderPlaced => ReserveInventory | ChargePayment do |_context, event|
    dispatch(ReserveInventory, order_id: event.payload.order_id)
    dispatch(ChargePayment,    order_id: event.payload.order_id)
  end

  # Chain .with_metadata and .at for metadata/delay
  reaction StudentEnrolled => SendReminder do |_context, event|
    dispatch(SendReminder, student_id: event.payload.student_id)
      .with_metadata(channel: 'email')
      .at(Time.now + 300)
  end

  # React to several message types with one block; it may dispatch nothing
  reaction StudentEnrolled | StudentRejoined => NotifyStudent | nil do |context, event|
    dispatch(NotifyStudent, student_id: event.payload.student_id) if context[:notify]
  end

  # Wildcard: react to every evolve type without an explicit handler.
  # Useful for side-channel pipelines (audit logs, outbox, etc.).
  reaction any: ForwardToOutbox do |_context, event|
    dispatch(ForwardToOutbox, event_id: event.id)
  end
end
```

Appending a message the reaction doesn't declare, by `dispatch` or by returning it, raises `Sourced::React::UndeclaredMessageError`, as does appending nothing without `| nil`; both it and `Sourced::Decider::UndeclaredEventError` are `Sourced::UndeclaredOutputError`s. `reaction_outputs` holds each reaction's declaration (`dispatched_messages` their union), which [Topology](#topology-introspection) draws. Reaction outputs aren't held to the reactor's partition keys: they're mostly commands for other reactors. A bare `reaction Event`, without a block, only subscribes to it.

`dispatch` takes a message class and its payload. The returned `Dispatcher` supports:

- `.with_metadata(hash)` — merges into the message metadata (the `producer` key is already set).
- `.at(time)` — stamps the message for delayed delivery (promoted by the `ScheduledMessagePoller`).

Reactions are skipped during replay (when `replaying: true`), so side effects don't re-fire.

### Sync and After-Sync Blocks

Both deciders and projectors support `sync` and `after_sync` blocks for running side effects during message processing.

- **`sync`** blocks run **inside** the store transaction, alongside event persistence and offset acknowledgement. Use them for writes that must be atomic with the event append (e.g. updating a database projection).
- **`after_sync`** blocks run **after** the transaction commits. Use them for side effects that should only happen if the commit succeeds (e.g. sending emails, HTTP calls, pushing to external queues).

Both receive the same keyword arguments as the reactor's action-building step:

| Reactor type | Keyword arguments                     |
|--------------|---------------------------------------|
| Decider      | `context:`, `messages:`, `events:`      |
| Projector    | `context:`, `messages:`, `replaying:`   |

```ruby
class OrderDecider < Sourced::Decider
  partition_by :order_id

  # ... evolve / command handlers ...

  sync do |context:, messages:, events:|
    # Runs inside the transaction
    OrderCache.update(context[:order_id], context)
  end

  after_sync do |context:, messages:, events:|
    # Runs after successful commit
    Mailer.send_confirmation(context[:order_id]) if events.any? { |e| e.is_a?(OrderPlaced) }
  end
end
```

Multiple `sync` and `after_sync` blocks can be registered; they execute in registration order. Blocks are inherited by subclasses.

## Registering reactors

```ruby
Sourced.register(CourseDecider)
Sourced.register(EnrolmentDecider)
Sourced.register(CourseCatalogReadModel)
```

Reactors go in `Sourced.registry`, a `Sourced::Registry`, in registration order. The router and `Sourced.topology` are built from it. Registering the same reactor again is a no-op. A change the router would reject, such as a different reactor with the same `group_id`, raises and leaves the registry as it was. Their consumer groups are registered with the store when the router starts.

Reactors can be registered and unregistered at any time, ex. by a code reloader replacing classes. Once Sourced is built, a change rebuilds the router and the topology, and the dispatcher and pollers built on the router, each back to the status it had: a started dispatcher restarts its workers with the new set. A registered reactor's consumer group is registered as the new router starts. An unregistered one's stays in the store.

```ruby
Sourced.unregister(CourseDecider)

# One rebuild for several changes
Sourced.registry.batch do
  Sourced.unregister(OldCourseDecider)
  Sourced.register(CourseDecider)
end
```

Each batch is checked when it ends, as a whole, so its changes can come in any order: a reloader can unregister a machine's child before the machine. If the block raises, or the new set is invalid, the registry goes back to what it was before the batch. Unregistering a machine keeps the children another registered machine starts.

Reactors are identified by identity, so a reloaded class is a different reactor from the one it replaces, with the same `group_id`: unregister the old class before registering the new one.

A registry change rebuilds the router, and building it recompiles the store's codec, so message types defined since boot, or redefined by a code reloader, are encoded and decoded from then on. The dispatcher is stopped while the router is rebuilt, and its stop waits for its workers, so no worker decodes a message into a class its reactor doesn't know.

Anything that responds to `to_sourced_reactors` registers what that returns instead, recursively. A machine returns itself and the child machines it starts; a module can group a bounded context's reactors:

```ruby
module Booking
  def self.to_sourced_reactors = [BookingMachine, BookingsReadModel]
end

Sourced.register(Booking)
```

## The reactor protocol

Deciders, projectors and workflows are conveniences over a small duck-typed protocol. **Any class that responds to `claim_selector` and `handle_claim` is a reactor** — it can be registered and driven by the runtime without subclassing or even depending on Sourced. This is how a message handler from another framework can run on Sourced as a durable queue.

```ruby
class MyWorker
  # What this reactor claims, and is woken for: DoThing messages, partitioned
  # by their order_id. The runtime knows reactors only by their selectors.
  def self.claim_selector = Sourced::Selector[DoThing].by(:order_id)

  # Process a claimed batch. Return one [signals, source_message] pair per
  # message: `signals` is one action signal (or a list of them), and
  # `source_message` is the message they came from — used for correlation and
  # to advance the offset cursor on ack.
  def self.handle_claim(claim)
    claim.messages.map do |cmd|
      run(cmd)
      [[{ type: :append, messages: [DoNext.new(payload: { n: cmd.payload.n })] },
        { type: :ack }], cmd]
    end
  end
end

Sourced.register(MyWorker)
```

A **signal** is inert data — a plain `Hash` or a `Sourced::Actions` value object that destructures to the same shape:

| Signal | Effect |
|---|---|
| `{ type: :append, messages: [...], guard:, delete: }` | append messages (future-dated ones are scheduled — see [Delayed messages](#delayed-messages)) |
| `{ type: :sync, work: -> { } }` | run a side effect inside the transaction |
| `{ type: :after_sync, work: -> { } }` | run a side effect after commit |
| `{ type: :ack, delete: false }` | acknowledge the source message; `delete: true` removes it (see below) |

The `ActionRunner` is the only code that touches the store on behalf of signals, applying correlation at execution time. Anything a reactor doesn't define — `group_id` (defaults to the class name, normalized), `group_label` (the class name), `exclusive?` (`false`), `history_selector` (the history it reads, bound to each claimed partition: none), lifecycle hooks — is filled in by `ReactorDefaults`, so a minimal handler stays free of Sourced boilerplate. Built-in reactors derive their `claim_selector` from their DSL: a Decider claims its commands and the events it reacts to, a projector what it evolves from and reacts to, both by their `partition_by` keys.

## Snapshots

A reactor that evolves its context from history rebuilds it from the partition's whole history on every claim. For partitions with long histories, `snapshot` has the background workers store that state every so often, and later claims read only the history after it. [Deciders](#decider-snapshots) and [Machines](#machine-snapshots) declare it in their class body; [custom reactors](#snapshots-in-custom-reactors) include the `Sourced::Snapshots` mixin or implement the snapshot protocol themselves.

A snapshot is a cache, never the truth: with none, one stored at another version, or one that no longer decodes against `type:`, a claim reads the partition's whole history, and a new snapshot is stored when one is due. Resetting the consumer group deletes its snapshots. Snapshots are only used by background workers: `Sourced.handle!`, `Sourced.load`, `Decider.call` and the testing helpers always read the whole history.

A reactor can't snapshot (registering it raises `Sourced::DefinitionError`) when its context can't be rebuilt from history: when it's `exclusive` (messages may be deleted on ack), id-partitioned (no partition state), or reads its history [through a selector](#reading-history-through-a-selector).

Snapshots are stored in the `sourced_snapshots` table, which the [migration](#database-setup) creates.

### Decider snapshots

A Decider takes `snapshot` in its class body:

```ruby
class ScanQueue < Sourced::Decider
  partition_by :queue_name
  snapshot every: 100, version: 1

  context { { pending: [] } }

  evolve ScanQueued do |context, evt|
    context[:pending] << evt.payload.scan_id
  end

  evolve ScanStarted do |context, evt|
    context[:pending].delete(evt.payload.scan_id)
  end
end
```

- `every:` writes a new snapshot once a claim's history, after the stored snapshot, has this many messages.
- `version:` is the context's version. Bump it whenever an `evolve` block or the context's shape changes: a snapshot stored at another version is ignored. Forgetting to bump it gives silently wrong context.
- `type:` (optional) is the Plumb type the context is stored as, encoded and decoded through `Plumb::Codec::JSON`. The default, `Sourced::Types::JSONData`, takes JSON-native values and decodes Hash keys as Symbols. Give a typed one for richer values (ex. `Date`, or value types registered with the codec). A type the codec can't encode fails the boot.

```ruby
Context = Sourced::Types::Hash[
  pending: Sourced::Types::Array[String],
  opened_on: Date
]

snapshot every: 100, version: 2, type: Context
```

For what `type:` can't express, two optional hooks map the context to and from what's stored: `#to_snapshot` returns the value to store (the context by default), and `.from_snapshot(state)` returns the context to start from (the decoded value by default).

```ruby
def to_snapshot = context.merge(pending: context[:pending].to_a)
def self.from_snapshot(state) = state.merge(pending: Set.new(state[:pending]))
```

Messages are frozen all the way down, so an `evolve` block copies the payload collections it keeps in the context and changes later:

```ruby
evolve ItemsAdded do |context, evt|
  context[:items] = evt.payload.items.dup # not evt.payload.items, which is frozen
  context[:items] << 'extra'
end
```

### Machine snapshots

Machines take `snapshot` as [Deciders](#decider-snapshots) do. A machine's snapshot holds its runtime as well as its context: the active states and the transitions that entered them, regions' history, and the children it started. The runtime is stored for you; `type:`, `#to_snapshot` and `.from_snapshot` cover the context only. A context that isn't a Hash maps itself:

```ruby
class TourBooking < Sourced::Machine
  partition_by :booking_id
  snapshot every: 100, version: 1, type: Sourced::Types::Hash[
    budget: Sourced::Types::Integer.nullable,
    depart_on: Sourced::Types::Date.nullable,
    stops: Sourced::Types::Array[Sourced::Types::Tuple[String, Integer]]
  ]

  context { Tour.new }

  def to_snapshot = { budget: context.budget, depart_on: context.depart_on, stops: context.stops.map(&:dup) }

  def self.from_snapshot(state)
    Tour.new.tap do |tour|
      tour.budget = state[:budget]
      tour.depart_on = state[:depart_on]
      tour.stops.replace(state[:stops])
    end
  end
end
```

The runtime is stored against the machine's definition: a snapshot stored before a state, region or child machine was added, removed or renamed is ignored, with no version bump, and the claim reads the whole history. Bump `version:` when the context's shape or what `evolve` does to it changes. Child machines are reactors of their own, each with its own `snapshot` (or none).

### Snapshots in custom reactors

Deciders and Machines snapshot through the `Sourced::Snapshots` mixin, which other reactors can include. It works for a reactor whose class answers `new(partition_values)` and whose instances answer `#evolve(messages)` and `#context`, ex. a `Sourced::Consumer` with `Sourced::Evolve`. The reactor's `handle_claim` takes the stored snapshot, starts its instance from it, and adds the snapshot signal to what it returns:

```ruby
class Thresholds
  extend Sourced::Consumer
  include Sourced::Evolve
  include Sourced::Snapshots

  partition_by :counter_id
  snapshot every: 500, version: 1

  context { { total: 0 } }

  evolve Added do |context, evt|
    context[:total] += evt.payload.amount
  end

  def self.handled_messages = [Added]

  def initialize(partition_values = {})
    @partition_values = partition_values
  end

  # history: the partition's history after the snapshot (all of it, without one)
  # snapshot: the stored Sourced::Snapshot, or nil
  def self.handle_claim(claim, history:, snapshot: nil)
    values = partition_keys.to_h { |key| [key, claim.partition_value[key.to_s]] }
    # The snapshot to store, when one is due: computed on an instance of its own
    signal = snapshot_signal(values, snapshot, history, before: claim.messages.first)

    # Adds the signal to the first pair (also on a PartialBatchError)
    with_snapshot_signal(signal) do
      instance = snapshot_instance(values, snapshot) # a new instance, started from the snapshot
      instance.evolve(history.messages)
      claim.messages.map do |evt|
        alert(instance.context[:total]) if instance.projection.current?(evt)
        [Sourced::Actions::OK, evt]
      end
    end
  end
end
```

- `snapshot_instance(values, snapshot)` is `new(values)`, started from the snapshot's state (through `.from_snapshot`) when there is one.
- `snapshot_signal(values, snapshot, history, before:)` returns the snapshot to store (a `Sourced::Actions::Snapshot`), or nil when it isn't due. It covers only the history before `before:`, the claim's first message, evolved on an instance of its own: the claimed messages may not all be acked, and what the claim decides isn't committed yet. `history` may include the claimed messages or not.
- `with_snapshot_signal(signal) { pairs }` adds the signal to the first pair's signals, so it's stored when any of the claim is acked, and to the `action_pairs` of a `Sourced::PartialBatchError` the block raises. `with_snapshot(pairs, signal)` does the first part alone.
- `#snapshot_state` (the whole state stored; `#to_snapshot` by default) and `#restore_snapshot_state(state)` (`#restore_snapshot(.from_snapshot(state))` by default) are what to override for an instance that holds more than its projection's context, as Machines do for their runtime. `#to_snapshot` and `.from_snapshot` then stay the users' hooks, for the context.

Without the mixin, a duck-typed reactor snapshots through the protocol it implements:

- `snapshot_config`: a `Sourced::Snapshots::Config` (`every:`, `version:`, `type:`), or nil. Read once, when the reactor is registered: the store records the group's version and type, and only these reactors' claims look up a snapshot.
- `handle_claim(claim, history:, snapshot:)`: `snapshot` is a `Sourced::Snapshot` (`#position`, and `#state`, a fresh decoded copy per call) or nil, and `history` starts after its position. Registration raises `ArgumentError` if `handle_claim` doesn't take both.
- a `{ type: :snapshot, state:, position: }` signal among its returned signals: `state` is stored (encoded with the config's `type:`) at `position`, the position of the last history message folded into it. It's written with the claim's ack, only if that ack is for the current claim, and replaces the partition's snapshot. `position` must be below the claim's first message, or later claims will skip or double-evolve claimed messages.

## Delete-on-ack queues

By default the log is append-only and each reactor keeps its own offset cursor, so **many reactors consume the same message independently**. A reactor can instead act as a **durable work queue**, where each message is claimed once and deleted when handled.

Two ingredients:

- **`exclusive`** — declares the reactor the *sole owner* of the message types it claims. Registering it raises if another registered reactor also claims one of them, so nothing is left consuming a message the queue deletes. It is a routing marker only — it does not itself delete anything.
- **`delete: true`** on an `:ack` signal — the *only* thing that deletes the source message. Deletion is never implied by partitioning or exclusivity, so forgetting a `partition_by` can never silently drop a message.

An `exclusive` reactor claiming **by `__id`** is partitioned by `Message#id` — one partition per message: a concurrent, unordered queue (the id is indexed under the reserved key `__id`). A `Sourced::Consumer` with no `partition_by` claims that way. Id-partitioning is only allowed for `exclusive` reactors; non-exclusive ones must claim by real partition keys.

```ruby
# A concurrent, delete-on-ack job queue. Claimed by __id → one partition per
# message, so jobs run in parallel and unordered. No Sourced base class needed.
class Jobs
  def self.exclusive?     = true
  def self.claim_selector = Sourced::Selector[RunJob].by_message_id

  def self.handle_claim(claim)
    claim.messages.map do |cmd|
      run(cmd.payload)
      # append any follow-ups here, then delete the handled job on ack:
      [[{ type: :ack, delete: true }], cmd]
    end
  end
end

Sourced.register(Jobs)
```

Reactors that use the `Sourced::Consumer` mixin (for `partition_by`, `each_with_partial_ack`, and lifecycle hooks) can be queues too — declare `exclusive` and return `{ type: :ack, delete: true }` from `handle_claim`. When a queue drains, the store's housekeeping (`Store#maintain`, which the `StaleClaimReaper` runs) removes the emptied partition offsets and prunes orphaned id key-pairs.

## Background processing

Workers run in the `dispatcher` component, which spawns them into the context Sourced is started with: `Sourced.start!(task)` runs them as fibers in an `Async::Task`, and `Sourced.start!` in the current Async task (raising `Sourced::Spawner::NoTaskError` outside one); either way the call returns. Sourced runs on fibers only: start it in your server's async context, or with the supervisor. Three loops run alongside, as components of their own:

| Component | Does | Depends on |
| --- | --- | --- |
| `dispatcher.catchup_poller` | pushes every reactor to the dispatcher each `workers.catchup_interval`, as a safety net for missed notifications | `dispatcher` |
| `dispatcher.stale_claim_reaper` | heartbeats the dispatcher's workers, releases claims of dead ones and runs the store's housekeeping (`maintain`), each `housekeeping.interval` | `dispatcher` |
| `scheduled_messages.poller` | promotes due scheduled messages into the log, each `scheduled_messages.interval` | `dispatcher`, `store` |

All three are `Sourced::PeriodicTask`s: `start(context)` spawns the loop, `stop` wakes it and waits for it to finish (raising `Sourced::ShutdownTimeoutError` from the component's stop if a tick outlives the timeout), and it can start again. All three depend on the dispatcher, so they start after its workers, stop before them, and are deferred, stopped and started along with it: a process that runs the dispatcher only while it's the leader runs the pollers only then too. The scheduled messages poller depends on the dispatcher only for that; re-implement it with a dependency on `store` alone to promote scheduled messages in a process without workers. Any of them can also be deferred on its own.

A dispatcher can be stopped and started again, ex. to run workers only while a process holds a leader lock: `#stop` waits for its workers to finish their batches, and `#start(task)` runs fresh workers (it raises `Sourced::Dispatcher::StillRunningError` while the last run's workers are still running, after a stop that timed out). Messages appended while it's stopped are picked up by the catch-up poll once it starts again. Through the configuration, defer the `dispatcher` component, so booting doesn't start it, and start and stop it by key:

```ruby
Sourced.config.defer('dispatcher')
Sourced.start!(task)                                    # everything but the workers

elector.on_promote { Sourced.config.start_component!('dispatcher', task) }
elector.on_demote { Sourced.config.stop_component!('dispatcher') }
```

### Running inside a web server

To run workers in the same process as your web app, start Sourced (or the host app it's mounted in) inside the server's async context:

```ruby
Async do |task|
  Sourced.start!(task) # or App.start!(task), when Sourced is mounted in App
end
```

Forking servers should prepare Sourced before forking, and start it in each child after the fork. Preparing checks the configuration and loads what it needs without opening any connections, so no connection is shared between processes:

```ruby
# In the parent, before forking:
Sourced.config.prepare!

# In each child, after forking:
Async { |task| Sourced.start!(task) }
```

Processes that should run no workers (web processes, when a separate process runs them) set `workers.count` to 0. The pollers still run there (with no workers, the catch-up poll and heartbeats do nothing); defer the dispatcher to run none of it:

```ruby
Sourced.config.defer('dispatcher')
Sourced.start!
```

### Supervisor (standalone)

For running workers without a web server, the supervisor starts Sourced inside its `executor`, blocks until it receives INT or TERM (or `#stop`), then tears it down.

```ruby
Sourced::Supervisor.start
```

When Sourced is mounted in a host app, the supervisor boots the host's whole tree.

### How it works

1. **Store** appends messages and notifies listeners of new message types
2. **Dispatcher** routes notifications to a `WorkQueue`, mapping message types to interested reactors
3. **Workers** pop reactors from the queue, claim a partition via `Router#handle_next_for`, process messages, and ack
4. **CatchUpPoller** periodically pushes all reactors as a safety net (handles missed notifications)
5. **Store#append** persists future-dated messages in a separate `sourced_scheduled_messages` table keyed by `available_at`, appending the rest immediately
6. **ScheduledMessagePoller** runs on an interval and promotes any messages whose `available_at` is in the past into the main log
7. **StaleClaimReaper** releases claims held by dead workers

### Router (direct usage)

The router can also be used directly for testing or scripting:

```ruby
router = Sourced.router # once Sourced is started
# or one of your own: validates the reactors, and #setup! registers their consumer groups
router = Sourced::Router.new(store:, reactors: [CourseDecider], error_strategy: Sourced::ErrorStrategy.new).setup!

# Process one batch for a specific reactor
router.handle_next_for(CourseDecider)

# Drain all pending work across all reactors
router.drain
```

## Failure handling and retries

Sourced already supports consumer-group retries on failure.

- On reactor errors, `Router#handle_next_for` calls the configured error strategy (the `error_strategy` component), with the exception, the failing message and the consumer group. A reactor that defines its own `on_exception(exception, message, group)` class method handles its errors instead. Either one moves the group with `group.retry(time, exception:)` or `group.fail(exception:)` (see [Consumer group statuses](#consumer-group-statuses)), and reads `group.error_context[:retry_count]`, the retries scheduled since the group last recovered.
- If a batch fails mid-way, it is raised as `Sourced::PartialBatchError`. The error carries the already-processed `action_pairs` (which are still ack'd) and the `failed_message` the strategy receives — so partial progress is not lost.
- The default `Sourced::ErrorStrategy` marks the consumer group as `failed` immediately, recording the exception's class, message and backtrace.
- If you configure a retrying error strategy, the group becomes `retrying`: Sourced stores the next retry time in its `retry_at` column and skips claiming work for it until that time has passed. Once the partition that failed is processed, the group is `active` again, and its retry count starts again for the next failure.

So retries are built in already, but they are opt-in via the error strategy configuration.

### Example: exponential backoff retries

The error strategy is the `error_strategy` component. Implement it with a configured
`Sourced::ErrorStrategy` (or any callable):

```ruby
require 'sourced'

Sourced.config.config!('error_strategy') do
  Sourced::ErrorStrategy.new.retry(
    times: 5,
    after: 2,
    backoff: ->(retry_after, retry_count) { retry_after * (2**(retry_count - 1)) }
  )
end
```

The strategy stays mutable until Sourced starts, when the router freezes it. So
callbacks can also be registered separately, for example by a framework
integration or instrumentation layer, once the configuration is built and before
it starts:

```ruby
Sourced.config.build!

Sourced.config['error_strategy'].on_retry do |retry_count:, exception:, message:, retry_at:|
  LOGGER.warn(
    "Sourced retry ##{retry_count} for #{message.type} (#{message.id}) " \
    "at #{retry_at}: #{exception.class}: #{exception.message}"
  )
end

Sourced.config['error_strategy'].on_fail do |retry_count:, exception:, message:|
  LOGGER.error(
    "Sourced failing consumer group after #{retry_count} retries for #{message.type} (#{message.id}): " \
    "#{exception.class}: #{exception.message}"
  )
end

Sourced.start!(task)
```

`on_retry` / `on_fail` also accept any callable, or an object responding to
`#report_retry` / `#report_failure` (with the same keyword signatures) — handy
for instrumentation adapters. Multiple callbacks can be registered and fire in
registration order.

With the configuration above, failures retry after:

- retry 1: 2 seconds
- retry 2: 4 seconds
- retry 3: 8 seconds
- retry 4: 16 seconds
- retry 5: 32 seconds

After the configured retries are exhausted, the consumer group is marked as failed. Processing other partitions while a group retries doesn't recover it, so a partition that keeps failing still reaches the limit.

## Consumer groups

Each reactor class is a consumer group. The store tracks per-partition offsets so multiple reactors process the same events independently.

A group id is lowercase and dot-separated: by default the reactor's class name normalized by `Sourced::Types::GroupId` (`CrossPost::Connections::LinkedIn` → `cross_post.connections.linked_in`), and `consumer_group` normalizes what it's given the same way, raising `ArgumentError` for what it can't (`'cross post'`). The store keeps the class name too, as the group's `label` (`group_label` on the reactor), so tools can show where a group lives in code.

The lifecycle methods (`stop_consumer_group`, `start_consumer_group`, `reset_consumer_group`, `consumer_group_active?`) accept either a String group ID or any object responding to `#group_id` (e.g. a reactor class).

```ruby
store = Sourced.store

# Pass reactor classes directly
store.stop_consumer_group(CourseDecider)
store.reset_consumer_group(CourseDecider)  # reprocess from its start position once started
store.start_consumer_group(CourseDecider)
store.consumer_group_active?(CourseDecider)  # => true while workers claim it (active or retrying)

# Or use plain strings
store.stop_consumer_group('course_app.course_decider')
```

All three raise `Sourced::Store::UnknownConsumerGroupError`, naming the registered groups, for a group that isn't registered with the store (a typo, or a reactor that isn't registered): consumer groups are registered when Sourced starts.

### How workers find work

Each partition's offset records whether it has a pending message, so a claim takes the unclaimed partition with the earliest pending message in one index lookup, however many partitions are idle. Appends mark the partitions their messages are in, for the consumer groups registered in the appending process: `Sourced.start!` registers every reactor's group, in web processes too, so Sourced's own paths are covered. A script appending through a bare `Store` registers the groups it feeds, each with its reactor's `claim_selector` (`store.register_consumer_group(Reactor.group_id, Reactor.claim_selector)`): registering with another selector hands the group to that selector's rule, and the reactor's workers stop claiming it (see below). Unregistered, its appends don't mark the group's existing partitions: the store's housekeeping finds them, on its next tick, and logs a warning.

```mermaid
flowchart TD
    A["append(messages)"] -->|"marks next_position on the offsets<br/>of the partitions each message is in"| O[("offsets<br/>next_position per partition")]
    H["housekeeping tick<br/>(sweep_pending)"] -.->|"marks partitions that appends<br/>from other processes missed"| O
    W["worker: claim_next(group)"] --> G{"group active or retrying,<br/>and running under this<br/>worker's rule?"}
    G -->|no| N["nothing to claim"]
    G -->|yes| F["claim the unclaimed offset<br/>with the lowest next_position"]
    O -.-> F
    F -->|none found| D["discover new partitions<br/>(once per claim)"]
    D --> F
    F -->|claimed| R["read the partition's pending batch"]
    R -->|"empty (a false positive)"| C["recompute next_position,<br/>release, try the next offset"]
    C --> F
    R -->|messages| P["reactor handles the batch"]
    P --> K["ack: advance the cursor and<br/>recompute next_position"]
    K --> O
```

A group runs under one set of message types and partition keys, its rule, recorded on the group: the rule of the first process that registered it, then of the workers that took it. Registering a group doesn't change its rule, so a web process booting with a new deploy leaves it to the running workers. When a deploy changes a group's types, ex. a Decider gains a command or a reaction:

- The store's housekeeping (`Store#maintain`), which the stale claim reaper runs where workers run (only on the leader, when the dispatcher is deferred to one), takes its process's groups under its rule on its first tick, and checks again every tick. Taking a group marks the partitions with messages pending under the new types, including messages of a new type already in the log, so they're processed without a reset.
- Workers whose reactor claims other types (the previous deploy's, during a rolling deploy) stop claiming the group, logging a warning, and leave it to the workers that took it. When workers of two deploys run at once, the group passes between them on each one's ticks; a group taken by a process since gone (ex. an old worker restarted mid-deploy) comes back to the running workers within a tick.
- Types a reactor only evolves (its history) don't count: adding one to a Decider changes nothing here. A Projector that evolves a new type still needs a reset, to rebuild its saved projections.
- A newly claimed type is processed from each partition's cursor, which is neither the whole history nor only what comes next. When a type the group takes has messages in the log after its start position, the takeover logs a warning naming the group and the type (see [Where a new group starts](#where-a-new-group-starts)).

### Where a new group starts

A new consumer group processes the whole log by default. A reactor with side effects usually shouldn't: a new "email the customer when the order is ready" reactor would email every past customer. `start_from` declares where a new group starts:

```ruby
class OrderReadyEmails
  extend Sourced::Consumer
  partition_by :order_id
  start_from :now                     # only messages appended after the group is created
end

class Billing < Sourced::Decider
  start_from Time.utc(2027, 1, 1)     # the first message created at or after it
end

class Legacy < Sourced::Projector::StateStored
  start_from position: 120_394        # messages after a log position
end

class Digest < Sourced::Decider
  start_from -> { Time.now - 3600 }   # called once, when the group is created
end
```

The default is `:beginning`. Duck-typed reactors can define `self.start_from` too.

- **It applies once.** The store turns the setting into a position when it first registers the group, and keeps it as the group's start position. A group that exists ignores the setting, so changing it does nothing.
- **Only claiming starts there.** A reactor's history reads are unbounded, so a Decider or Machine starting at `:now` still decides with its partition's full history, invariants included.
- **Times are approximate.** A `Time` starts just before the first message, by log position, created at or after it. A message appended with an earlier `created_at` than messages before it can still be processed, even if it's from before the time.
- **A reset rewinds to the start position**, not to the beginning of the log: a group created at `:now` replays what it processed, not the history it skipped.
- **Renaming a group creates a new one.** A renamed side-effecting reactor declared `start_from :now` doesn't replay the log, but it also drops whatever the old group hadn't processed yet.
- **Projectors that start late build partial read models.** A `Projector::StateStored` only evolves what it claims. A `Projector::EventSourced` rebuilds each partition from full history, but only partitions with new messages.
- **Queues** (id-partitioned, exclusive reactors) start there too: messages queued before the group is created are never claimed. A queue usually wants `:beginning`.
- **A new reaction to existing events belongs in a new reactor.** A reactor's cursors only move with what it claims. Adding `reaction OrderReady => SendEmail` to an `Orders` decider that emits `OrderReady` but didn't react to it before makes each partition process the `OrderReady` events after its last command, which were appended before the reaction existed. Put a new side-effecting reaction to existing events in a new reactor with `start_from :now`. The store logs a warning when an existing group starts claiming a type that already has messages in the log.

### Consumer group statuses

A group's status follows `Sourced::ConsumerGroupMachine`, a statechart that isn't registered as a reactor: it's only the rules. Its states are the statuses, stored as their paths in the group's `status` column:

```mermaid
stateDiagram-v2
  [*] --> active : Start
  active --> stopped : Stop
  active --> retrying : Retry
  active --> failed : Fail
  retrying --> retrying : Retry
  retrying --> active : Recover
  retrying --> active : Start
  retrying --> failed : Fail
  retrying --> stopped : Stop
  stopped --> active : Start
  stopped --> stopped : Reset
  failed --> active : Start
  failed --> stopped : Stop
  failed --> failed : Reset
```

| Status | Claimed by workers | Accepts |
|---|---|---|
| `active` | yes | `stop` |
| `retrying` | once `retry_at` has passed | `start` (retry now), `stop` |
| `stopped` | no | `start`, `reset` |
| `failed` | no | `start`, `stop`, `reset` |

Operator commands (`stop_consumer_group`, `start_consumer_group`, `reset_consumer_group`) raise `Sourced::Store::InvalidConsumerGroupTransitionError` for a status that doesn't accept them, writing nothing, so the Router's `on_stop` / `on_start` / `on_reset` callbacks don't run either. The error has the `group_id`, `status`, `command` and the commands the status `available` accepts:

```ruby
Sourced.reset_consumer_group(CourseDecider)
# => Sourced::Store::InvalidConsumerGroupTransitionError:
#    Can't reset consumer group course_app.course_decider: it's active. It accepts: stop
```

To replay a group, stop it, reset it, and start it again:

```ruby
Sourced.stop_consumer_group(CourseDecider, 'rebuilding projections')
Sourced.reset_consumer_group(CourseDecider)  # offsets rewound; still stopped
Sourced.start_consumer_group(CourseDecider)  # reprocesses from its start position
```

Each partition's claims up to where its cursor was before the reset come back with `replaying: true`.

Workers move groups too: the error strategy's `Retry` and `Fail`, and `Recover` once the partition a retrying group failed on is processed. These never raise: where a status doesn't accept one, the group stays as it is, ex. a batch that was still running when an operator stopped the group fails afterwards, and the group stays `stopped`.

Each change is read and written in one SQLite write transaction (`BEGIN IMMEDIATE`), so a worker failing a group and an operator stopping it can't both act on the status they read.

The machine is a regular `Sourced::Machine`, so a UI can ask a group's status which commands it accepts, or draw the chart (`ConsumerGroupMachine.to_mermaid`, `.to_h`):

```ruby
group = Sourced.store.stats.groups.find { |g| g[:group_id] == 'course_app.course_decider' }
config = Sourced::ConsumerGroupMachine.configuration([group[:status]])
config.available_commands.to_a & Sourced::ConsumerGroupMachine::OPERATOR_COMMANDS
# => [Sourced::ConsumerGroupMachine::Stop]
```

### Lifecycle hooks via Router

The Router provides lifecycle methods that wrap the Store operations and invoke optional callbacks on the reactor class. This lets reactors run cleanup or setup logic when their consumer group is stopped, reset, or started.

```ruby
# Accept a reactor class or a string group_id
Sourced.stop_consumer_group(CourseDecider, 'maintenance window')
Sourced.reset_consumer_group(CourseDecider)
Sourced.start_consumer_group(CourseDecider)

# A String group_id works too — the router resolves it to the registered class,
# and so does the class name
Sourced.stop_consumer_group('course_app.course_decider')
Sourced.stop_consumer_group('CourseApp::CourseDecider')
```

These delegate to `Router#stop_consumer_group`, `Router#reset_consumer_group`, and `Router#start_consumer_group`, which:

1. Resolve the argument to a registered reactor class (raising `Sourced::Router::UnregisteredReactorError`, which names the registered reactors, if the string doesn't match any)
2. Call the corresponding `Store` method
3. Invoke the reactor's callback (`on_stop`, `on_reset`, `on_start`)

#### Defining callbacks

Override the no-op class methods on your reactor to hook into lifecycle events:

```ruby
class CourseDecider < Sourced::Decider
  partition_by :course_name

  # Called when the consumer group is stopped.
  # `message` is the optional reason string passed to stop_consumer_group.
  def self.on_stop(message = nil)
    logger.info "CourseDecider stopped: #{message}"
  end

  # Called when the consumer group is reset (offsets cleared).
  def self.on_reset
    cache.delete_matched('course_projections/*')
  end

  # Called when the consumer group is started.
  def self.on_start
    logger.info 'CourseDecider started'
  end
end
```

Reactors without custom callbacks work fine — the defaults are no-ops.

## Monitoring

`Store#stats` returns system-wide diagnostics for monitoring and debugging Sourced deployments.

```ruby
stats = store.stats
stats.max_position  # => 42 (latest position in the message log)
stats.groups        # => array of per-consumer-group hashes
```

Each group hash contains:

| Key                  | Description                                                    |
|----------------------|----------------------------------------------------------------|
| `group_id`           | Consumer group identifier (e.g. `"course_decider"`)            |
| `label`              | The reactor's class name (e.g. `"CourseDecider"`), or nil      |
| `status`             | `"active"`, `"retrying"`, `"stopped"`, or `"failed"`           |
| `retry_at`           | `Time` of next retry, or `nil`                                 |
| `error_context`      | Hash with error details (`{ retry_count: 0 }` when healthy, see below) |
| `oldest_processed`   | `MIN(last_position)` across partitions where processing started |
| `newest_processed`   | `MAX(last_position)` across partitions                          |
| `partition_count`    | Number of offset rows (partitions) for this group              |

### `error_context`

The `error_context` hash is the group's `ConsumerGroupMachine::Context`: a typed Hash, stored as JSON and decoded by its schema, so times come back as `Time`s. It's `{ retry_count: 0 }` for a healthy group, and starting or recovering a group resets it to that.

| Key                    | Present when       | Description                          |
|------------------------|--------------------|--------------------------------------|
| `:retry_count`         | Always             | Retries scheduled since the group last recovered |
| `:retry_at`            | Retrying           | `Time` of the next retry             |
| `:offset_id`           | Retrying, failed   | The partition offset whose claim failed |
| `:exception_class`     | Retrying, failed   | Exception class name (e.g. `"RuntimeError"`) |
| `:exception_message`   | Retrying, failed   | Exception message string             |
| `:exception_backtrace` | Failed             | The exception's backtrace, an Array of Strings |
| `:message`             | Stopped            | Operator-supplied reason for stopping |

A failed group that's stopped keeps its failure.

```ruby
stats = store.stats
stats.groups.each do |g|
  puts "#{g[:group_id]}: #{g[:status]} (#{g[:partition_count]} partitions, up to position #{g[:newest_processed]})"
  if g[:status] == 'failed'
    puts "  error: #{g[:error_context][:exception_class]}: #{g[:error_context][:exception_message]}"
  end
end
```

### `Store#read_offsets` — inspecting partition offsets

`read_offsets` lists individual consumer group offsets with optional filtering and cursor-based pagination. Useful for inspecting the progress and claim status of each partition.

```ruby
result = store.read_offsets
result.offsets       # => array of offset hashes
result.total_count   # => total number of matching offsets (ignoring pagination)
```

#### Parameters

| Parameter    | Type           | Default | Description                                              |
|-------------|----------------|---------|----------------------------------------------------------|
| `group_id:` | `String`, `nil` | `nil`   | Filter by consumer group. `nil` returns all groups.      |
| `limit:`    | `Integer`       | `50`    | Max offsets per page.                                    |
| `from_id:`  | `Integer`, `nil`| `nil`   | Cursor — return offsets with `id >= from_id` (inclusive). |

#### Offset hash fields

Each offset in the result is a Hash with:

| Key              | Type          | Description                                          |
|------------------|---------------|------------------------------------------------------|
| `:id`            | `Integer`     | Offset primary key (used as pagination cursor)       |
| `:group_name`    | `String`      | Consumer group identifier                            |
| `:group_status`  | `String`      | `"active"`, `"stopped"`, or `"failed"`               |
| `:partition_key` | `String`      | Partition identifier (e.g. `"device_id:dev-1"`)      |
| `:last_position` | `Integer`     | Highest acked position for this partition             |
| `:next_position` | `Integer`, `nil`| Position of a message pending for this partition, `nil` when none is |
| `:claimed`       | `Boolean`     | Whether a worker currently holds this partition       |
| `:claimed_at`    | `String`, `nil`| ISO8601 timestamp of the claim                      |
| `:claimed_by`    | `String`, `nil`| Worker ID holding the claim                         |

#### Filtering by group

```ruby
result = store.read_offsets(group_id: 'course_decider')
result.offsets.each do |o|
  puts "#{o[:partition_key]}: position #{o[:last_position]}, claimed=#{o[:claimed]}"
end
```

#### Pagination

```ruby
# First page
page1 = store.read_offsets(limit: 20)

# Next page using cursor
page2 = store.read_offsets(limit: 20, from_id: page1.offsets.last[:id] + 1)
```

#### Auto-pagination with `to_enum`

`OffsetsResult#to_enum` returns a lazy `Enumerator` that fetches subsequent pages automatically.

```ruby
# Iterate all offsets in pages of 20
store.read_offsets(limit: 20).to_enum.each do |offset|
  puts "#{offset[:group_name]} / #{offset[:partition_key]}: #{offset[:last_position]}"
end

# Works with Enumerable methods
behind = store.read_offsets(limit: 50).to_enum.lazy.select { |o|
  o[:last_position] < store.latest_position - 100
}.to_a
```

#### Array destructuring

```ruby
offsets, total_count = store.read_offsets(group_id: 'course_decider')
```

## Topology introspection

`Sourced.topology` analyses all registered reactors (deciders, projectors and machines) and returns a flat array of node structs describing the message-flow graph. Nodes are `CommandNode`, `EventNode`, `AutomationNode` (for reactions), and `ReadModelNode` (for projectors' read models). Each node has at least `type`, `id`, `name`, `group_id`, `group_label` (its reactor's class name, for display), and depending on kind, `consumes` / `produces` / `schema`.

```ruby
Sourced.register(CourseDecider)
Sourced.register(EnrolmentDecider)
Sourced.register(CourseCatalogReadModel)

Sourced.topology.each do |node|
  puts "#{node.type}: #{node.name}"
end
# command: CourseApp::CreateCourse
# event: CourseApp::CourseCreated
# command: CourseApp::EnrolStudent
# automation: reaction(CourseCreated)
# readmodel: CourseApp::CourseCatalogReadModel
# ...
```

The topology is a component that depends on every registered reactor, available once Sourced is built: `Sourced.config.build!` gets there without touching the database or starting workers. It's built on its first read, since most processes never need it, and kept until the registry changes. Typical uses are generating [Event Modeling](https://eventmodeling.org/) diagrams, debugging "which reactor produces this event", or driving visual service-dependency tooling.

```ruby
# Which commands produce the `courses.created` event?
Sourced.topology
  .select { |n| n.type == 'command' && n.produces.include?('courses.created') }
  .map(&:name)
```

Command and automation nodes for Deciders' and projectors' handlers produce what each `command Cmd => A | B` and `reaction Evt => C | D` declares, with no parsing of their blocks. A machine's command node lists its target states' types (and those its `always` steps lead to), the data events it declares, its `Finished` when a target is a root final, and the `Started` of the children its `starts:` declares. Machine entry and `after` actions (`actions(<path>)`, producing what they declare), exit actions (`exit(<path>)`, consuming the transitions that can leave the state), `on` transitions, joins, and starting or stopping children appear as automations.

For a machine's own shape, `MyMachine.to_mermaid` returns a Mermaid `stateDiagram-v2`: states, regions as concurrent sections, compound states as nested states, and transitions labelled with the commands, events (`on PaymentCaptured`), joins (`done`, `always [guard]`) that take them, `/ starts LineItemMachine` for the children a handler starts, and `(H)` / `(H*)` for history targets. Data-only handlers that start children, and the children a state `stops`, go in a note on the state.

To render a machine yourself, `MyMachine.to_h` returns its definition as a JSON-serializable Hash. It borrows XState's vocabulary and nesting (`states`, `initial`, `type: 'parallel' | 'compound' | 'final' | 'history'`, `on`, `always`, `entry` / `exit`, `after`, `invoke`). States are keyed by name and identified by path, each command or `on` event is one transition (with `kind: 'command' | 'event'`) listing every state it may move to and the children it `starts` (by `group_id`, with `starts_optional` for `| nil`), a state lists the children it `stops`, a state's `start` is its `invoke`, the machine's `children` have `kind: 'spawn'` (started by handlers) or `'invoke'` (by a state), and a region's initial position is a node of its own. An instance's `#to_h` returns the same Hash with every `status` key filled in, which is `nil` in the definition:

```ruby
OrderMachine.to_h                    # the definition: every status is nil

order, = Sourced.load(OrderMachine, order_id: 'o1')
order.to_h                           # the same keys, with the instance's status
order.to_h[:status]                  # => { active: true, current: 'placed', done: false,
                                     #      value: { 'placed' => { 'payment' => 'placed.payment.paying', 'shipping' => 'placed.shipping.initial' } } }

result = Sourced.handle!(OrderMachine, PlaceOrder.new(payload: { order_id: 'o1', total: 10 }))
result.reactor.to_h                  # status after the command, including the events it decided
```

- A region's status is `{ active:, current:, done: }`. The machine's (its root region's) adds `value`, the current configuration, by path.
- A state's is `{ active:, visited:, entered_by: }`. Visited means entered since its region was last entered, and `entered_by` is the event that entered an active state (`id`, `type`, `at`).
- A child's is `{ instances: [{ keys:, state:, final: }] }`.
- The domain `context` isn't included.

`OrderMachine.load(order_id: 'o1')` returns a `Snapshot` (`value`, `context`, `children`) without building a reactor instance yourself.

## Testing

Sourced ships with RSpec helpers for Given-When-Then testing of deciders, machines, projectors and inline projectors. The helpers call `handle_batch` directly — no store, router, or consumer group setup needed.

```ruby
require 'sourced/testing/rspec'

RSpec.configure do |config|
  config.include Sourced::Testing::RSpec
end
```

### Testing deciders

`with_reactor` takes a decider class and partition attributes, then chains `.given` (history), `.when` (command), and `.then` (expected outcomes).

```ruby
RSpec.describe CourseDecider do
  include Sourced::Testing::RSpec

  it 'creates a course' do
    with_reactor(CourseDecider, course_name: 'Algebra')
      .when(CreateCourse, course_id: 'c1', course_name: 'Algebra')
      .then(CourseCreated, course_id: 'c1', course_name: 'Algebra')
  end

  it 'rejects duplicate course names' do
    with_reactor(CourseDecider, course_name: 'Algebra')
      .given(CourseCreated, course_id: 'c1', course_name: 'Algebra')
      .when(CreateCourse, course_id: 'c2', course_name: 'Algebra')
      .then(RuntimeError, "Course 'Algebra' already exists")
  end

  it 'produces no events for a no-op command' do
    with_reactor(CourseDecider, course_name: 'Algebra')
      .when(SomeNoopCommand, course_name: 'Algebra')
      .then([])
  end
end
```

#### Multiple expected messages

When a decider produces events and reactions, pass all expected messages as instances:

```ruby
it 'produces event and reaction' do
  with_reactor(EnrolmentDecider, course_id: 'c1')
    .given(CourseCreated, course_id: 'c1', course_name: 'Algebra')
    .when(EnrolStudent, course_id: 'c1', student_id: 's1')
    .then(
      StudentEnrolled.new(payload: { course_id: 'c1', student_id: 's1' }),
      NotifyStudent.new(payload: { student_id: 's1' })
    )
end
```

#### Block form

Pass a block to `.then` to receive the raw action pairs for custom assertions:

```ruby
it 'inspects action pairs' do
  with_reactor(CourseDecider, course_name: 'Algebra')
    .when(CreateCourse, course_id: 'c1', course_name: 'Algebra')
    .then { |pairs|
      actions, source_msg = pairs.first
      append = Array(actions).find { |a| a.is_a?(Sourced::Actions::Append) }
      expect(append.messages.first).to be_a(CourseCreated)
    }
end
```

#### `.then!` — run sync and after_sync actions

Use `.then!` instead of `.then` to execute both `sync` and `after_sync` actions before assertions:

```ruby
it 'runs sync block' do
  with_reactor(CourseDecider, course_name: 'Algebra')
    .when(CreateCourse, course_id: 'c1', course_name: 'Algebra')
    .then! { |pairs| ... }
end
```

### Testing projectors

Projectors use `.given` (events to evolve) and `.then` with a block that receives a result whose `context` is the projected context. `.when` is not supported — projectors don't handle commands.

#### StateStored

```ruby
RSpec.describe ItemReadModel do
  include Sourced::Testing::RSpec

  it 'builds context from events' do
    with_reactor(ItemReadModel, list_id: 'L1')
      .given(ItemAdded, list_id: 'L1', name: 'Apple')
      .given(ItemAdded, list_id: 'L1', name: 'Banana')
      .then { |r| expect(r.context[:items]).to eq(['Apple', 'Banana']) }
  end

  it 'handles removal' do
    with_reactor(ItemReadModel, list_id: 'L1')
      .given(ItemAdded, list_id: 'L1', name: 'Apple')
      .and(ItemArchived, list_id: 'L1', name: 'Apple')
      .then { |r| expect(r.context[:items]).to eq([]) }
  end

  it 'runs sync actions with then!' do
    with_reactor(ItemReadModel, list_id: 'L1')
      .given(ItemAdded, list_id: 'L1', name: 'Apple')
      .then! { |r| expect(r.context[:synced]).to be true }
  end
end
```

#### EventSourced

Same API — the helper creates an instance, evolves from all given messages, and yields the result:

```ruby
RSpec.describe CatalogReadModel do
  include Sourced::Testing::RSpec

  it 'rebuilds context from full history' do
    with_reactor(CatalogReadModel, course_id: 'c1')
      .given(CourseCreated, course_id: 'c1', course_name: 'Algebra')
      .given(StudentEnrolled, course_id: 'c1', student_id: 's1')
      .then { |r| expect(r.context[:students]).to eq(['s1']) }
  end
end
```

### Testing inline projectors

A bare `Sourced::Projector::Inline` takes the same `.given` / `.then` chain: the helper builds it, evolves the given messages, and yields the result. Inline projectors take no partition attributes and produce no messages, so passing attributes, `.when` and expected messages raise; an exception class asserts an error raised while evolving.

```ruby
RSpec.describe CartProjector do
  include Sourced::Testing::RSpec

  it 'collects added items' do
    with_reactor(CartProjector)
      .given(ItemAdded, cart_id: 'c1', item_id: 'i1')
      .given(ItemAdded, cart_id: 'c1', item_id: 'i2')
      .then { |r| expect(r.context[:items]).to eq(%w[i1 i2]) }
  end
end
```

### Testing machines

`with_reactor` takes a machine as it does a decider. `.given` is the history, `.when` a command (or another reactor's event that an `on` takes), and `.then` the state and data events it appends.

`.at(State)` puts the machine at a state first. It appends to the history the state event that a move there would append from where the history leaves it, entering the state's ancestors and default sub-states, with `trigger: 'at'`. It's setup, like `given`, so no entry actions, timers or eventless steps run. Chain several `.at` calls to position parallel regions, mixed with `.given`. For a part mounted more than once, pass the path of the placement you mean, as in `.at('booking.backup.holding')`. `#history` returns the history so far.

```ruby
with_reactor(OrderMachine, order_id: 'o1')
  .at(OrderMachine::Paying)                  # placed, payment at paying
  .when(ExpirePayment, order_id: 'o1')
  .then(OrderMachine::Cancelled, order_id: 'o1', trigger: ExpirePayment.type,
                                 source: 'placed.payment.paying', target: 'cancelled',
                                 exited: %w[placed.payment.paying placed], entered: %w[cancelled])
```

To test entry and exit actions, timers and reactions, pass the claimed state event to `.when`. The machine reacts to it as a worker would, and `.then` lists what it dispatches.

### Message matching

`.then` compares messages by **class** and **payload** only. Fields like `id`, `created_at`, `causation_id`, `correlation_id`, and `metadata` are ignored, so tests don't need to match auto-generated values.

## Full example

See `examples/app/` for a complete Sinatra application with:
- Two deciders (course creation with name uniqueness, student enrolment with capacity limits)
- An event-sourced projector writing JSON files
- Synchronous command handling via `Sourced.handle!` in HTTP endpoints
- Background worker processing in the same process as the web server

## Setup & configuration

### Configuration

`Sourced.config` is a tree of typed components (built with [sourced-component](https://github.com/ismasan/sourced-component)), each with a default implementation:

| Component | Type | Default |
| --- | --- | --- |
| `logger` | `#debug`, `#info`, `#warn`, `#error` | `Logger.new($stdout)` |
| `db` | `Sequel::Database` | in-memory SQLite, disconnected on teardown |
| `notifier` | see [Notifier](#notifier) | `Sourced::InlineNotifier` |
| `executor` | `#start` | `Sourced::AsyncExecutor`: what `Sourced::Supervisor` runs workers in |
| `error_strategy` | `#call` | `Sourced::ErrorStrategy` |
| `store` | `Sourced::Config::StoreInterface` | `Sourced::Store` over `db`. Sets itself up on start |
| `store.table_prefix` | `String` (an identifier) | `'sourced'`: tables are named `sourced_messages`, ... |
| `store.install_tables` | `Boolean` | `false`: whether the store creates its tables on start. Apps use a [migration](#database-setup) |
| `router` | `Sourced::Router` | routes to the reactors in `Sourced.registry`, using `store` and `error_strategy`. Rebuilt when the registry changes |
| `topology` | `Array` | the message-flow graph of the reactors in `Sourced.registry`, built on its first read. Rebuilt when the registry changes |
| `workers.count` | `Integer` (0 or more) | `2` |
| `workers.batch_size` | `Integer` | `50`: messages per claim |
| `workers.max_drain_rounds` | `Integer` | `10`: drain iterations per pickup |
| `workers.catchup_interval` | `Numeric` | `5`: seconds between catch-up polls |
| `workers.shutdown_timeout` | `Numeric` | `30`: seconds a stop waits for workers to finish their batches before raising `Sourced::ShutdownTimeoutError` |
| `housekeeping.interval` | `Numeric` | `30`: seconds between heartbeat/reap cycles |
| `housekeeping.claim_ttl_seconds` | `Integer` | `120`: stale claim threshold |
| `scheduled_messages.interval` | `Numeric` | `5`: seconds between promotions of due scheduled messages |
| `scheduled_messages.poller` | `Sourced::ScheduledMessagePoller` | promotes them, started and stopped with the dispatcher (see [Background processing](#background-processing)) |
| `dispatcher` | `Sourced::Dispatcher` | runs the workers; on stop, waits for them to finish their batches |
| `dispatcher.catchup_poller` | `Sourced::CatchUpPoller` | the catch-up poll, started and stopped with the dispatcher |
| `dispatcher.stale_claim_reaper` | `Sourced::StaleClaimReaper` | heartbeats and reaping, started and stopped with the dispatcher |

Implement (or re-implement) any of them, then boot:

```ruby
require 'sourced'

# Values
Sourced.config.config!('workers.count') { 4 }
Sourced.config.config!('store.table_prefix') { 'billing' } # billing_messages, billing_consumer_groups, ...

# A value with lifecycle hooks
Sourced.config.component!('db') do
  build { Sequel.sqlite('my_app.db') }
  teardown(&:disconnect)
end

Sourced.register(CourseDecider)
Sourced.start!(task) # build every component, set up the store and consumer groups, start workers as fibers in task
# ...
Sourced.teardown! # stop workers, then tear down in reverse dependency order
```

Values are checked against their types when they're built, so `config!('workers.count') { '4' }` fails the boot naming `workers.count`. Preparing compiles the store's codec, and building only constructs objects: the store checks its tables are there and compiles its codec (and creates the tables first, if `store.install_tables`), and the router registers consumer groups, when Sourced starts.

Re-implementing a component replaces its lifecycle hooks along with how it's built. Overriding `db` (ex. a file-backed SQLite database) or `store.table_prefix` keeps the store's setup, but a re-implemented `store` must bring its own. A component can depend on others, too:

```ruby
Sourced.config.component!('store', %w[db notifier logger]) do
  build { |db, notifier, logger| MyStore.new(db, notifier:, logger:) }
  start { |store, _| store.connect! } # whatever this store needs on start
end
```

`Sourced.store`, `Sourced.router` and `Sourced.topology` read components, and raise `Sourced::Component::NotBuiltError` until Sourced is built. A torn-down tree can't be started again (`Sourced::Component::TornDownError`): `Sourced.reset!` drops it, so the next `Sourced.config` is a fresh one with no reactors, which specs use between examples.

Settings can come from ENV, decoded into each component's type:

```ruby
Sourced.config.env('SOURCED_WORKERS' => 'workers.count', 'SOURCED_BATCH_SIZE' => 'workers.batch_size')
```

#### Mounting Sourced in an app

An app that uses sourced-component for its own configuration mounts Sourced, wires Sourced's components to its own, and boots everything together. Dependencies are resolved in the app's tree, so `['db']` below is the app's `db`:

```ruby
App = Sourced::Component.new
App.declare('db', Sequel::Database)
App.component!('db') do
  build { Sequel.sqlite('my_app.db') }
  teardown(&:disconnect)
end

App.mount('sourced', Sourced)
App.config!('sourced.db', ['db']) { |db| db }      # share the app's connection
App.config!('sourced.workers.count') { 4 }

Sourced.register(CourseDecider)                    # still registered through Sourced

Async { |task| App.start!(task) }
```

The app's override of `sourced.db` replaces Sourced's default along with its teardown, so the app's own `db` component owns the connection. `Sourced.store` and friends read the same components as `App['sourced.store']`.

#### Inspecting the configuration

The tree describes itself before anything is built, which is handy for tooling and debugging:

```ruby
puts Sourced.config.tree                # how components are nested, and who implemented each
puts Sourced.config.graph.to_mermaid    # a Mermaid flowchart of their dependencies
```

### Notifier

When a store appends messages it announces the appended types through a **notifier**, and the dispatcher subscribes to that notifier so a worker picks the messages up immediately instead of on the next catch-up poll. The default `Sourced::InlineNotifier` is in-process: it only wakes workers running in the process that appended. When appends happen in other processes (several web workers appending, one process running the dispatcher), assign a notifier that crosses the boundary:

```ruby
Sourced.config.config!('notifier') { MyPubSubNotifier.new }
```

A notifier implements `subscribe(callable)`, `notify_new_messages(types)`, `notify_reactor_resumed(group_id)`, `start` and `stop`; `Sourced::InlineNotifier` is the reference implementation. The default `store` is built with the `notifier` component; a store built by hand takes one as `Store.new(db, notifier:)`, and gets an `InlineNotifier` of its own otherwise. Appends are announced after the outermost transaction commits (never on rollback), so a notifier is free to do IO: it runs once the rows are visible and no write lock is held. The catch-up poll remains the safety net for notifications that never arrive.

### Codecs

Messages are declared in native Ruby types; a **codec** translates them to and from
the JSON the store writes. The codec is `Plumb::Codec::JSON`, and it covers `String`,
`Integer`, `Float`, booleans, `nil`, hashes, arrays, nested payload structs, unions
and nullables (all JSON-native, passed through untouched), plus `Date`, `Time`
(ISO 8601, microsecond precision), `Symbol`, `BigDecimal`, `URI` and `Range`.

To store a type it doesn't know, write a Plumb encoder and register it on the codec:

```ruby
Money = Data.define(:cents, :currency)

class MoneyEncoder < Plumb::Encoder[
  Types::Hash[cents: Integer, currency: String] => Types::Any[Money]
]
  def encode(money) = { cents: money.cents, currency: money.currency }
  def decode(hash)  = Money.new(cents: hash[:cents], currency: hash[:currency])
end

Plumb::Codec::JSON.encoder MoneyEncoder
```

Register encoders, and define message types,
before Sourced is prepared (`Sourced.config.prepare!`, which `build!` and `start!` run too), which is when the store compiles them in — an encoder or type added
after that is not picked up. Registration lasts for the life of the process.

Compiling a codec onto a type is a deep type rewrite, so it happens once, when Sourced is prepared,
for every registered message type. The compiled registry is then frozen: storing or
reading a message type that wasn't compiled raises. Preparing touches no database, so a forking
server can prepare once in the parent, after loading the app, and its workers share the compiled codec.

**A message type the store can't serialize fails the boot**, naming the message and the
attribute:

```
Plumb::TypeError: cannot apply Plumb::Codec::JSON[...] (decode) to OrderPlaced::Payload:
  field `total` (Money) matches no encoder and is not covered by its noop types.
  Register an encoder for it, or declare it with .noop.
```

Two things the codec does not reach:

- **`metadata` is untyped**, so it's written as-is and must hold JSON-native values.
  A `Time` in metadata comes back as a String.
- **Free-form payload attributes** take `Sourced::Types::JSONData` (any JSON value,
  recursively). It accepts what a JSON document can carry and rejects the rest — a
  `Date` or a `Symbol` — at append time.

### Database setup

The migration creates the tables and indexes, and sets the database to `journal_mode = WAL`: a property of the file, so once is enough, and it runs outside a transaction (SQLite can't change the journal mode inside one; every statement is idempotent, so a half-applied run is re-run). `Store#install!` applies the same migration directly, for scripts, tests and quick prototyping. Per-connection settings are the connection's: Sequel's SQLite adapter enables foreign keys and a 5s busy timeout on each connection it opens, configurable with `Sequel.sqlite(path, foreign_keys:, timeout:)`. On start, Sourced has the connections wait for a locked database by sleeping in Ruby between retries (`Sourced::Store::BusyHandler`), so a fiber waiting for a lock another process holds yields to the scheduler instead of blocking every fiber on its thread. SQLite has one writer, so the process's writes also take turns, in order, and one at a time waits for SQLite's lock: otherwise the process's other fibers take the lock whenever it's free, ahead of the one waiting. These are two Sequel extensions, `:sourced_sqlite_busy_wait` and `:sourced_sqlite_write_queue`, which you can apply to databases of your own with `db.extension`. Every write through the database takes its turn, your own included, and waiting for a turn times out like waiting for the lock (`Sequel.sqlite(path, write_queue_timeout:)`, else `timeout:`). So use a separate database object for long read transactions, or for work that shouldn't wait behind Sourced's writes, ex. reporting or slow imports. A wait that still times out raises `Sourced::Store::BusyError`; workers release the claim they were processing and retry it later.

When Sourced starts, the `store` component checks the tables are there, raising `Store::NotInstalledError` if not, and compiles the message codec. Planner statistics are refreshed by the store's housekeeping (`Store#maintain`, which the stale claim reaper runs on every tick), with `PRAGMA optimize`, which analyzes only the tables that are new or have grown a lot since. By default, booting Sourced doesn't create tables. Set `store.install_tables` for environments without migrations, ex. an in-memory database in tests, and the store installs them on start, before setting up:

```ruby
Sourced.config.config!('store.install_tables') { true }
```

#### Quick setup (e.g. scripts, tests)

```ruby
db = Sequel.sqlite('my_app.db')
store = Sourced::Store.new(db)
store.install!
store.message_codec.compile!
```

#### Exporting a Sequel migration

Use `Store#copy_migration_to` to generate a migration file compatible with `Sequel::Migrator`:

```ruby
db = Sequel.sqlite('my_app.db')
store = Sourced::Store.new(db)

# Option 1: pass a directory (uses a default filename)
store.copy_migration_to('db/migrations')

# Option 2: pass a block for full control over the path
store.copy_migration_to do
  "db/migrations/#{Time.now.strftime('%Y%m%d%H%M%S')}_create_sourced_tables.rb"
end
```

Then run your migrations as usual:

```bash
sequel -m db/migrations sqlite://my_app.db
```

#### Custom table prefix

By default, tables are prefixed with `sourced_` (e.g. `sourced_messages`, `sourced_consumer_groups`). Configure `store.table_prefix` to customise this — for example when running multiple Sourced stores in the same database:

```ruby
Sourced.config.config!('store.table_prefix') { 'billing' }
```

A store built by hand takes it as `prefix:`:

```ruby
store = Sourced::Store.new(db, prefix: 'billing')
store.install!
# Creates: billing_messages, billing_key_pairs, billing_consumer_groups, ...
```

The prefix is carried through to exported migrations automatically.

#### Using the Installer directly

The installer is also available as a standalone object, which is useful for Rake tasks or setup scripts:

```ruby
installer = Sourced::Installer.new(db, logger: Logger.new($stdout), prefix: 'sourced')
installer.install       # create tables
installer.installed?    # check if tables exist
installer.uninstall     # drop tables (test env only)
installer.copy_migration_to('db/migrations')
```
