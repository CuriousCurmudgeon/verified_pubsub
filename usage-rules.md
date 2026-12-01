# Rules for VerifiedPubSub

VerifiedPubSub puts a manifest of topics and events over `Phoenix.PubSub`. Then a typo or
an unhandled event is a compile error. A project can move to it one topic at a time, so
raw `Phoenix.PubSub` code for other topics can stay next to it.

## Never bypass the manifest for a declared topic

The checks work only when each broadcast and subscription goes through the manifest. For
a topic that a manifest declares:

- Do not call `Phoenix.PubSub.broadcast/3`, `subscribe/2` or a similar function on it
  directly. Do not build its wire topic by hand. Use the macros below.
- Do not write `handle_info/2` clauses that match `%VerifiedPubSub.Message{}`. Use
  `handle_broadcast`.
- Do not send it a tuple like `{:adopted, pet}`. Broadcast a declared event with a payload
  map. A subscriber matches only `%VerifiedPubSub.Message{}`, so a raw term never gets to
  `handle_broadcast`.

Leave raw `Phoenix.PubSub` code for undeclared topics as it is, unless the user asks you to
move it. When the event is known only at runtime, write one private function clause for
each event. Each clause calls the macro with literal atoms:

```elixir
defp notify(:adopted, pet), do: broadcast!(:pets, %{owner_id: pet.owner_id}, :adopted, %{id: pet.id})
defp notify(:rehomed, pet), do: broadcast!(:pets, %{owner_id: pet.owner_id}, :rehomed, %{id: pet.id})
```

## Declare topics in the manifest

```elixir
defmodule MyApp.Topics do
  use VerifiedPubSub.Manifest, pubsub: MyApp.PubSub

  topic :pets, ["owners", :owner_id, "pets"] do
    message :adopted do
      field :id, :string
      field :pet, MyApp.Pet
      field :species, :atom
      field :tricks, {:list, :string}
      field :nickname, :string, required: false
    end

    message :rehomed do
      field :id, :string
    end
  end

  topic :system, ["system"] do
    message :alert do
      field :text, :string
    end
  end
end
```

- The segment list is the wire topic. A `:` joins its segments. A string is a literal
  segment, and an atom is a param. The params come from the segments. Never declare them
  separately.
- Field types: `:string`, `:integer`, `:float`, `:boolean`, `:atom`, `:map`, `:list`,
  `:any`, `{:list, type}`, or a struct module.
- With `required: false`, the key can be absent or `nil`. A field is required by default.
- Document a topic, an event, or a field with `description "..."` inside the block, or
  `message :rehomed, description: "..."` without a block. Not both. The manifest lists
  each topic, event, and field in its `@moduledoc`, so do not list them by hand.
- A manifest change stops the compile of each call site that it affects. Fix each call
  site. Do not make the manifest less strict to silence the errors.

## Broadcast

```elixir
defmodule MyApp.Pets do
  use VerifiedPubSub, manifest: MyApp.Topics

  def notify_adopted(pet) do
    broadcast!(:pets, %{owner_id: pet.owner_id}, :adopted, %{
      id: pet.id,
      pet: pet,
      species: pet.species,
      tricks: pet.tricks
    })
  end
end
```

- The argument order is always `topic, params, event, payload`.
- A topic without params takes no params argument: `broadcast!(:system, :alert, %{text: "hi"})`.
- These are macros, so the topic and the event must be **literal atoms**. A pipe cannot
  pass a value into them, `&` cannot capture them, and `apply/3` cannot call them. A call
  site can build the params and the payload at runtime.
- The params map holds only the declared params: `%{owner_id: pet.owner_id}`, not `pet`.
  Subscribers receive the whole map in `message.params`, also its other keys.
- The payload is a map of **exactly** the declared fields. Never pass a struct or an Ecto
  schema as the payload. Never add undeclared keys. Put a struct inside a field instead:
  `%{pet: pet}`.
- An event without fields takes `%{}` as its payload, never `nil` or a bare value.
- Do not put a topic param in the payload. Subscribers get it from the params pattern or
  from `message.params`.
- Each broadcast checks the field types at runtime. Give each field the type of the real
  value, for example `:integer` for an integer ID.
- The compiler checks the keys of the payload only when it is a map written in the call.
  For a variable, a `Map.take/2`, or a helper, the check happens at runtime.
- `broadcast/4` returns `{:error, term}` only when the transport fails. Like `broadcast!/4`,
  it raises `PayloadError`, `TopicError`, and `KeyError`.
- Broadcast after the transaction commits, not in `Repo.transaction` or `Ecto.Multi.run`.
  Otherwise subscribers can read data that is not committed, and a rollback cannot recall
  the message.
- `broadcast_from!(self(), :pets, params, :adopted, payload)` skips the sender. Use it in a
  LiveView that writes to a topic and also subscribes to it. A context function that the
  LiveView calls runs in the LiveView process, so `self()` is correct there. In a `Task` or
  an Oban job, pass the pid of the LiveView.
- `topic(:pets, %{owner_id: id})` returns the wire topic, when you need it.

## Subscribe and handle

```elixir
defmodule MyAppWeb.PetsLive do
  use MyAppWeb, :live_view
  use VerifiedPubSub.Subscriber, manifest: MyApp.Topics

  def mount(_params, _session, socket) do
    if connected?(socket) do
      :ok = subscribe(:pets, %{owner_id: socket.assigns.owner.id})
    end

    {:ok, stream(socket, :pets, [])}
  end

  handle_broadcast :pets, :adopted, payload, socket do
    {:noreply, stream_insert(socket, :pets, payload.pet)}
  end

  handle_broadcast :pets, %{owner_id: owner_id}, :rehomed, %{id: id}, socket do
    {:noreply, assign(socket, :last_rehomed, {owner_id, id})}
  end
end
```

- `use VerifiedPubSub.Subscriber` also imports the broadcast macros. Do not also add
  `use VerifiedPubSub`.
- `handle_broadcast` is a macro at module level, not a `def`. Use it in GenServers and in
  LiveViews. It takes `topic, event, payload_pattern, state`. With params, it takes
  `topic, params_pattern, event, payload_pattern, state`, the same order as `broadcast!`.
- When many events have the same handler, give `handle_broadcast` a list of events in the
  place of the event: `handle_broadcast :pets, [:adopted, :renamed], payload, socket`. Do not
  write one identical clause for each event. A payload pattern must fit each event in the
  list. To read the event, match `%VerifiedPubSub.Message{event: event}`.
- Put the params right after the topic, never in the payload pattern. A params pattern can
  name a subset of the params.
- **The module must handle or ignore each event on each topic that it handles**, or the
  module does not compile. Ignore the events that the module does not need:
  `ignore_broadcast :pets, :rehomed` or `ignore_broadcast :pets, [:adopted, :rehomed]`.
- In a LiveView, subscribe only when `connected?(socket)`.
- Your own `handle_info/2` clauses still work next to `handle_broadcast`. They match after
  the generated clauses. So keep the existing clauses for topics that are not in the
  manifest.
- A module with handlers loses the default `handle_info/2`. When the process receives other
  messages, add your own catch-all `def handle_info(_msg, state), do: {:noreply, state}`
  after the handlers.
- When you match on literal param values, end with a clause that matches any value.
  Otherwise a message with a different value raises `FunctionClauseError`.

## Test

Subscribe the test process, then match the message. The params keep their original types.

```elixir
use VerifiedPubSub, manifest: MyApp.Topics

test "notifies the owner" do
  :ok = subscribe(:pets, %{owner_id: 7})
  MyApp.Pets.notify_adopted(%MyApp.Pet{id: "p1", owner_id: 7, species: :cat, tricks: []})

  assert_receive %VerifiedPubSub.Message{event: :adopted, params: %{owner_id: 7}, payload: %{id: "p1"}}
end
```

## Find where a topic is in use

Run `mix verified_pubsub.topics TOPIC [EVENT] --format json` before you change or remove an
event. It misses `.exs` tests and raw `Phoenix.PubSub` calls, so grep for those too.

## Move an existing topic into the manifest

Search the project for the wire topic, also interpolated forms like `"owners:#{id}:pets"`.
Declare segments that build the same wire topic. Subscribers then receive a
`%VerifiedPubSub.Message{}`, not the old term. A raw `handle_info/2` raises
`FunctionClauseError` on it, or a catch-all drops it. So convert each broadcaster and each
subscriber in the same change, and remove the old `handle_info/2` clauses of the topic.

## Fix the errors

| Error | Fix |
| --- | --- |
| `... declares no :x` in a `handle_broadcast` | The payload pattern names an undeclared key. When it is a param, move it right after the topic. |
| `VerifiedPubSub.PayloadError` (runtime) | Build the payload with exactly the declared keys and types. |
| `VerifiedPubSub.TopicError` (runtime) | A param value was empty or had a `:` in it. `nil` is empty, so a `nil` foreign key raises. |
| `KeyError` from a broadcast | A params map built at runtime does not have a param of the topic. |
