# VerifiedPubSub

[![CI](https://github.com/CuriousCurmudgeon/verified_pubsub/actions/workflows/ci.yml/badge.svg)](https://github.com/CuriousCurmudgeon/verified_pubsub/actions/workflows/ci.yml)
[![Hex.pm](https://img.shields.io/hexpm/v/verified_pubsub.svg)](https://hex.pm/packages/verified_pubsub)
[![Docs](https://img.shields.io/badge/hex-docs-purple.svg)](https://hexdocs.pm/verified_pubsub)

Compile-time verified PubSub for Elixir. It applies the idea of verified routes to topics
and events. Declare your topics and events once. Then a typo is a compile error, not a
message that no process receives.

VerifiedPubSub is before version 1.0, so its API can change between minor versions. The
[changelog](CHANGELOG.md) lists each change.

## Installation

VerifiedPubSub needs Elixir 1.16 or later. It broadcasts through a
[`Phoenix.PubSub`](https://hexdocs.pm/phoenix_pubsub) that your application starts.

With [Igniter](https://hexdocs.pm/igniter):

```sh
mix igniter.install verified_pubsub
```

The installer does these steps:

- It adds the formatter import.
- It finds the `Phoenix.PubSub` that your application starts, or adds one.
- It creates an empty `MyApp.Topics` manifest that uses that `Phoenix.PubSub`.

To install by hand, add the dependency:

```elixir
def deps do
  [
    {:verified_pubsub, "~> 0.3.0"}
  ]
end
```

Start a `Phoenix.PubSub` in your supervision tree:

```elixir
children = [{Phoenix.PubSub, name: MyApp.PubSub}]
```

Then add the formatter import, so that the DSL has no parentheses:

```elixir
# .formatter.exs
[import_deps: [:verified_pubsub]]
```

## Declare your topics and events

```elixir
defmodule MyApp.Topics do
  use VerifiedPubSub.Manifest, pubsub: MyApp.PubSub

  topic :pets, ["owners", :owner_id, "pets"] do
    message :adopted do
      field :id, :string
      field :name, :string
    end

    message :rehomed do
      field :id, :string
    end
  end

  topic :treats, ["owners", :owner_id, "treats"] do
    message :given do
      field :pet_id, :string
      field :from_owner_id, :string
      field :treat, :atom
    end
  end
end
```

`:pets` is the name that call sites use. The list is the wire topic. A `:` joins its
segments, so this wire topic is `"owners:<owner_id>:pets"`. A string is a literal segment,
and an atom is a param.

Each `message` declares one event on its topic. Its `field`s declare the keys that the
payload of that event must have. A payload is a map of exactly those fields. To make a
field optional, add `required: false` to it.

A field can have a struct module as its type, as `field :pet, MyApp.Pet`. The manifest
keeps only the name of the module. So a change to `MyApp.Pet` does not compile the
manifest again, or the modules that use the manifest.

## Document your topics

The manifest writes its own docs. Its `@moduledoc` gets a `## Topics` section. The section
lists the wire pattern of each topic, its events, and the fields and types of each event.
So the docs always agree with the checks of the manifest. To say what a topic, an event,
or a field means, add a `description`. Put it inside the block, or use a keyword when
there is no block:

```elixir
topic :pets, ["owners", :owner_id, "pets"] do
  description "Pets of one owner."

  message :adopted do
    description "The owner adopted a pet."
    field :pet, MyApp.Pet, description: "The adopted pet."
  end

  message :rehomed, description: "The pet moved to a new owner."
end
```

A `@moduledoc` that you write stays first. `@moduledoc false` keeps the manifest out of the
docs.

## Broadcast

```elixir
defmodule MyApp.Pets do
  use VerifiedPubSub, manifest: MyApp.Topics

  def adopt(attrs) do
    with {:ok, pet} <- insert(attrs) do
      broadcast!(:pets, %{owner_id: pet.owner_id}, :adopted, %{
        id: pet.id,
        name: pet.name
      })

      {:ok, pet}
    end
  end
end
```

Any owner can give a treat to the pet of any owner. The broadcast goes to the owner of the
pet:

```elixir
broadcast!(:treats, %{owner_id: pet.owner_id}, :given, %{
  pet_id: pet.id,
  from_owner_id: giver.id,
  treat: :biscuit
})
```

A LiveView that writes to a topic and also subscribes to it usually wants to skip the
sender:

```elixir
broadcast_from!(self(), :pets, %{owner_id: id}, :adopted, payload)
```

## Subscribe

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
    {:noreply, stream_insert(socket, :pets, payload)}
  end

  ignore_broadcast :pets, :rehomed
end
```

The module must handle or ignore each event on a subscribed topic. To match on the params
of the topic, put them where a broadcast puts them:

```elixir
handle_broadcast :pets, %{owner_id: owner}, :adopted, payload, socket do
  {:noreply, assign(socket, :owner_id, owner)}
end
```

When many events have the same handler, give `handle_broadcast` a list of events. A payload
pattern must fit each event in the list. To read the event, match the whole message:

```elixir
handle_broadcast :pets, [:adopted, :renamed], %VerifiedPubSub.Message{event: event}, socket do
  {:noreply, assign(socket, :last_event, event)}
end
```

## Find where a topic is in use

The macros record each call site of a topic in the compiled module. `mix verified_pubsub.topics`
reads these records. It prints each call site as `file:line`, grouped by topic and event.
Give a topic, or a topic and an event, to see only those:

```sh
mix verified_pubsub.topics
mix verified_pubsub.topics pets
mix verified_pubsub.topics pets adopted
```

```
MyApp.Topics

:pets  owners:<owner_id>:pets

Subscribes (1)
  subscribe          lib/my_app_web/live/pets_live.ex:14  MyAppWeb.PetsLive

:adopted  3 broadcasts, 2 handlers
  broadcast          lib/my_app/pets.ex:12                MyApp.Pets
  ...

:rehomed  0 broadcasts, 1 ignore  (no broadcast)
  ignore_broadcast   lib/my_app_web/live/pets_live.ex:40  MyAppWeb.PetsLive
```

`--summary` prints the number of broadcasts, handlers, and subscribes of each topic in the
place of the call sites:

```sh
mix verified_pubsub.topics --summary
```

```
MyApp.Topics

Topic    Wire topic                Events  Broadcasts  Handlers  Subscribes
:pets    owners:<owner_id>:pets         2           3         2           1
:treats  owners:<owner_id>:treats       1           1         0           1
```

`--format json` prints the same data as JSON. It needs Elixir 1.18 or later. The task runs
in the current `MIX_ENV`, so run it with `MIX_ENV=test` to include the call sites in
`test/support`.

## Compile-time errors

An event with a typo:

```elixir
broadcast!(:pets, %{owner_id: id}, :adoptd, %{id: "p1", name: "Biscuit"})
```

```
** (CompileError) lib/my_app_web/live/pets_live.ex:42: unknown event :adoptd on topic :pets (owners:<owner_id>:pets).

Declared events: [:adopted, :rehomed]
:pets is declared at lib/my_app/topics.ex:7.
```

When a change to the manifest can fix an error, the error points at the declaration. A
manifest error is also a diagnostic on the line that causes it, so an editor can mark it.

A subscriber that does not handle or ignore each event:

```elixir
handle_broadcast :pets, :adopted, payload, socket do
  {:noreply, socket}
end
```

```
** (CompileError) MyAppWeb.PetsLive subscribes to topics with events it does not
account for:

  * :pets, :rehomed

Add a `handle_broadcast` clause for each, or dismiss it explicitly:

    ignore_broadcast :pets, :rehomed

Manifest: MyApp.Topics
```

These errors also stop the compile:

- an unknown topic
- params with a wrong key
- a literal payload that does not match the declared fields

## Recompile less with `verify: :after_verify`

By default, each module that broadcasts, subscribes or handles a topic depends on the
manifest at compile time. Any edit to the manifest, even to a `description`, compiles all
of them again. To check them after compilation instead, as `Phoenix.VerifiedRoutes` does
for `~p`, opt in on each `use`:

```elixir
use VerifiedPubSub, manifest: MyApp.Topics, verify: :after_verify
use VerifiedPubSub.Subscriber, manifest: MyApp.Topics, verify: :after_verify
```

The module then depends on the manifest only at runtime. An edit to the manifest compiles
only the manifest, and Elixir runs the checks of each call site again. A module that
depends at compile time on a broadcaster or a subscriber still compiles again, because
Elixir follows the runtime dependencies of a compile-time dependency.

The checks and their text stay the same, but a failure is a compiler warning at the call
site, not a `CompileError`. Run `mix compile --warnings-as-errors` in CI to fail the
build. A topic or an event that is not a literal atom, and an event that a subscriber both
handles and ignores, stay compile errors. The call site builds the wire topic at runtime,
which costs about 0.1 µs for each broadcast.

## Runtime errors

Each broadcast checks a payload built at runtime, in each environment:

```elixir
broadcast!(:pets, %{owner_id: id}, :adopted, %{id: 42, extra: true})
```

```
** (VerifiedPubSub.PayloadError) invalid payload for :pets :adopted in MyApp.Topics:

  * missing required key: :name
  * unexpected key: :extra — not declared on this event
  * :id is declared as :string, got: 42
```

## Use with LLMs

VerifiedPubSub includes a `usage-rules.md` for coding agents. When you have
[usage_rules](https://hex.pm/packages/usage_rules), add it to `project/0` in your
`mix.exs`:

```elixir
usage_rules: [
  file: "AGENTS.md",
  usage_rules: [:verified_pubsub]
]
```

Then run `mix usage_rules.sync` to copy the rules into that file.

## Documentation

The full documentation is on [HexDocs](https://hexdocs.pm/verified_pubsub).

## Contributing

Please open an issue before you send a pull request. See
[CONTRIBUTING.md](https://github.com/CuriousCurmudgeon/verified_pubsub/blob/main/CONTRIBUTING.md).

## License

MIT. See [LICENSE](https://github.com/CuriousCurmudgeon/verified_pubsub/blob/main/LICENSE).
