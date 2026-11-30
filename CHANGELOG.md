# Changelog

## Unreleased

- **Breaking:** call sites are checked in `@after_verify`, as `Phoenix.VerifiedRoutes`
  checks `~p`. A module that broadcasts, subscribes or handles a topic then depends on
  the manifest only at runtime, so an edit to the manifest no longer compiles each
  broadcaster and subscriber again. A failed check is a compiler warning at the call site,
  with the same text as the compile error before. Run `mix compile --warnings-as-errors`
  in CI to fail the build. A topic or an event that is not a literal atom, and an event
  that a subscriber both handles and ignores, are still compile errors.
- A `manifest:` that is not a manifest, such as a misspelled module, is a warning at the
  `use`.
- A call site whose warning was ignored raises `ArgumentError` at runtime, and the error
  names the unknown topic or event.
- A manifest defines `__verified_pubsub_segments__/1`, which returns the segments of a
  topic.

## v0.3.1 (2026-11-27)

- A struct module in the type of a `field` is no longer a compile-time dependency of the
  manifest. A change to the struct then does not compile the manifest again, or each
  module that uses the manifest.

## v0.3.0 (2026-10-31)

- `handle_message` is now `handle_broadcast`, and `ignore_message` is now `ignore_broadcast`.
  The old names are gone. Every process message is a message on the BEAM, so the old names
  did not say which messages the macros handle.
- `mix verified_pubsub.topics` prints where each topic and event is in use, with each call
  site as `file:line`. A topic, or a topic and an event, limits the output. `--summary`
  prints the number of broadcasts, handlers, and subscribes of each topic in the place of
  the call sites. `--format json` prints the same data as JSON on Elixir 1.18 or later.
  The text output has color when ANSI is on, and none in a pipe.
- The macros record each call site of a topic in the compiled module of the caller.

## v0.2.0 (2026-10-24)

- `handle_message` takes a list of events in the place of one event, as `ignore_message`
  does. One clause then handles each event in the list. A payload pattern must fit each
  event in the list.
- An empty event list in `ignore_message` gives the error `names no event`. The error
  said `ignores nothing` before.

## v0.1.0 (2026-10-19)

The first release.

- `VerifiedPubSub.Manifest` declares topics, their events, and the fields of the payload
  of each event.
- `use VerifiedPubSub` adds `broadcast!`, `broadcast_from!`, `subscribe` and the other
  macros of the API. They check topics, params, events and literal payloads at compile
  time. Each broadcast checks a payload that a call site builds at runtime.
- `use VerifiedPubSub.Subscriber` adds `handle_message` and `ignore_message`. A subscriber
  that does not handle or ignore every event on its topics is a compile error.
- `mix igniter.install verified_pubsub` adds the formatter import, finds or starts a
  `Phoenix.PubSub`, and creates an empty manifest.
- `usage-rules.md` gives rules for coding agents.
- The manifest documents itself. Its `@moduledoc` gets a generated `## Topics` section
  with the wire pattern, the events and the fields of each topic. `topic`, `message` and
  `field` take a `description` that says what each one means.
- VerifiedPubSub requires Elixir 1.16 or later.
