defmodule VerifiedPubSub.Api do
  @moduledoc """
  The call-site API: `subscribe/2`, `unsubscribe/2`, `topic/2`, `broadcast/4`,
  `broadcast!/4`, `broadcast_from/5` and `broadcast_from!/5`.

  `use VerifiedPubSub, manifest: MyApp.Topics` imports these macros, and so does
  `use VerifiedPubSub.Subscriber`:

      broadcast!(:pets, %{owner_id: id}, :adopted, payload)

  ## Argument order

  In every macro here, the params come immediately after the topic. The params only fill
  in the segments of the topic, so `{topic, params}` is the address and `{event, payload}`
  is the message. `Phoenix.PubSub.broadcast/3` has the same order: the address, then the
  message. Also, the two atoms are never next to each other, so a call site cannot swap
  them without notice.

  ## Why macros rather than functions

  These are **macros**, so the topic and the event must be literal atoms. Because of this,
  an unknown topic or event is a compiler warning that names the valid choices. A call
  site can build the params at runtime. A literal params map is checked when the module
  compiles.
  A params map built at runtime raises `KeyError` from `Map.fetch!/2` when a key is
  missing.

  A plain function that takes atoms gets no check at compile time. Elixir's type inference
  does not narrow across clause heads on a remote call. So a `broadcast/4` defined as

      def broadcast(:pets, %{owner_id: id}, :adopted, payload), do: ...

  gives **no diagnostic at all** for `broadcast(:pets, params, :adoptd, ...)`. We checked
  this on Elixir 1.20.4. The call fails at runtime instead. A macro records the literal
  topic and event of each call site, and the compiler checks them against the manifest.

  The macros have these costs:

    * each module that calls them needs the import
    * a pipe cannot pass a value into them
    * `&` cannot capture them
    * `apply/3` cannot call them

  ## Broadcasts that skip the sender

  `broadcast_from/5` and `broadcast_from!/5` work like `Phoenix.PubSub.broadcast_from/4`.
  `from` comes first for the same reason that it does there:

      broadcast_from!(self(), :pets, %{owner_id: id}, :adopted, payload)

  A common use is a LiveView that writes to a topic and also subscribes to it. Without
  these macros, the LiveView applies its own change twice.

  `from` is the pid that you pass, so `self()` is the process that makes the call. When a
  context function, a `Task`, or an Oban job makes the broadcast, `self()` is *that*
  process, not the process that started the request. In that case, pass the pid of the
  process that started the request.
  """

  alias VerifiedPubSub.{Usage, Verifier}

  @doc "Subscribes the current process to a topic."
  defmacro subscribe(topic, params \\ quote(do: %{})) do
    {manifest, topic} = address!(__CALLER__, topic, params)
    Usage.record!(__CALLER__, manifest, topic, nil, :subscribe)

    quote do
      unquote(bind_topic(manifest, topic, params))
      Phoenix.PubSub.subscribe(unquote(manifest).__verified_pubsub_name__(), vp_topic)
    end
  end

  @doc "Unsubscribes the current process from a topic."
  defmacro unsubscribe(topic, params \\ quote(do: %{})) do
    {manifest, topic} = address!(__CALLER__, topic, params)
    Usage.record!(__CALLER__, manifest, topic, nil, :unsubscribe)

    quote do
      unquote(bind_topic(manifest, topic, params))
      Phoenix.PubSub.unsubscribe(unquote(manifest).__verified_pubsub_name__(), vp_topic)
    end
  end

  @doc "Returns the wire topic."
  defmacro topic(topic, params \\ quote(do: %{})) do
    {manifest, topic} = address!(__CALLER__, topic, params)

    quote do
      unquote(bind_topic(manifest, topic, params))
      vp_topic
    end
  end

  @doc """
  Broadcasts an event on a topic that takes no params.

  It is the same as `broadcast(topic, %{}, event, payload)`. When the topic takes params,
  the call gets a compiler warning. `subscribe/1` works the same way.
  """
  defmacro broadcast(topic, event, payload) do
    build(__CALLER__, topic, no_params(), event, payload, nil, false)
  end

  @doc "Broadcasts an event on a topic."
  defmacro broadcast(topic, params, event, payload) do
    build(__CALLER__, topic, params, event, payload, nil, false)
  end

  @doc "Broadcasts an event on a topic that takes no params, and raises on failure."
  defmacro broadcast!(topic, event, payload) do
    build(__CALLER__, topic, no_params(), event, payload, nil, true)
  end

  @doc "Broadcasts an event on a topic, and raises on failure."
  defmacro broadcast!(topic, params, event, payload) do
    build(__CALLER__, topic, params, event, payload, nil, true)
  end

  @doc "Broadcasts on a topic that takes no params, to every subscribed process except `from`."
  defmacro broadcast_from(from, topic, event, payload) do
    build(__CALLER__, topic, no_params(), event, payload, from, false)
  end

  @doc "Broadcasts to every subscribed process except `from`."
  defmacro broadcast_from(from, topic, params, event, payload) do
    build(__CALLER__, topic, params, event, payload, from, false)
  end

  @doc """
  Broadcasts on a topic that takes no params, to every subscribed process except `from`,
  and raises on failure.
  """
  defmacro broadcast_from!(from, topic, event, payload) do
    build(__CALLER__, topic, no_params(), event, payload, from, true)
  end

  @doc "Broadcasts to every subscribed process except `from`, and raises on failure."
  defmacro broadcast_from!(from, topic, params, event, payload) do
    build(__CALLER__, topic, params, event, payload, from, true)
  end

  # Records the topic and the params of a call site for `VerifiedPubSub.Verifier`. Returns
  # the manifest and the topic. It must not read the manifest.
  defp address!(caller, topic_ast, params) do
    manifest = manifest!(caller)
    topic = literal_atom!(caller, topic_ast, "topic")

    Verifier.record!(caller, %{kind: :address, topic: topic, params: Verifier.literal_map(params)})

    {manifest, topic}
  end

  defp manifest!(caller) do
    case Module.get_attribute(caller.module, :verified_pubsub_manifest) do
      nil ->
        raise_compile_error(caller, """
        no manifest is in scope.

        Add `use VerifiedPubSub, manifest: MyApp.Topics` to #{inspect(caller.module)}.
        """)

      manifest ->
        manifest
    end
  end

  defp raise_compile_error(caller, description) do
    raise CompileError, file: caller.file, line: caller.line, description: description
  end

  defp literal_atom!(_caller, ast, _role) when is_atom(ast) and not is_nil(ast), do: ast

  defp literal_atom!(caller, ast, role) do
    raise_compile_error(caller, """
    expected a literal atom for #{role}, got: #{Macro.to_string(ast)}

    These are macros, so the #{role} must be known at compile time in order to be
    verified. For a value chosen at runtime, look it up in the manifest yourself with
    VerifiedPubSub.Info and call Phoenix.PubSub directly.
    """)
  end

  # Binds `vp_params` and `vp_topic`. `Macro.var/2` gives the vars the context of this
  # module. The `quote` blocks above write `vp_params` and `vp_topic` literally, and
  # hygiene gives them the same context, so the names match. The wire topic is built at
  # runtime from the segments that the manifest returns.
  defp bind_topic(manifest, topic, params) do
    pvar = Macro.var(:vp_params, __MODULE__)
    tvar = Macro.var(:vp_topic, __MODULE__)

    quote do
      unquote(pvar) = unquote(params)

      unquote(tvar) =
        VerifiedPubSub.Topic.build!(unquote(manifest), unquote(topic), unquote(pvar))

      _ = unquote(tvar)
    end
  end

  defp build(caller, topic, params, event, payload, from, bang?) do
    manifest = manifest!(caller)
    topic = literal_atom!(caller, topic, "topic")
    event = literal_atom!(caller, event, "event")

    Verifier.record!(caller, %{
      kind: :broadcast,
      topic: topic,
      event: event,
      params: Verifier.literal_map(params),
      payload: Verifier.literal_map(payload)
    })

    kind = if from, do: :broadcast_from, else: :broadcast
    Usage.record!(caller, manifest, topic, event, kind)

    call =
      if from do
        quote do
          Phoenix.PubSub.broadcast_from(
            unquote(manifest).__verified_pubsub_name__(),
            unquote(from),
            vp_topic,
            vp_message
          )
        end
      else
        quote do
          Phoenix.PubSub.broadcast(
            unquote(manifest).__verified_pubsub_name__(),
            vp_topic,
            vp_message
          )
        end
      end

    call =
      if bang? do
        quote do
          VerifiedPubSub.Broadcast.bang!(
            unquote(call),
            unquote(topic),
            vp_topic,
            unquote(event)
          )
        end
      else
        call
      end

    quote do
      unquote(bind_topic(manifest, topic, params))

      # This binds the payload once, so that its expression runs once. It validates the
      # payload before the broadcast.
      vp_payload =
        VerifiedPubSub.Payload.validate!(
          unquote(manifest),
          unquote(topic),
          unquote(event),
          unquote(payload)
        )

      vp_message = %VerifiedPubSub.Message{
        manifest: unquote(manifest),
        topic: unquote(topic),
        event: unquote(event),
        params: vp_params,
        payload: vp_payload
      }

      unquote(call)
    end
  end

  # The AST of an empty params map, for the arities with no params argument. A default
  # argument shows `params \\ %{}` in the middle of the signature in the docs. This
  # function gives the shorter arity a signature of its own instead.
  defp no_params, do: {:%{}, [], []}
end
