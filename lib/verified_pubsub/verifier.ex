defmodule VerifiedPubSub.Verifier do
  @moduledoc false

  # Checks each call site against its manifest in `@after_verify`. See "When the checks
  # run" in `VerifiedPubSub`.
  #
  # The macros never read the manifest. Each one records its call site in the
  # `@verified_pubsub_checks` attribute, as plain data. `__before_compile__/1` puts that
  # data into `__verified_pubsub_verify__/1`, which `@after_verify` calls once the module
  # and the manifest are compiled. Each failed check is a warning at its call site.
  #
  # The checks warn and do not raise. A raise in `@after_verify` crashes the parallel
  # checker of the compiler with an exit that no caller can rescue. A warning fails the
  # build under `--warnings-as-errors`, as the warnings of `Phoenix.VerifiedRoutes` do.

  alias VerifiedPubSub.{Info, Payload, Topic}

  @checks :verified_pubsub_checks

  @doc false
  # Must run at expansion, for the reason that the comment in
  # `VerifiedPubSub.Subscriber.__using__/1` gives.
  # The location of the `use` that binds the manifest is kept for the warning when the
  # manifest is not a manifest.
  @spec setup!(Macro.Env.t()) :: :ok
  def setup!(caller) do
    module = caller.module
    Module.put_attribute(module, :verified_pubsub_use, {caller.file, caller.line})
    Module.register_attribute(module, @checks, accumulate: true)
    Module.put_attribute(module, :before_compile, __MODULE__)
    Module.put_attribute(module, :after_verify, {module, :__verified_pubsub_verify__})
  end

  @doc false
  # Records one check for `@after_verify`, at the location of `caller`.
  @spec record!(Macro.Env.t(), map()) :: :ok
  def record!(caller, check) do
    Module.put_attribute(
      caller.module,
      @checks,
      Map.merge(check, %{file: caller.file, line: caller.line})
    )
  end

  @doc false
  # Returns the keys of a literal map and its literal values, or nil for any other
  # expression. `%{base | k: v}` arrives as one `{:|, meta, [_, _]}` tuple, not as
  # key/value pairs, so it is not a literal map. A value that is not a literal, such as a
  # variable or a call, is left for the runtime check.
  @spec literal_map(Macro.t()) :: %{keys: [atom()], values: keyword()} | nil
  def literal_map({:%{}, _meta, pairs}) when is_list(pairs) do
    if Enum.all?(pairs, &match?({key, _value} when is_atom(key), &1)) do
      %{keys: Keyword.keys(pairs), values: Enum.filter(pairs, &literal?(elem(&1, 1)))}
    end
  end

  def literal_map(_ast), do: nil

  defp literal?(value) do
    is_binary(value) or is_number(value) or is_boolean(value) or is_nil(value)
  end

  defmacro __before_compile__(env) do
    manifest = Module.get_attribute(env.module, :verified_pubsub_manifest)
    {file, line} = Module.get_attribute(env.module, :verified_pubsub_use)
    checks = Enum.reverse(Module.get_attribute(env.module, @checks))

    # A subscriber also gets the coverage check. Each @before_compile runs after the body
    # of the module, so the clauses are complete here.
    checks =
      if Module.has_attribute?(env.module, :verified_pubsub_clauses) do
        checks ++ [coverage(env)]
      else
        checks
      end

    quote do
      @doc false
      def __verified_pubsub_verify__(_module) do
        if VerifiedPubSub.Verifier.manifest?(unquote(manifest)) do
          # This remote call makes the manifest a runtime dependency of this module. Then
          # Elixir runs @after_verify again when the manifest changes.
          _ = unquote(manifest).__verified_pubsub_name__()
          VerifiedPubSub.Verifier.verify(unquote(manifest), unquote(Macro.escape(checks)))
        else
          VerifiedPubSub.Verifier.warn_not_a_manifest(
            unquote(manifest),
            unquote(file),
            unquote(line)
          )
        end
      end
    end
  end

  defp coverage(env) do
    handled =
      for clause <- Module.get_attribute(env.module, :verified_pubsub_clauses),
          event <- clause.events,
          do: {clause.topic, event}

    %{
      kind: :coverage,
      module: env.module,
      handled: handled,
      ignored: Module.get_attribute(env.module, :verified_pubsub_ignored),
      file: env.file,
      line: env.line
    }
  end

  @doc false
  @spec manifest?(module()) :: boolean()
  def manifest?(manifest) do
    Code.ensure_loaded?(manifest) and function_exported?(manifest, :__verified_pubsub_name__, 0)
  end

  @doc false
  # Warns at the `use` that names a module that is not a manifest, such as a misspelled
  # one. None of the checks can run then.
  @spec warn_not_a_manifest(module(), String.t(), non_neg_integer()) :: :ok
  def warn_not_a_manifest(manifest, file, line) do
    IO.warn(
      "#{inspect(manifest)} is not a VerifiedPubSub manifest, so no call site of this " <>
        "module is checked. Pass a module that uses VerifiedPubSub.Manifest.",
      file: Path.expand(file),
      line: line
    )
  end

  @doc false
  # Runs each check against `manifest`, and warns at the location of each failure.
  @spec verify(module(), [map()]) :: :ok
  def verify(manifest, checks) do
    for check <- checks, {:error, description} <- [check(manifest, check)] do
      IO.warn(description, file: Path.expand(check.file), line: check.line)
    end

    :ok
  end

  defp check(manifest, %{kind: :address} = check) do
    with {:ok, topic} <- fetch_topic(manifest, check.topic) do
      check_params(topic, check.params)
    end
  end

  defp check(manifest, %{kind: :broadcast} = check) do
    with {:ok, topic} <- fetch_topic(manifest, check.topic),
         {:ok, message} <- fetch_message(manifest, topic, check.event),
         :ok <- check_params(topic, check.params) do
      check_payload(topic, message, check.payload)
    end
  end

  # A clause on an unknown topic or event is skipped, because the coverage check reports
  # it.
  defp check(manifest, %{kind: :params_pattern} = check) do
    case Info.topic(manifest, check.topic) do
      {:ok, topic} -> check_params_pattern(topic, check.params)
      :error -> :ok
    end
  end

  defp check(manifest, %{kind: :payload_pattern} = check) do
    case Info.topic(manifest, check.topic) do
      {:ok, topic} ->
        messages = Enum.filter(topic.messages, &(&1.name in check.events))
        check_payload_pattern(topic, messages, check.pattern)

      :error ->
        :ok
    end
  end

  defp check(manifest, %{kind: :coverage} = check) do
    accounted_for = MapSet.new(check.handled ++ check.ignored)

    # The subscribed topics are the topics that the module names.
    topics =
      accounted_for
      |> Enum.map(&elem(&1, 0))
      |> Enum.uniq()
      |> Enum.sort()

    case Enum.find(topics, &(Info.topic(manifest, &1) == :error)) do
      nil -> check_events(manifest, check.module, topics, accounted_for)
      unknown -> {:error, unknown_subscribed_topic_message(manifest, check.module, unknown)}
    end
  end

  defp fetch_topic(manifest, name) do
    case Info.topic(manifest, name) do
      {:ok, topic} ->
        {:ok, topic}

      :error ->
        {:error,
         """
         unknown topic #{inspect(name)} in #{inspect(manifest)}.

         Declared topics:
         #{Topic.listing(Info.topics(manifest))}
         """}
    end
  end

  defp fetch_message(manifest, topic, event) do
    case Enum.find(topic.messages, &(&1.name == event)) do
      nil -> {:error, unknown_event_message(manifest, topic, event)}
      message -> {:ok, message}
    end
  end

  defp unknown_event_message(manifest, topic, event) do
    elsewhere =
      manifest
      |> Info.topics()
      |> Enum.filter(&(event in Enum.map(&1.messages, fn m -> m.name end)))
      |> Enum.map(& &1.name)

    hint =
      if elsewhere == [] do
        ""
      else
        "\n#{inspect(event)} is declared on #{inspect(elsewhere)}, not #{inspect(topic.name)}."
      end

    """
    unknown event #{inspect(event)} on topic #{Topic.describe(topic)}.

    Declared events: #{inspect(Enum.map(topic.messages, & &1.name))}#{hint}#{Topic.declared_at(inspect(topic.name), topic)}
    """
  end

  # A params map built at runtime is not recorded. `Map.fetch!/2` checks it at runtime,
  # and raises KeyError with the missing key.
  defp check_params(_topic, nil), do: :ok

  defp check_params(topic, %{keys: keys}) do
    missing = topic.params -- keys
    unexpected = keys -- topic.params

    if missing == [] and unexpected == [] do
      :ok
    else
      detail =
        [
          if(missing != [], do: "  missing: #{inspect(missing)}"),
          if(unexpected != [], do: "  unexpected: #{inspect(unexpected)}")
        ]
        |> Enum.reject(&is_nil/1)
        |> Enum.join("\n")

      {:error,
       """
       wrong params for topic #{inspect(topic.name)}.

       #{detail}

       #{inspect(topic.name)} is #{Topic.pattern(topic.segments)}, so it takes exactly #{inspect(topic.params)}.#{Topic.declared_at(inspect(topic.name), topic)}
       """}
    end
  end

  # VerifiedPubSub.Payload checks a payload built at runtime when the broadcast runs. A
  # literal map is known while the module compiles, so this function runs the same checks
  # on it.
  defp check_payload(_topic, _message, nil), do: :ok

  defp check_payload(topic, message, %{keys: keys, values: values}) do
    fields = message.fields
    required = for field <- fields, field.required, do: field.name
    missing = required -- keys
    unexpected = keys -- Enum.map(fields, & &1.name)

    type_problems =
      for {key, value} <- values,
          field = Enum.find(fields, &(&1.name == key)),
          not Payload.valid_field?(field, value) do
        {key, field.type, value}
      end

    if missing == [] and unexpected == [] and type_problems == [] do
      :ok
    else
      {:error, payload_message(topic.name, message, missing, unexpected, type_problems)}
    end
  end

  defp payload_message(topic, message, missing, unexpected, type_problems) do
    detail =
      [
        if(missing != [], do: "  missing required: #{inspect(missing)}"),
        if(unexpected != [], do: "  unexpected: #{inspect(unexpected)}")
      ]
      |> Enum.concat(
        Enum.map(type_problems, fn {key, type, value} ->
          "  #{inspect(key)} is declared as #{inspect(type)}, got: #{inspect(value)}"
        end)
      )
      |> Enum.reject(&is_nil/1)
      |> Enum.join("\n")

    declared =
      Enum.map_join(message.fields, "\n", fn field ->
        "    field #{inspect(field.name)}, #{inspect(field.type)}" <>
          if(field.required, do: "", else: ", required: false")
      end)

    heading =
      case Topic.location(message) do
        nil -> "Declared"
        location -> "Declared at #{location}"
      end

    """
    invalid payload for #{inspect(topic)} #{inspect(message.name)}.

    #{detail}

    #{heading}:

    #{declared}
    """
  end

  # Only an unexpected key is an error. A match on a subset of the params is the normal
  # case, so a missing key is not a problem here, unlike in `broadcast!/4`.
  defp check_params_pattern(topic, %{keys: keys}) do
    case keys -- topic.params do
      [] ->
        :ok

      unexpected ->
        {:error,
         """
         topic #{inspect(topic.name)} has no #{Enum.map_join(unexpected, ", ", &inspect/1)}.

         #{inspect(topic.name)} takes #{inspect(topic.params)}, so this pattern could never match.#{Topic.declared_at(inspect(topic.name), topic)}
         """}
    end
  end

  # A broadcast checks that a payload holds only declared fields. A literal pattern that
  # names any other key thus can never match. A warning is better than a clause that
  # never runs and gives no sign. The most likely cause is a params map in the place of
  # the payload, which is the argument order of `broadcast!` without the event. A clause
  # for many events gets one warning, for the events that its pattern cannot match.
  defp check_payload_pattern(topic, messages, %{keys: keys}) do
    case Enum.filter(messages, &(keys -- field_names(&1) != [])) do
      [] ->
        :ok

      failing ->
        undeclared = Enum.uniq(Enum.flat_map(failing, &(keys -- field_names(&1))))
        {:error, payload_pattern_message(topic, failing, undeclared)}
    end
  end

  defp field_names(message), do: Enum.map(message.fields, & &1.name)

  defp payload_pattern_message(topic, [message], undeclared) do
    subject = "#{inspect(message.name)} on #{inspect(topic.name)}"

    """
    #{subject} declares no #{Enum.map_join(undeclared, ", ", &inspect/1)}.

    A payload carries exactly the declared fields #{inspect(field_names(message))}, so \
    this pattern could never match.#{Topic.declared_at(subject, message)}
    #{params_hint(topic, inspect(message.name), undeclared)}\
    """
  end

  defp payload_pattern_message(topic, messages, undeclared) do
    events = Enum.map(messages, & &1.name)

    detail =
      Enum.map_join(messages, "\n", fn message ->
        at =
          case Topic.location(message) do
            nil -> ""
            location -> " at #{location}"
          end

        "  * #{inspect(message.name)} declares #{inspect(field_names(message))}#{at}"
      end)

    """
    #{Enum.map_join(events, ", ", &inspect/1)} on #{inspect(topic.name)} declare no \
    #{Enum.map_join(undeclared, ", ", &inspect/1)}.

    A payload carries exactly the declared fields of its event, so this pattern could never \
    match:

    #{detail}
    #{params_hint(topic, inspect(events), undeclared)}\
    """
  end

  defp params_hint(topic, events, undeclared) do
    if Enum.all?(undeclared, &(&1 in topic.params)) do
      """

      #{inspect(undeclared)} #{if length(undeclared) == 1, do: "is a param", else: "are params"} \
      of #{inspect(topic.name)}, not a payload field. To match on params, put them where \
      `broadcast!/4` takes them — right after the topic:

          handle_broadcast #{inspect(topic.name)}, %{#{Enum.map_join(topic.params, ", ", &"#{&1}: ...")}}, \
      #{events}, payload, state do
      """
    else
      ""
    end
  end

  # Coverage depends on event names, not on param values. When each clause for an event
  # matches only some param values, the event still counts as covered, and a message with
  # any other value raises FunctionClauseError at runtime.
  defp check_events(manifest, module, topics, accounted_for) do
    declared =
      for topic <- topics, event <- Info.events(manifest, topic), into: MapSet.new() do
        {topic, event}
      end

    undeclared = MapSet.difference(accounted_for, declared)
    missing = MapSet.difference(declared, accounted_for)

    cond do
      MapSet.size(undeclared) > 0 ->
        {:error, undeclared_events_message(manifest, module, undeclared)}

      MapSet.size(missing) > 0 ->
        {:error, missing_events_message(manifest, module, missing)}

      true ->
        :ok
    end
  end

  defp unknown_subscribed_topic_message(manifest, module, topic) do
    """
    #{inspect(module)} handles messages on unknown topic #{inspect(topic)}.

    #{inspect(manifest)} declares:
    #{Topic.listing(Info.topics(manifest))}
    """
  end

  defp undeclared_events_message(manifest, module, undeclared) do
    detail =
      undeclared
      |> Enum.sort()
      |> Enum.map_join("\n", fn {topic, event} ->
        topic_struct = Info.topic!(manifest, topic)

        at =
          case Topic.location(topic_struct) do
            nil -> ""
            location -> " at #{location}"
          end

        "  * #{inspect(topic)}, #{inspect(event)} — #{inspect(manifest)} declares " <>
          "#{inspect(Info.events(manifest, topic))} on " <> Topic.describe(topic_struct) <> at
      end)

    """
    #{inspect(module)} handles messages that #{inspect(manifest)} does not declare:

    #{detail}

    Fix the event name, or declare it in the manifest.
    """
  end

  defp missing_events_message(manifest, module, missing) do
    sorted = Enum.sort(missing)
    detail = Enum.map_join(sorted, "\n", fn {t, e} -> "  * #{inspect(t)}, #{inspect(e)}" end)
    {example_topic, example_event} = hd(sorted)

    """
    #{inspect(module)} subscribes to topics with events it does not account for:

    #{detail}

    Add a `handle_broadcast` clause for each, or dismiss it explicitly:

        ignore_broadcast #{inspect(example_topic)}, #{inspect(example_event)}

    Manifest: #{inspect(manifest)}
    """
  end
end
