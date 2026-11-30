defmodule VerifiedPubSub.Deferred do
  @moduledoc false

  # Runs the checks that need the manifest in `@after_verify`, for a module that binds its
  # manifest with `verify: :after_verify`. See "Deferred verification" in `VerifiedPubSub`.
  #
  # Each macro records its call site in the `@verified_pubsub_checks` attribute, as plain
  # data. `__before_compile__/1` puts that data into `__verified_pubsub_verify__/1`, and
  # `@after_verify` calls that function once the module and the manifest are compiled. The
  # function runs the checks of the default mode, and turns each `CompileError` into a
  # warning at the call site.
  #
  # The checks warn and do not raise. A raise in `@after_verify` crashes the parallel
  # checker of the compiler with an exit that no caller can rescue. A warning fails the
  # build under `--warnings-as-errors`, as the warnings of `Phoenix.VerifiedRoutes` do.

  @checks :verified_pubsub_checks

  # Stands in for a value that is not a literal, in a sanitized map. It is a tuple, so no
  # literal check accepts it.
  @dynamic {:__dynamic__, [], __MODULE__}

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
  # Keeps what the checks read from the AST of a map: its literal keys, and each literal
  # value. Any other value becomes a placeholder. The result is plain data that
  # `Macro.escape/1` can put in a function body. A map without literal keys, or any other
  # expression, becomes `:dynamic`, which no check reads.
  @spec sanitize(Macro.t()) :: Macro.t()
  def sanitize({:%{}, _meta, pairs}) when is_list(pairs) do
    if Enum.all?(pairs, &match?({key, _value} when is_atom(key), &1)) do
      {:%{}, [], Enum.map(pairs, fn {key, value} -> {key, sanitize_value(value)} end)}
    else
      :dynamic
    end
  end

  def sanitize(_ast), do: :dynamic

  defp sanitize_value(value)
       when is_binary(value) or is_number(value) or is_boolean(value) or is_nil(value),
       do: value

  defp sanitize_value(_value), do: @dynamic

  defmacro __before_compile__(env) do
    manifest = Module.get_attribute(env.module, :verified_pubsub_manifest)
    {file, line} = Module.get_attribute(env.module, :verified_pubsub_use)

    checks =
      env.module
      |> Module.get_attribute(@checks)
      |> Enum.reverse()

    # A subscriber also gets the coverage check. Each @before_compile runs after the body
    # of the module, so the clauses are complete here, in whichever order the callbacks
    # run.
    coverage =
      if Module.has_attribute?(env.module, :verified_pubsub_clauses) do
        %{
          module: env.module,
          file: env.file,
          line: env.line,
          clauses:
            env.module
            |> Module.get_attribute(:verified_pubsub_clauses)
            |> Enum.reverse()
            |> Enum.map(&Map.take(&1, [:topic, :events])),
          ignored:
            env.module
            |> Module.get_attribute(:verified_pubsub_ignored)
            |> Enum.reverse()
        }
      end

    quote do
      @doc false
      def __verified_pubsub_verify__(_module) do
        manifest = unquote(manifest)

        if VerifiedPubSub.Deferred.manifest?(manifest) do
          # This remote call makes the manifest a runtime dependency of this module. Then
          # Elixir runs @after_verify again when the manifest changes.
          _ = unquote(manifest).__verified_pubsub_name__()

          VerifiedPubSub.Deferred.verify(
            manifest,
            unquote(Macro.escape(checks)),
            unquote(Macro.escape(coverage))
          )
        else
          VerifiedPubSub.Deferred.warn_not_a_manifest(manifest, unquote(file), unquote(line))
        end
      end
    end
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
  # Runs each recorded check against `manifest`, and warns at the call site of each
  # failure. Returns :ok.
  @spec verify(module(), [map()], map() | nil) :: :ok
  def verify(manifest, checks, coverage) do
    Enum.each(checks, fn check -> warn_on_error(fn -> check!(manifest, check) end) end)

    if coverage do
      warn_on_error(fn ->
        VerifiedPubSub.Subscriber.Verify.coverage!(
          coverage,
          manifest,
          coverage.clauses,
          coverage.ignored
        )
      end)
    end

    :ok
  end

  defp check!(manifest, %{kind: kind} = check) when kind in [:address, :broadcast],
    do: VerifiedPubSub.Api.verify!(manifest, check)

  defp check!(manifest, %{kind: kind} = check) when kind in [:params_pattern, :payload_pattern],
    do: VerifiedPubSub.Subscriber.verify!(manifest, check)

  defp warn_on_error(fun) do
    fun.()
  rescue
    error in CompileError ->
      IO.warn(error.description, file: Path.expand(error.file), line: error.line)
  end
end
