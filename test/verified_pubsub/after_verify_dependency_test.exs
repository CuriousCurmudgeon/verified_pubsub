defmodule VerifiedPubSub.AfterVerifyDependencyTest do
  # A compiler tracer is a global compiler option, so this module runs on its own, after
  # the async tests.
  use ExUnit.Case, async: false

  import ExUnit.CaptureIO
  import VerifiedPubSub.CompileHelper

  @manifest VerifiedPubSub.TestManifests.Basic

  defmodule Tracer do
    @moduledoc false

    # Sends each compiler event that names the target module to the test process, with
    # the function that the event happens in. Mix counts a reference outside a function,
    # a require, a macro call, and a struct expansion as a compile-time dependency.
    def trace(event, env) when is_tuple(event) do
      with {pid, target} <- :persistent_term.get(__MODULE__, nil),
           true <- target in Tuple.to_list(event) do
        send(pid, {:trace, elem(event, 0), env.function})
      end

      :ok
    end

    def trace(_event, _env), do: :ok
  end

  setup do
    tracers = Code.get_compiler_option(:tracers)
    :persistent_term.put(Tracer, {self(), @manifest})
    Code.put_compiler_option(:tracers, [Tracer | tracers])

    on_exit(fn ->
      Code.put_compiler_option(:tracers, tracers)
      :persistent_term.erase(Tracer)
    end)
  end

  defp source do
    """
    defmodule #{unique_module("VPTest.Dependency")} do
      use VerifiedPubSub.Subscriber, manifest: #{inspect(@manifest)}

      def go(id, payload) do
        :ok = subscribe(:pets, %{owner_id: id})
        _ = topic(:system)
        broadcast!(:pets, %{owner_id: id}, :adopted, payload)
      end

      handle_broadcast :pets, %{owner_id: _}, :adopted, %{id: _} = p, s do
        {:noreply, {p, s}}
      end

      ignore_broadcast :pets, [:renamed, :rehomed]
    end
    """
  end

  defp references(source) do
    compile!(source)
    collect([])
  end

  defp collect(acc) do
    receive do
      {:trace, kind, function} -> collect([{kind, function} | acc])
    after
      0 -> acc
    end
  end

  defp compile_time?({kind, function}) do
    function == nil or kind in [:require, :remote_macro, :struct_expansion, :import]
  end

  test "a broadcaster and subscriber reference the manifest only at runtime" do
    references = references(source())

    assert references != []
    assert Enum.reject(references, &compile_time?/1) == references
    assert {:remote_function, {:__verified_pubsub_verify__, 1}} in references
  end

  test "the tracer sees a compile-time reference" do
    assert Enum.any?(
             references("""
             defmodule #{unique_module("VPTest.Dependency")} do
               @name #{inspect(@manifest)}.__verified_pubsub_name__()
               def name, do: @name
             end
             """),
             &compile_time?/1
           )
  end

  describe "an edit to the manifest" do
    defp manifest_source(module, events) do
      messages =
        Enum.map_join(events, "\n", &"message #{inspect(&1)} do\n field :id, :string\n end")

      """
      defmodule #{module} do
        use VerifiedPubSub.Manifest, pubsub: VerifiedPubSub.TestPubSub

        topic :pets, ["edited", :owner_id] do
          #{messages}
        end
      end
      """
    end

    # Returns the warnings that `fun` gives, and drops what it prints.
    defp warnings_of(fun) do
      {{_result, diagnostics}, _stderr} = with_io(:stderr, fn -> Code.with_diagnostics(fun) end)
      for %{severity: :warning} = diagnostic <- diagnostics, do: diagnostic.message
    end

    test "gives new warnings when the checks of a caller run again" do
      manifest = unique_module("VPTest.EditedTopics")
      compile!(manifest_source(manifest, [:adopted, :rehomed]))

      caller =
        compile!("""
        defmodule #{unique_module("VPTest.EditedCaller")} do
          use VerifiedPubSub.Subscriber, manifest: #{manifest}

          def go(id), do: broadcast!(:pets, %{owner_id: id}, :rehomed, %{id: id})

          handle_broadcast :pets, [:adopted, :rehomed], p, s do
            {:noreply, {p, s}}
          end
        end
        """)

      assert warnings_of(fn -> caller.__verified_pubsub_verify__(caller) end) == []

      # Mix runs @after_verify of the caller again when its runtime dependency changes.
      # This test redefines the manifest, and runs the callback by hand.
      warnings_of(fn -> Code.compile_string(manifest_source(manifest, [:adopted])) end)

      assert [broadcast, coverage] =
               warnings_of(fn -> caller.__verified_pubsub_verify__(caller) end)

      assert broadcast =~ "unknown event :rehomed on topic :pets"
      assert coverage =~ "handles messages that #{manifest} does not declare"
    end
  end
end
