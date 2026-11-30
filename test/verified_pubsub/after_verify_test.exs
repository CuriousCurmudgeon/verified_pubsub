defmodule VerifiedPubSub.AfterVerifyTest do
  use ExUnit.Case, async: true

  alias VerifiedPubSub.Message

  import ExUnit.CaptureIO
  import VerifiedPubSub.CompileHelper

  @manifest VerifiedPubSub.TestManifests.Basic

  defmodule Broadcaster do
    use VerifiedPubSub, manifest: VerifiedPubSub.TestManifests.Basic, verify: :after_verify

    def sub(id), do: subscribe(:pets, %{owner_id: id})
    def unsub(id), do: unsubscribe(:pets, %{owner_id: id})
    def topic_for(id), do: topic(:pets, %{owner_id: id})
    def adopted(id, payload), do: broadcast!(:pets, %{owner_id: id}, :adopted, payload)

    def adopted_from(from, id, payload),
      do: broadcast_from!(from, :pets, %{owner_id: id}, :adopted, payload)

    def alert(payload), do: broadcast(:system, :alert, payload)
    def sub_system, do: subscribe(:system)
  end

  defmodule Subscriber do
    use VerifiedPubSub.Subscriber,
      manifest: VerifiedPubSub.TestManifests.Basic,
      verify: :after_verify

    handle_broadcast :pets, %{owner_id: owner}, :adopted, %{id: id}, test_pid do
      send(test_pid, {:handled, owner, id})
      {:noreply, test_pid}
    end

    ignore_broadcast :pets, [:renamed, :rehomed]
  end

  # The warnings of compiling `source`, as `{line, message}`. The compiler also prints a
  # warning from @after_verify, so this function captures standard error.
  defp warnings(source) do
    file = "test/fixtures/#{unique_module("after_verify")}.ex"

    {{_result, diagnostics}, _stderr} =
      with_io(:stderr, fn ->
        Code.with_diagnostics(fn -> Code.compile_string(source, file) end)
      end)

    for %{severity: :warning} = diagnostic <- diagnostics do
      assert Path.expand(diagnostic.file) == Path.expand(file)
      {line(diagnostic.position), diagnostic.message}
    end
  end

  defp line({line, _column}), do: line
  defp line(line), do: line

  # The text of the CompileError that the same source raises in the default mode. The
  # module gets another name, so that it does not redefine the module of `warnings/1`.
  defp compile_time_error(source) do
    source
    |> String.replace(", verify: :after_verify", "")
    |> String.replace("VPTest.AfterVerify", "VPTest.CompileTime")
    |> compile_error()
    |> Map.fetch!(:description)
    |> String.replace("VPTest.CompileTime", "VPTest.AfterVerify")
  end

  defp broadcaster(body) do
    """
    defmodule #{unique_module("VPTest.AfterVerify")} do
      use VerifiedPubSub, manifest: #{inspect(@manifest)}, verify: :after_verify

      def go(id, payload) do
        _ = {id, payload}
        #{body}
      end
    end
    """
  end

  defp subscriber(body) do
    """
    defmodule #{unique_module("VPTest.AfterVerifySub")} do
      use VerifiedPubSub.Subscriber, manifest: #{inspect(@manifest)}, verify: :after_verify

      #{body}
    end
    """
  end

  setup do
    %{owner_id: unique_owner_id()}
  end

  describe "at runtime" do
    test "subscribe/2 and broadcast!/4 deliver a message", %{owner_id: id} do
      assert :ok = Broadcaster.sub(id)
      assert :ok = Broadcaster.adopted(id, %{id: "c1"})

      assert_receive %Message{
        manifest: @manifest,
        topic: :pets,
        event: :adopted,
        params: %{owner_id: ^id},
        payload: %{id: "c1"}
      }
    end

    test "a topic with no params", %{owner_id: token} do
      assert :ok = Broadcaster.sub_system()
      assert :ok = Broadcaster.alert(%{text: token})
      assert_receive %Message{topic: :system, payload: %{text: ^token}}
    end

    test "unsubscribe/2 stops delivery", %{owner_id: id} do
      assert :ok = Broadcaster.sub(id)
      assert :ok = Broadcaster.unsub(id)
      assert :ok = Broadcaster.adopted(id, %{id: "c1"})
      refute_receive %Message{}, 50
    end

    test "broadcast_from!/5 skips the sender", %{owner_id: id} do
      assert :ok = Broadcaster.sub(id)
      assert :ok = Broadcaster.adopted_from(self(), id, %{id: "c1"})
      refute_receive %Message{}, 50
    end

    test "topic/2 builds the wire topic", %{owner_id: id} do
      assert Broadcaster.topic_for(id) == "owners:#{id}:pets"
    end

    test "a param value is checked", %{owner_id: id} do
      assert_raise VerifiedPubSub.TopicError, fn -> Broadcaster.topic_for("a:b") end
      assert_raise VerifiedPubSub.TopicError, fn -> Broadcaster.adopted("", %{id: id}) end
    end

    test "the payload is checked", %{owner_id: id} do
      assert_raise VerifiedPubSub.PayloadError, fn -> Broadcaster.adopted(id, %{oops: 1}) end
    end

    test "handle_broadcast dispatches", %{owner_id: id} do
      assert :ok = Broadcaster.sub(id)
      assert :ok = Broadcaster.adopted(id, %{id: "c1"})
      assert_receive %Message{} = message

      assert {:noreply, _} = Subscriber.handle_info(message, self())
      assert_receive {:handled, ^id, "c1"}
    end
  end

  describe "a mistake is a warning at the call site, with the text of the compile error" do
    for {name, body, line} <- [
          {"unknown topic", "broadcast!(:petz, %{owner_id: id}, :adopted, payload)", 6},
          {"unknown event", "broadcast!(:pets, %{owner_id: id}, :adoptd, payload)", 6},
          {"wrong params", "broadcast!(:pets, %{owner: id}, :adopted, payload)", 6},
          {"wrong params in subscribe", "subscribe(:pets, %{})", 6},
          {"unknown topic in topic/2", "topic(:petz, %{owner_id: id})", 6},
          {"bad literal payload", ~S|broadcast!(:pets, %{owner_id: id}, :adopted, %{id: 1})|, 6},
          {"undeclared payload key",
           ~S|broadcast!(:pets, %{owner_id: id}, :adopted, %{id: payload, x: "y"})|, 6}
        ] do
      test name do
        source = broadcaster(unquote(body))

        assert [{unquote(line), message}] = warnings(source)
        assert message == compile_time_error(source)
      end
    end

    test "only literal values are checked in a payload" do
      assert warnings(
               broadcaster(~S|broadcast!(:pets, %{owner_id: id}, :adopted, %{id: payload})|)
             ) == []
    end

    test "a subscriber that misses an event" do
      source =
        subscriber("""
        handle_broadcast :pets, :adopted, p, s do
          {:noreply, {p, s}}
        end
        """)

      assert [{_line, message}] = warnings(source)
      assert message == compile_time_error(source)
      assert message =~ ":renamed"
    end

    test "a subscriber that handles an unknown event" do
      source =
        subscriber("""
        handle_broadcast :pets, [:adopted, :renamed, :rehomed, :exploded], p, s do
          {:noreply, {p, s}}
        end
        """)

      assert [{_line, message}] = warnings(source)
      assert message == compile_time_error(source)
      assert message =~ ":exploded"
    end

    test "a subscriber on an unknown topic" do
      source = subscriber("ignore_broadcast :petz, :adopted")

      assert [{_line, message}] = warnings(source)
      assert message == compile_time_error(source)
    end

    test "an unknown param in a params pattern" do
      source =
        subscriber("""
        handle_broadcast :pets, %{owner: o}, [:adopted, :renamed, :rehomed], p, s do
          {:noreply, {o, p, s}}
        end
        """)

      assert [{4, message}] = warnings(source)
      assert message == compile_time_error(source)
    end

    test "an undeclared key in a payload pattern" do
      source =
        subscriber("""
        handle_broadcast :pets, :adopted, %{owner_id: o}, s do
          {:noreply, {o, s}}
        end

        ignore_broadcast :pets, [:renamed, :rehomed]
        """)

      assert [{4, message}] = warnings(source)
      assert message == compile_time_error(source)
      assert message =~ "is a param"
    end

    test "each call site warns" do
      source =
        broadcaster("""
        broadcast!(:petz, %{owner_id: id}, :adopted, payload)
            broadcast!(:pets, %{owner_id: id}, :adoptd, payload)
        """)

      assert [{6, _}, {7, _}] = Enum.sort(warnings(source))
    end
  end

  describe "a call site whose warning was ignored" do
    test "an unknown topic or event raises an ArgumentError that names it" do
      module = unique_module("VPTest.AfterVerifyIgnored")

      warnings("""
      defmodule #{module} do
        use VerifiedPubSub, manifest: #{inspect(@manifest)}, verify: :after_verify
        def topic_for, do: topic(:nope)
        def adopt(id), do: broadcast!(:pets, %{owner_id: id}, :nope, %{})
      end
      """)

      module = Module.concat([module])

      assert_raise ArgumentError, ~r/unknown topic :nope in .*See the compiler warning/, fn ->
        module.topic_for()
      end

      assert_raise ArgumentError, ~r/unknown event :nope on topic :pets/, fn ->
        module.adopt(unique_owner_id())
      end
    end

    test "a manifest with no topics still defines the functions that call sites use" do
      manifest =
        compile!("""
        defmodule #{unique_module("VPTest.EmptyManifest")} do
          use VerifiedPubSub.Manifest, pubsub: VerifiedPubSub.TestPubSub
        end
        """)

      assert_raise ArgumentError, ~r/unknown topic :pets/, fn ->
        manifest.__verified_pubsub_segments__(:pets)
      end

      assert_raise ArgumentError, ~r/unknown event :adopted on topic :pets/, fn ->
        manifest.__verified_pubsub_fields__(:pets, :adopted)
      end
    end
  end

  describe "a manifest: that is not a manifest" do
    for {name, manifest} <- [
          {"a misspelled manifest", "VPTest.NoSuchTopics"},
          {"a module that is not a manifest", "VerifiedPubSub.TestStructs.Point"}
        ] do
      test "#{name} warns at the use" do
        warnings =
          warnings("""
          defmodule #{unique_module("VPTest.NotAManifest")} do
            use VerifiedPubSub, manifest: #{unquote(manifest)}, verify: :after_verify
            def go(id), do: subscribe(:pets, %{owner_id: id})
          end
          """)

        message = "#{unquote(manifest)} is not a VerifiedPubSub manifest"
        assert {2, _} = Enum.find(warnings, fn {_line, text} -> text =~ message end)
      end
    end
  end

  describe "checks that need no manifest stay compile errors" do
    test "a topic that is not a literal atom" do
      assert %CompileError{} =
               compile_error(broadcaster("broadcast!(id, %{owner_id: id}, :adopted, payload)"))
    end

    test "an event that is both handled and ignored" do
      error =
        compile_error(
          subscriber("""
          handle_broadcast :pets, [:adopted, :renamed, :rehomed], p, s do
            {:noreply, {p, s}}
          end

          ignore_broadcast :pets, :adopted
          """)
        )

      assert Exception.message(error) =~ "both handles and ignores"
    end
  end

  describe "the :verify option" do
    test "an invalid value raises" do
      source = """
      defmodule #{unique_module("VPTest.AfterVerifyBad")} do
        use VerifiedPubSub, manifest: #{inspect(@manifest)}, verify: :later
      end
      """

      assert %ArgumentError{message: message} = compile_error(source)
      assert message =~ "invalid :verify option :later"

      assert %ArgumentError{} =
               compile_error(
                 String.replace(source, "use VerifiedPubSub,", "use VerifiedPubSub.Subscriber,")
               )
    end

    test "binding a manifest twice with different modes raises" do
      assert %ArgumentError{message: message} =
               compile_error("""
               defmodule #{unique_module("VPTest.AfterVerifyMixed")} do
                 use VerifiedPubSub.Subscriber, manifest: #{inspect(@manifest)}
                 use VerifiedPubSub, manifest: #{inspect(@manifest)}, verify: :after_verify
               end
               """)

      assert message =~
               "with verify: :compile_time, cannot also bind it with verify: :after_verify"
    end

    test "binding a manifest twice with the same mode works" do
      assert is_atom(
               compile!("""
               defmodule #{unique_module("VPTest.AfterVerifySame")} do
                 use VerifiedPubSub.Subscriber, manifest: #{inspect(@manifest)}, verify: :after_verify
                 use VerifiedPubSub, manifest: #{inspect(@manifest)}, verify: :after_verify

                 def go(id), do: subscribe(:pets, %{owner_id: id})

                 ignore_broadcast :pets, [:adopted, :renamed, :rehomed]
               end
               """)
             )
    end
  end
end
