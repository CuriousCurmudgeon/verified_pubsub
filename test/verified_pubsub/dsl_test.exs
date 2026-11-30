defmodule VerifiedPubSub.DslTest do
  use ExUnit.Case, async: true

  alias VerifiedPubSub.Info
  alias VerifiedPubSub.TestManifests.Basic

  describe "Info.topics/1" do
    test "finds the topics declared at the top level, with no wrapper block" do
      assert [:pets, :system, :typed_payloads] =
               Basic
               |> Info.topics()
               |> Enum.map(& &1.name)
               |> Enum.sort()
    end
  end

  describe "Info.topic/2" do
    test "returns the topic by name" do
      assert {:ok, topic} = Info.topic(Basic, :pets)
      assert topic.segments == ["owners", :owner_id, "pets"]
    end

    test "returns :error for an unknown topic" do
      assert :error = Info.topic(Basic, :nope)
    end

    test "exposes the fields of each event" do
      {:ok, topic} = Info.topic(Basic, :pets)
      adopted = Enum.find(topic.messages, &(&1.name == :adopted))

      assert [{:id, :string}, {:name, :string}] = Enum.map(adopted.fields, &{&1.name, &1.type})
    end
  end

  describe "Info.topic!/2" do
    test "raises for an unknown topic and names the known ones" do
      assert_raise ArgumentError, ~r/unknown topic :nope.*:pets/s, fn ->
        Info.topic!(Basic, :nope)
      end
    end

    test "shows the wire pattern of each known topic" do
      error = assert_raise ArgumentError, fn -> Info.topic!(Basic, :nope) end
      assert Exception.message(error) =~ ~r/:pets\s+owners:<owner_id>:pets/
    end
  end

  describe "Info.match/2" do
    test "finds the topic that a wire topic belongs to, with its params" do
      assert {:ok, :pets, %{owner_id: "42"}} = Info.match(Basic, "owners:42:pets")
    end

    test "matches a topic that takes no params" do
      assert {:ok, :system, %{}} = Info.match(Basic, "system")
    end

    test "returns :error for a wrong literal or a wrong segment count" do
      assert :error = Info.match(Basic, "acounts:42:pets")
      assert :error = Info.match(Basic, "owners:42")
      assert :error = Info.match(Basic, "owners:42:pets:extra")
    end

    test "returns :error when a param segment is empty, which no broadcast builds" do
      assert :error = Info.match(Basic, "owners::pets")
    end

    test "tells apart topics that differ only in segment count" do
      alias VerifiedPubSub.TestManifests.Adjacent
      assert {:ok, :short, %{x: "1"}} = Info.match(Adjacent, "adj:1")
      assert {:ok, :long, %{x: "1"}} = Info.match(Adjacent, "adj:1:b")
    end
  end

  describe "Info.events/2" do
    test "returns the events of a topic in the order of declaration" do
      assert [:adopted, :renamed, :rehomed] = Info.events(Basic, :pets)
      assert [:alert] = Info.events(Basic, :system)
    end
  end

  describe "use VerifiedPubSub.Manifest" do
    test "a manifest with no topics defines the functions that call sites use" do
      manifest =
        VerifiedPubSub.CompileHelper.compile!("""
        defmodule #{VerifiedPubSub.CompileHelper.unique_module("VPTest.EmptyManifest")} do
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

    test "records the name of its Phoenix.PubSub" do
      assert Basic.__verified_pubsub_name__() == VerifiedPubSub.TestPubSub
    end

    test "requires the :pubsub option" do
      error =
        VerifiedPubSub.CompileHelper.compile_error("""
        defmodule #{VerifiedPubSub.CompileHelper.unique_module("VPTest.NoPubSub")} do
          use VerifiedPubSub.Manifest

          topic :pets, ["pets"] do
            message :adopted do
            end
          end
        end
        """)

      assert error, "expected a missing :pubsub option to fail compilation"
      assert Exception.message(error) =~ "pubsub"
    end
  end

  describe "field" do
    test "an aliased struct module in the type resolves to the full module name" do
      manifest =
        VerifiedPubSub.CompileHelper.compile!("""
        defmodule #{VerifiedPubSub.CompileHelper.unique_module("VPTest.AliasedType")} do
          use VerifiedPubSub.Manifest, pubsub: VerifiedPubSub.TestPubSub

          alias VerifiedPubSub.TestStructs.Point

          topic :points, ["points"] do
            message :moved do
              field :point, Point
              field :path, {:list, Point}
            end
          end
        end
        """)

      assert [
               %{name: :point, type: VerifiedPubSub.TestStructs.Point},
               %{name: :path, type: {:list, VerifiedPubSub.TestStructs.Point}}
             ] = manifest.__verified_pubsub_fields__(:points, :moved)
    end

    test "a struct module in the type is not a compile-time dependency of the manifest" do
      # The lexical tracker of a file holds the references that Mix records for it. It stops
      # at the end of the file, so the last expression of the file reads it.
      VerifiedPubSub.CompileHelper.compile!("""
      defmodule #{VerifiedPubSub.CompileHelper.unique_module("VPTest.StructType")} do
        use VerifiedPubSub.Manifest, pubsub: VerifiedPubSub.TestPubSub

        alias VerifiedPubSub.TestStructs.Point

        topic :points, ["points"] do
          message :moved do
            field :point, Point
            field :path, {:list, VerifiedPubSub.TestStructs.Point}
          end
        end
      end

      send(self(), {:references, Kernel.LexicalTracker.references(__ENV__.lexical_tracker)})
      """)

      assert_received {:references, {compile_references, _exports, _runtime, _compile_env}}
      refute VerifiedPubSub.TestStructs.Point in compile_references
    end
  end

  describe "topic, message, field :description" do
    test "comes from a block or a keyword, on a topic, an event, and a field" do
      manifest =
        VerifiedPubSub.CompileHelper.compile!("""
        defmodule #{VerifiedPubSub.CompileHelper.unique_module("VPTest.Described")} do
          use VerifiedPubSub.Manifest, pubsub: VerifiedPubSub.TestPubSub

          topic :pets, ["pets"] do
            description "Pets."

            message :adopted do
              description "Adopted."
              field :id, :string, description: "The pet."
              field :name, :string
            end

            message :rehomed, description: "Rehomed."
          end
        end
        """)

      topic = Info.topic!(manifest, :pets)
      [adopted, rehomed] = topic.messages

      assert topic.description == "Pets."
      assert adopted.description == "Adopted."
      assert rehomed.description == "Rehomed."
      assert [%{description: "The pet."}, %{description: nil}] = adopted.fields
    end

    test "defaults to nil" do
      assert {:ok, %{description: nil, messages: [%{description: nil} | _]}} =
               Info.topic(Basic, :pets)
    end

    test "must be a string" do
      error =
        VerifiedPubSub.CompileHelper.dsl_error("""
        defmodule #{VerifiedPubSub.CompileHelper.unique_module("VPTest.BadDescription")} do
          use VerifiedPubSub.Manifest, pubsub: VerifiedPubSub.TestPubSub

          topic :pets, ["pets"] do
            message :adopted, description: :oops
          end
        end
        """)

      assert %Spark.Error.DslError{} = error
      assert Exception.message(error) =~ "description"
    end
  end
end
