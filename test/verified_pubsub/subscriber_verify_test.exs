defmodule VerifiedPubSub.SubscriberVerifyTest do
  use ExUnit.Case, async: true

  import VerifiedPubSub.CompileHelper

  defp subscriber_source(body) do
    """
    defmodule #{unique_module("VPTest.Sub")} do
      use VerifiedPubSub.Subscriber, manifest: VerifiedPubSub.TestManifests.Basic

      #{body}
    end
    """
  end

  defp all_handled do
    """
    handle_broadcast :pets, :adopted, p, s do
      {:noreply, {p, s}}
    end

    handle_broadcast :pets, :renamed, p, s do
      {:noreply, {p, s}}
    end

    handle_broadcast :pets, :rehomed, p, s do
      {:noreply, {p, s}}
    end
    """
  end

  describe "use VerifiedPubSub.Subscriber" do
    test "a subscriber that covers every event compiles" do
      assert is_atom(compile!(subscriber_source(all_handled())))
    end

    test "a missing event is a warning that names the event and ignore_broadcast/2" do
      warning =
        compile_warning(
          subscriber_source("""
          handle_broadcast :pets, :adopted, p, s do
            {:noreply, {p, s}}
          end
          """)
        )

      assert warning.line == 1

      message = warning.message
      assert message =~ ":renamed"
      assert message =~ ":rehomed"
      assert message =~ "ignore_broadcast"
    end

    test "ignore_broadcast/2 covers an event" do
      assert is_atom(
               compile!(
                 subscriber_source("""
                 handle_broadcast :pets, :adopted, p, s do
                   {:noreply, {p, s}}
                 end

                 ignore_broadcast :pets, :renamed
                 ignore_broadcast :pets, :rehomed
                 """)
               )
             )
    end

    test "a handler for an event that the topic does not declare is a warning that names the event" do
      warning =
        compile_warning(
          subscriber_source("""
          #{all_handled()}

          handle_broadcast :pets, :exploded, p, s do
            {:noreply, {p, s}}
          end
          """)
        )

      assert warning.line == 1

      assert warning.message =~ ":exploded"
    end

    test "a handler for a second topic subscribes to it, and the module must cover it too" do
      # :system declares exactly one event, so a handler for it gives full coverage.
      assert is_atom(
               compile!(
                 subscriber_source("""
                 #{all_handled()}

                 handle_broadcast :system, :alert, p, s do
                   {:noreply, {p, s}}
                 end
                 """)
               )
             )
    end

    test "an inferred second topic with an uncovered event is a warning that names the uncovered events" do
      warning =
        compile_warning("""
        defmodule #{unique_module("VPTest.TwoTopics")} do
          use VerifiedPubSub.Subscriber, manifest: VerifiedPubSub.TestManifests.Basic

          handle_broadcast :system, :alert, p, s do
            {:noreply, {p, s}}
          end

          handle_broadcast :pets, :adopted, p, s do
            {:noreply, {p, s}}
          end
        end
        """)

      assert warning.line == 1

      message = warning.message
      assert message =~ ":renamed"
      assert message =~ ":rehomed"
    end

    test "the removed :topics option gives a migration error" do
      error =
        compile_error("""
        defmodule #{unique_module("VPTest.OldTopics")} do
          use VerifiedPubSub.Subscriber,
            manifest: VerifiedPubSub.TestManifests.Basic,
            topics: [:pets]
        end
        """)

      assert error, "expected :topics to be rejected"
      message = Exception.message(error)
      assert message =~ ":topics option was removed"
      assert message =~ "inferred"
    end

    test "a handler and an ignore_broadcast/2 for the same event are a compile error that names the event" do
      error =
        compile_error(
          subscriber_source("""
          handle_broadcast :pets, :adopted, p, s do
            {:noreply, {p, s}}
          end

          ignore_broadcast :pets, [:adopted, :renamed, :rehomed]
          """)
        )

      assert error, "expected a contradictory declaration to fail compilation"
      message = Exception.message(error)
      assert message =~ "both handles and ignores"
      assert message =~ ":adopted"
    end

    test "ignore_broadcast/2 with a list reports the events that the list leaves out" do
      warning =
        compile_warning(
          subscriber_source("""
          handle_broadcast :pets, :adopted, p, s do
            {:noreply, {p, s}}
          end

          ignore_broadcast :pets, [:renamed]
          """)
        )

      assert warning.line == 1

      assert warning.message =~ ":rehomed"
    end

    test "a module can have several clauses for one event" do
      # This test keeps a past bug from coming back. With list subtraction, the duplicate
      # {:pets, :adopted} leaves a residue, and the check reports it as undeclared.
      assert is_atom(
               compile!(
                 subscriber_source("""
                 handle_broadcast :pets, :adopted, %{id: "special"}, s do
                   {:noreply, s}
                 end

                 handle_broadcast :pets, :adopted, p, s do
                   {:noreply, {p, s}}
                 end

                 ignore_broadcast :pets, :renamed
                 ignore_broadcast :pets, :rehomed
                 """)
               )
             )
    end

    test "an unknown option is a compile error that names the option" do
      error =
        compile_error("""
        defmodule #{unique_module("VPTest.BadOpts")} do
          use VerifiedPubSub.Subscriber,
            manifest: VerifiedPubSub.TestManifests.Basic,
            bogus: true
        end
        """)

      assert error, "expected an unknown option to fail compilation"
      assert Exception.message(error) =~ "bogus"
    end
  end

  describe "handle_broadcast/5" do
    test "a misspelled topic is a warning that names the declared topics" do
      warning =
        compile_warning("""
        defmodule #{unique_module("VPTest.TypoTopic")} do
          use VerifiedPubSub.Subscriber, manifest: VerifiedPubSub.TestManifests.Basic

          handle_broadcast :pet, :adopted, p, s do
            {:noreply, {p, s}}
          end
        end
        """)

      assert warning.line == 1

      message = warning.message
      assert message =~ "unknown topic :pet"

      assert message =~
               ~r{:pets\s+owners:<owner_id>:pets\s+test/support/manifests\.ex:\d+}
    end

    test "a topic that is not a literal is a compile error" do
      error =
        compile_error(
          subscriber_source("""
          @t :pets
          handle_broadcast @t, :adopted, p, s do
            {:noreply, {p, s}}
          end
          """)
        )

      assert error, "expected a non-literal topic to fail compilation"
      assert Exception.message(error) =~ "literal"
    end
  end

  describe "handle_broadcast/5 with a list of events" do
    test "a list covers each event in it" do
      assert is_atom(
               compile!(
                 subscriber_source("""
                 handle_broadcast :pets, [:adopted, :renamed, :rehomed], p, s do
                   {:noreply, {p, s}}
                 end
                 """)
               )
             )
    end

    test "a list reports the events that it leaves out" do
      warning =
        compile_warning(
          subscriber_source("""
          handle_broadcast :pets, [:adopted, :renamed], p, s do
            {:noreply, {p, s}}
          end
          """)
        )

      assert warning.line == 1

      assert warning.message =~ ":rehomed"
    end

    test "an empty list is a compile error" do
      error =
        compile_error(
          subscriber_source("""
          #{all_handled()}

          handle_broadcast :pets, [], p, s do
            {:noreply, {p, s}}
          end
          """)
        )

      assert error, "expected an empty event list to be rejected"
      assert Exception.message(error) =~ "names no event"
    end

    test "an event that is not a literal is a compile error" do
      error =
        compile_error(
          subscriber_source("""
          @e :renamed
          handle_broadcast :pets, [:adopted, @e, :rehomed], p, s do
            {:noreply, {p, s}}
          end
          """)
        )

      assert error, "expected a non-literal event to fail compilation"
      assert Exception.message(error) =~ "literal"
    end

    test "an event that the topic does not declare is a warning that names the event" do
      warning =
        compile_warning(
          subscriber_source("""
          handle_broadcast :pets, [:adopted, :renamed, :rehomed, :exploded], p, s do
            {:noreply, {p, s}}
          end
          """)
        )

      assert warning.line == 1

      assert warning.message =~ ":exploded"
    end

    test "a payload pattern that some events do not declare is one warning that names them" do
      # Only :adopted declares :name.
      warning =
        compile_warning(
          subscriber_source("""
          handle_broadcast :pets, [:adopted, :renamed, :rehomed], %{name: n}, s do
            {:noreply, {n, s}}
          end
          """)
        )

      assert warning.line == 4
      assert warning.message =~ ":renamed, :rehomed on :pets declare no :name."
      assert warning.message =~ ~r{\* :renamed declares \[:id\] at test/support/manifests\.ex:\d+}
      refute warning.message =~ "* :adopted"
    end

    test "a payload pattern that no event declares is one warning for the clause" do
      warning =
        compile_warning(
          subscriber_source("""
          handle_broadcast :pets, [:adopted, :renamed, :rehomed], %{nope: x}, s do
            {:noreply, {x, s}}
          end
          """)
        )

      assert warning.message =~ ":adopted, :renamed, :rehomed on :pets declare no :nope."
    end

    test "a params pattern in the payload slot of a list of events shows the list in the hint" do
      warning =
        compile_warning(
          subscriber_source("""
          handle_broadcast :pets, [:adopted, :renamed, :rehomed], %{owner_id: o}, s do
            {:noreply, {o, s}}
          end
          """)
        )

      assert warning.message =~ "is a param"
      assert warning.message =~ "[:adopted, :renamed, :rehomed], payload, state do"
    end

    test "a payload pattern on an undeclared event warns once, from the coverage check" do
      warning =
        compile_warning(
          subscriber_source("""
          handle_broadcast :pets, [:adopted, :renamed, :rehomed, :exploded], %{id: i}, s do
            {:noreply, {i, s}}
          end
          """)
        )

      assert warning.message =~ "does not declare"
    end

    test "a list and an ignore_broadcast/2 for the same event are a compile error that names the event" do
      error =
        compile_error(
          subscriber_source("""
          handle_broadcast :pets, [:adopted, :renamed], p, s do
            {:noreply, {p, s}}
          end

          ignore_broadcast :pets, [:renamed, :rehomed]
          """)
        )

      assert error, "expected a contradictory declaration to fail compilation"
      message = Exception.message(error)
      assert message =~ "both handles and ignores"
      assert message =~ ":renamed"
    end
  end

  describe "handle_broadcast/6 with a list of events" do
    test "a list covers each event in it" do
      assert is_atom(
               compile!(
                 subscriber_source("""
                 handle_broadcast :pets, %{owner_id: o}, [:adopted, :renamed, :rehomed], p, s do
                   {:noreply, {o, p, s}}
                 end
                 """)
               )
             )
    end
  end

  describe "ignore_broadcast/2" do
    test "accepts a list of events" do
      assert is_atom(
               compile!(
                 subscriber_source("""
                 handle_broadcast :pets, :adopted, p, s do
                   {:noreply, {p, s}}
                 end

                 ignore_broadcast :pets, [:renamed, :rehomed]
                 """)
               )
             )
    end

    test "an empty list is a compile error" do
      error =
        compile_error(
          subscriber_source("""
          #{all_handled()}

          ignore_broadcast :pets, []
          """)
        )

      assert error, "expected an empty ignore list to be rejected"
      assert Exception.message(error) =~ "names no event"
    end
  end
end
