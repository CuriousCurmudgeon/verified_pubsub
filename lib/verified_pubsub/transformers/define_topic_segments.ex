defmodule VerifiedPubSub.Transformers.DefineTopicSegments do
  @moduledoc """
  Defines `__verified_pubsub_segments__/1` on the manifest, with one clause for each topic.

  Each clause takes the name of a topic, and returns its segments. A call site that binds
  its manifest with `verify: :after_verify` does not read the manifest while it compiles,
  so it calls this function to build the wire topic at runtime. The last clause raises for
  an unknown topic, which a call site can reach only when its compiler warning was ignored.
  """

  use Spark.Dsl.Transformer

  alias Spark.Dsl.Transformer

  @impl true
  def after?(VerifiedPubSub.Transformers.ValidateTopics), do: true
  def after?(_), do: false

  @impl true
  def transform(dsl) do
    clauses =
      for topic <- Transformer.get_entities(dsl, [:topics]) do
        quote do
          @doc false
          def __verified_pubsub_segments__(unquote(topic.name)) do
            unquote(topic.segments)
          end
        end
      end

    fallback =
      quote do
        @doc false
        def __verified_pubsub_segments__(topic) do
          raise ArgumentError,
                "unknown topic #{inspect(topic)} in #{inspect(__MODULE__)}. " <>
                  "See the compiler warning at the call site."
        end
      end

    # One eval defines every clause, so the clauses of the function stay together.
    {:ok, Transformer.eval(dsl, [], quote(do: (unquote_splicing(clauses ++ [fallback]))))}
  end
end
