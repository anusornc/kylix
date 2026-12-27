defmodule Kylix.Eval.EpcisRunner do
  @moduledoc """
  Loads the Chiang Rai EPCIS fixture, runs the traceability queries, and diffs
  expected bindings. Invalid fixture events must be rejected.
  """

  alias Kylix.Auth.SignatureVerifier
  alias Kylix.Eval.Epcis
  alias Kylix.Eval.EpcisSuite
  alias Kylix.Ontology.EpcisMapping
  alias Kylix.Query.SparqlEngine

  @doc """
  Records the Chiang Rai fixture, checks invalid events, executes each query,
  and diffs `eval/epcis/expected/*.json`.

  Returns `{:ok, rows}` when every query matches, otherwise `{:error, rows}`.
  """
  def run(opts) when is_list(opts) do
    with {:ok, _counts} <- Epcis.record(opts),
         :ok <- reject_invalid(opts) do
      rows = Enum.map(EpcisSuite.names(), &diff_query/1)
      IO.puts(format_table(rows))

      if Enum.all?(rows, & &1.match?) do
        {:ok, rows}
      else
        {:error, rows}
      end
    end
  end

  defp reject_invalid(opts) do
    invalid = Epcis.invalid()
    events = Map.get(invalid, "events", [])
    triples = Map.get(invalid, "triples", [])

    with :ok <- reject_events(events) do
      reject_triples(triples, opts)
    end
  end

  defp reject_events(events) do
    Enum.reduce_while(events, :ok, fn event, :ok ->
      case EpcisMapping.to_triples(event) do
        {:error, _} -> {:cont, :ok}
        {:ok, triples} -> reject_mapped_event(event, triples)
      end
    end)
  end

  defp reject_mapped_event(event, triples) do
    if Enum.any?(triples, fn {s, p, o} ->
         match?({:error, _}, Kylix.Ontology.validate_triple(s, p, o))
       end) do
      {:cont, :ok}
    else
      {:halt, {:error, {:invalid_event_accepted, event}}}
    end
  end

  defp reject_triples(triples, opts) do
    validator_id = Keyword.fetch!(opts, :validator_id)
    private_key = Keyword.fetch!(opts, :private_key)

    Enum.reduce_while(triples, :ok, fn fact, :ok ->
      s = fact["s"]
      p = fact["p"]
      o = fact["o"]
      payload = SignatureVerifier.transaction_payload(s, p, o, validator_id)
      signature = SignatureVerifier.sign(payload, private_key)

      case Kylix.add_transaction(s, p, o, validator_id, signature) do
        {:error, _} -> {:cont, :ok}
        {:ok, _} -> {:halt, {:error, {:invalid_triple_accepted, fact}}}
      end
    end)
  end

  defp diff_query(name) do
    query = EpcisSuite.query(name)
    expected = EpcisSuite.expected(name)
    {:ok, kylix} = SparqlEngine.execute(query)

    %{name: name, kylix: kylix, expected: expected, match?: kylix == expected}
  end

  defp format_table(rows) do
    header = "| EPCIS query | Kylix |"
    sep = "| --- | --- |"

    body =
      Enum.map(rows, fn row ->
        "| #{row.name} | #{format_kylix(row.kylix)} |"
      end)

    Enum.join([header, sep | body], "\n")
  end

  defp format_kylix(bindings) do
    Enum.map_join(bindings, "; ", fn row ->
      row
      |> Enum.sort_by(fn {k, _v} -> k end)
      |> Enum.map_join(", ", fn {_k, v} -> to_string(v) end)
    end)
  end
end
