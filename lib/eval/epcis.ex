defmodule Kylix.Eval.Epcis do
  @moduledoc """
  Loads the Chiang Rai coffee and tea EPCIS fixture through the public record API.
  """

  alias Kylix.Auth.SignatureVerifier
  alias Kylix.Ontology.EpcisMapping

  @fixture_path Path.join(["eval", "epcis", "chiang-rai.json"])

  @doc """
  Signs and records master-data triples and mapped EPCIS events.

  Returns `{:ok, %{master: n, events: m, triples: t}}` or `{:error, reason}`.
  """
  def record(opts) when is_list(opts) do
    validator_id = Keyword.fetch!(opts, :validator_id)
    private_key = Keyword.fetch!(opts, :private_key)

    with {:ok, fixture} <- load_fixture(),
         {:ok, master_n} <- record_master(fixture, validator_id, private_key),
         {:ok, event_n, triple_n} <- record_events(fixture, validator_id, private_key) do
      {:ok, %{master: master_n, events: event_n, triples: triple_n}}
    end
  end

  @doc "Invalid events and triples that the loader and profile must reject."
  def invalid do
    {:ok, fixture} = load_fixture()
    Map.get(fixture, "invalid", %{})
  end

  @doc "Read the Chiang Rai fixture."
  def load_fixture do
    with {:ok, body} <- File.read(fixture_path()) do
      Jason.decode(body)
    end
  end

  defp record_master(fixture, validator_id, private_key) do
    facts = Map.get(fixture, "master_data", [])

    Enum.reduce_while(facts, {:ok, 0}, fn fact, {:ok, n} ->
      case record_triple(fact["s"], fact["p"], fact["o"], validator_id, private_key) do
        {:ok, _} -> {:cont, {:ok, n + 1}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  defp record_events(fixture, validator_id, private_key) do
    events = Map.get(fixture, "events", [])

    Enum.reduce_while(events, {:ok, 0, 0}, fn event, {:ok, event_n, triple_n} ->
      case record_event(event, validator_id, private_key) do
        {:ok, n} -> {:cont, {:ok, event_n + 1, triple_n + n}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  defp record_event(event, validator_id, private_key) do
    with {:ok, triples} <- EpcisMapping.to_triples(event) do
      record_triples(triples, validator_id, private_key)
    end
  end

  defp record_triples(triples, validator_id, private_key) do
    Enum.reduce_while(triples, {:ok, 0}, fn {s, p, o}, {:ok, n} ->
      case record_triple(s, p, o, validator_id, private_key) do
        {:ok, _} -> {:cont, {:ok, n + 1}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  defp record_triple(s, p, o, validator_id, private_key) do
    payload = SignatureVerifier.transaction_payload(s, p, o, validator_id)
    signature = SignatureVerifier.sign(payload, private_key)
    Kylix.add_transaction(s, p, o, validator_id, signature)
  end

  defp fixture_path do
    Path.expand(@fixture_path)
  end
end
