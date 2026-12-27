defmodule Kylix.API.DashboardData do
  @moduledoc """
  Read-only chain snapshots for the dashboard: stats, latest transactions, and the lineage graph.
  """

  @latest_limit 12

  @doc """
  Returns transaction counts, validator roster size, and the newest stored statements.
  """
  @spec stats() :: map()
  def stats do
    transactions = transactions()
    validators = Kylix.get_validators()

    %{
      status: "success",
      data: %{
        transaction_count: length(transactions),
        validator_count: length(validators),
        validators: validators,
        latest_transactions: Enum.take(transactions, @latest_limit)
      }
    }
  end

  @doc """
  Returns graph nodes and predicate-labelled edges for every stored triple.
  """
  @spec graph() :: map()
  def graph do
    transactions = transactions()
    nodes = graph_nodes(transactions)
    edges = Enum.map(transactions, &graph_edge/1)

    %{
      status: "success",
      data: %{
        node_count: length(nodes),
        edge_count: length(edges),
        nodes: nodes,
        edges: edges
      }
    }
  end

  defp transactions do
    stored_nodes()
    |> Enum.map(&transaction_payload/1)
    |> Enum.sort_by(&sort_key/1, :desc)
  end

  defp stored_nodes do
    case Kylix.Storage.query({nil, nil, nil}) do
      {:ok, results} ->
        results
        |> Enum.map(&node_from_result/1)
        |> Enum.reject(&is_nil/1)

      {:error, _reason} ->
        []
    end
  end

  defp node_from_result({id, data, _edges}) when is_map(data) do
    if triple?(data), do: {id, data}, else: nil
  end

  defp node_from_result(_other), do: nil

  defp triple?(data) do
    Map.has_key?(data, :subject) and Map.has_key?(data, :predicate) and
      Map.has_key?(data, :object)
  end

  defp transaction_payload({id, data}) do
    %{
      id: id,
      subject: data.subject,
      predicate: data.predicate,
      object: data.object,
      validator: Map.get(data, :validator),
      hash: Map.get(data, :hash),
      timestamp: format_timestamp(Map.get(data, :timestamp))
    }
  end

  defp graph_nodes(transactions) do
    transactions
    |> Enum.flat_map(fn tx -> [tx.subject, tx.object] end)
    |> Enum.uniq()
    |> Enum.sort()
    |> Enum.map(fn id -> %{id: id, label: id, kind: node_kind(id)} end)
  end

  defp graph_edge(tx) do
    %{
      id: tx.id,
      source: tx.subject,
      target: tx.object,
      predicate: tx.predicate,
      validator: tx.validator
    }
  end

  defp node_kind(id) when is_binary(id) do
    prefix_kind(id)
  end

  defp node_kind(_id), do: "resource"

  defp prefix_kind("entity:" <> _), do: "entity"
  defp prefix_kind("activity:" <> _), do: "activity"
  defp prefix_kind("agent:" <> _), do: "agent"
  defp prefix_kind("sgtin:" <> _), do: "gs1"
  defp prefix_kind("sscc:" <> _), do: "gs1"
  defp prefix_kind("lgtin:" <> _), do: "gs1"
  defp prefix_kind("sgln:" <> _), do: "gs1"
  defp prefix_kind("grai:" <> _), do: "gs1"
  defp prefix_kind("giai:" <> _), do: "gs1"
  defp prefix_kind("gsin:" <> _), do: "gs1"
  defp prefix_kind("https://id.gs1.org/" <> _), do: "gs1"
  defp prefix_kind(_id), do: "resource"

  defp sort_key(tx) do
    {tx.timestamp || "", tx.id}
  end

  defp format_timestamp(%DateTime{} = datetime), do: DateTime.to_iso8601(datetime)
  defp format_timestamp(%NaiveDateTime{} = datetime), do: NaiveDateTime.to_iso8601(datetime)
  defp format_timestamp(value) when is_binary(value), do: value
  defp format_timestamp(_value), do: nil
end
