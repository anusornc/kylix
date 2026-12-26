defmodule Kylix.Storage.DAGEngine do
  @moduledoc false

  # GenServer สำหรับจัดการกราฟแบบ DAG (Directed Acyclic Graph)
  use GenServer

  # ชื่อตารางสำหรับเก็บโหนด
  @table :dag_nodes

  # เริ่มต้น GenServer สำหรับ DAG Engine
  @spec start_link(keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(_opts \\ []) do
    GenServer.start_link(__MODULE__, [], name: __MODULE__)
  end

  def store(data), do: GenServer.call(__MODULE__, {:store, data})

  def query(pattern), do: GenServer.call(__MODULE__, {:query, pattern})

  @impl true
  def init(_args) do
    # สร้างตาราง ets สำหรับโหนด
    :ets.new(@table, [:set, :named_table, :protected])

    # Add indexes for common query patterns
    :ets.new(:subject_index, [:bag, :named_table, :protected])
    :ets.new(:predicate_index, [:bag, :named_table, :protected])
    :ets.new(:object_index, [:bag, :named_table, :protected])

    {:ok, %{}}
  end

  @impl true
  def handle_call({:store, data}, _from, state) do
    if is_map(data) do
      keys = :ets.tab2list(@table) |> Enum.map(&elem(&1, 0))
      id = Kylix.Storage.unused_id(keys)

      if :ets.member(@table, id) do
        {:reply, {:error, :id_collision}, state}
      else
        insert_node(id, data)
        {:reply, {:ok, id}, state}
      end
    else
      {:reply, {:error, :invalid_data}, state}
    end
  end

  @impl true
  def handle_call({:query, pattern}, _from, state) do
    require Logger

    {s, p, o} = pattern

    Logger.info("Querying with pattern {#{inspect(s)}, #{inspect(p)}, #{inspect(o)}}")

    matched_nodes = lookup_candidates(s, p, o)
    Logger.info("All matched nodes: #{inspect(matched_nodes)}")

    matches = Enum.filter(matched_nodes, fn {_node_id, data} -> pattern_match?(data, s, p, o) end)
    Logger.info("Matched nodes: #{inspect(matches)}")

    results = Enum.map(matches, fn {node_id, data} -> {node_id, data, []} end)
    Logger.info("Query results: #{inspect(results)}")
    {:reply, {:ok, results}, state}
  end

  defp lookup_candidates(s, _p, _o) when s != nil, do: lookup_index(:subject_index, s)
  defp lookup_candidates(_s, _p, o) when o != nil, do: lookup_index(:object_index, o)
  defp lookup_candidates(_s, p, _o) when p != nil, do: lookup_index(:predicate_index, p)
  defp lookup_candidates(_s, _p, _o), do: :ets.tab2list(@table)

  defp lookup_index(index, key) do
    index
    |> :ets.lookup(key)
    |> Enum.map(fn {_, node_id} ->
      case :ets.lookup(@table, node_id) do
        [{^node_id, data}] -> {node_id, data}
        _ -> nil
      end
    end)
    |> Enum.filter(&(&1 != nil))
  end

  defp pattern_match?(data, s, p, o) do
    is_map(data) and
      (s == nil or Map.get(data, :subject) == s) and
      (p == nil or Map.get(data, :predicate) == p) and
      (o == nil or Map.get(data, :object) == o)
  end

  defp insert_node(node_id, data) do
    :ets.insert(@table, {node_id, data})

    if Map.has_key?(data, :subject) do
      :ets.insert(:subject_index, {data.subject, node_id})
    end

    if Map.has_key?(data, :predicate) do
      :ets.insert(:predicate_index, {data.predicate, node_id})
    end

    if Map.has_key?(data, :object) do
      :ets.insert(:object_index, {data.object, node_id})
    end
  end

  @impl true
  def terminate(_reason, _state) do
    :ets.delete(@table)
    :ets.delete(:subject_index)
    :ets.delete(:predicate_index)
    :ets.delete(:object_index)
    :ok
  end
end
