defmodule Kylix.Storage.DAGEngine do
  @moduledoc false

  # GenServer for DAG (Directed Acyclic Graph) storage.
  # Writes stay serialized through the GenServer. Reads go directly to ETS.
  use GenServer
  require Logger

  @table :dag_nodes
  @subject_index :subject_index
  @predicate_index :predicate_index
  @object_index :object_index
  @ets_opts [:named_table, :protected, read_concurrency: true]

  @spec start_link(keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(_opts \\ []) do
    GenServer.start_link(__MODULE__, [], name: __MODULE__)
  end

  def store(data), do: GenServer.call(__MODULE__, {:store, data})

  def query(pattern) do
    {s, p, o} = pattern

    Logger.debug("Querying with pattern {#{inspect(s)}, #{inspect(p)}, #{inspect(o)}}")

    matches =
      s
      |> lookup_candidates(p, o)
      |> Enum.filter(fn {_node_id, data} -> pattern_match?(data, s, p, o) end)

    results = Enum.map(matches, fn {node_id, data} -> {node_id, data, []} end)
    Logger.debug("Query matched #{length(results)} nodes")
    {:ok, results}
  end

  @impl true
  def init(_args) do
    :ets.new(@table, [:set | @ets_opts])
    # duplicate_bag keeps insert O(1); bag scans existing objects for the key.
    :ets.new(@subject_index, [:duplicate_bag | @ets_opts])
    :ets.new(@predicate_index, [:duplicate_bag | @ets_opts])
    :ets.new(@object_index, [:duplicate_bag | @ets_opts])

    {:ok, %{next_id: 1}}
  end

  @impl true
  def handle_call({:store, data}, _from, state) do
    if is_map(data) do
      id = Integer.to_string(state.next_id)
      insert_node(id, data)
      {:reply, {:ok, id}, %{state | next_id: state.next_id + 1}}
    else
      {:reply, {:error, :invalid_data}, state}
    end
  end

  defp lookup_candidates(s, _p, _o) when s != nil, do: lookup_index(@subject_index, s)
  defp lookup_candidates(_s, _p, o) when o != nil, do: lookup_index(@object_index, o)
  defp lookup_candidates(_s, p, _o) when p != nil, do: lookup_index(@predicate_index, p)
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
    # Readers resolve indexed queries by looking up an index and then @table.
    # Publish index entries first so a concurrent reader cannot observe a row
    # that is missing from its indexes. lookup_index/2 drops an index hit whose
    # row is not yet in @table. Unbound queries scan @table, so writing the row
    # last also keeps those readers from seeing an unindexed node.
    if Map.has_key?(data, :subject) do
      :ets.insert(@subject_index, {data.subject, node_id})
    end

    if Map.has_key?(data, :predicate) do
      :ets.insert(@predicate_index, {data.predicate, node_id})
    end

    if Map.has_key?(data, :object) do
      :ets.insert(@object_index, {data.object, node_id})
    end

    :ets.insert(@table, {node_id, data})
  end

  @impl true
  def terminate(_reason, _state) do
    :ets.delete(@table)
    :ets.delete(@subject_index)
    :ets.delete(@predicate_index)
    :ets.delete(@object_index)
    :ok
  end
end
