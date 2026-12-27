defmodule Kylix.Storage.PersistentDAGEngine do
  @moduledoc false

  use GenServer
  require Logger

  @db_dir "data/dag_storage"
  @nodes_dir "nodes"
  @quarantine_dir "quarantine"

  def start_link(opts \\ []) do
    db_path = Keyword.get(opts, :db_path, @db_dir)
    GenServer.start_link(__MODULE__, [db_path: db_path], name: __MODULE__)
  end

  def store(data), do: GenServer.call(__MODULE__, {:store, data})

  def query(pattern), do: GenServer.call(__MODULE__, {:query, pattern})

  @impl true
  def init(opts) do
    db_path = Keyword.get(opts, :db_path, @db_dir)

    File.mkdir_p!(Path.join(db_path, @nodes_dir))

    {nodes, next_id} = load_nodes(db_path)

    {:ok,
     %{
       db_path: db_path,
       nodes: nodes,
       next_id: next_id,
       subject_index: build_index(nodes, :subject),
       predicate_index: build_index(nodes, :predicate),
       object_index: build_index(nodes, :object)
     }}
  end

  defp load_nodes(db_path) do
    dir = Path.join(db_path, @nodes_dir)

    {nodes, max_id} =
      dir
      |> list_bin_files()
      |> Enum.sort_by(&node_sort_key/1)
      |> Enum.reduce({%{}, 0}, fn file, {acc, max_id} ->
        load_node_file(db_path, dir, file, acc, max_id)
      end)

    # Include quarantined filenames so a corrupt highest id is not reused after
    # the first boot moves that file out of nodes/.
    max_id = max(max_id, max_quarantine_id(db_path))
    {nodes, max_id + 1}
  end

  defp load_node_file(db_path, dir, file, acc, max_id) do
    node_id = Path.rootname(file)
    max_id = max(max_id, parse_node_id(node_id))
    path = Path.join(dir, file)

    case read_node(path) do
      {:ok, node_data} ->
        {Map.put(acc, node_id, node_data), max_id}

      {:error, reason} ->
        quarantine_node(db_path, file, reason)
        {acc, max_id}
    end
  end

  defp read_node(path) do
    case File.read(path) do
      {:ok, binary} -> decode_node(binary)
      {:error, reason} -> {:error, reason}
    end
  end

  defp decode_node(binary) do
    {:ok, :erlang.binary_to_term(binary, [:safe])}
  rescue
    ArgumentError -> {:error, :corrupt}
  end

  defp quarantine_node(db_path, file, reason) do
    src = Path.join([db_path, @nodes_dir, file])
    dest_dir = Path.join(db_path, @quarantine_dir)
    File.mkdir_p!(dest_dir)
    dest = unique_quarantine_path(dest_dir, file)

    case File.rename(src, dest) do
      :ok ->
        Logger.error("Quarantined corrupt node file #{file}: #{inspect(reason)}")

      {:error, rename_reason} ->
        Logger.error(
          "Skipping corrupt node file #{file}: #{inspect(reason)} " <>
            "(quarantine failed: #{inspect(rename_reason)})"
        )
    end
  end

  defp unique_quarantine_path(dest_dir, file) do
    dest = Path.join(dest_dir, file)

    if File.exists?(dest) do
      Path.join(dest_dir, "#{file}.#{System.unique_integer([:positive])}")
    else
      dest
    end
  end

  defp list_bin_files(dir) do
    if File.dir?(dir) do
      dir
      |> File.ls!()
      |> Enum.filter(&String.ends_with?(&1, ".bin"))
    else
      []
    end
  end

  defp node_sort_key(file) do
    file
    |> Path.rootname()
    |> parse_node_id()
  end

  defp parse_node_id(node_id) do
    case Integer.parse(node_id) do
      {id, ""} -> id
      _ -> 0
    end
  end

  defp max_quarantine_id(db_path) do
    db_path
    |> Path.join(@quarantine_dir)
    |> list_quarantine_files()
    |> Enum.map(&quarantine_node_id/1)
    |> Enum.max(fn -> 0 end)
  end

  defp list_quarantine_files(dir) do
    if File.dir?(dir) do
      File.ls!(dir)
    else
      []
    end
  end

  defp quarantine_node_id(file) do
    case Regex.run(~r/^(\d+)\.bin(?:\.|$)/, file) do
      [_, id] -> String.to_integer(id)
      _ -> 0
    end
  end

  defp build_index(nodes, field) do
    Enum.reduce(nodes, %{}, fn {node_id, data}, acc ->
      put_index_entry(acc, data, field, node_id)
    end)
  end

  defp put_index_entry(index, data, field, node_id) do
    if is_map(data) and Map.has_key?(data, field) do
      Map.update(index, Map.get(data, field), [node_id], &[node_id | &1])
    else
      index
    end
  end

  @impl true
  def handle_call({:store, data}, _from, state) do
    if is_map(data) do
      id = Integer.to_string(state.next_id)

      case write_node(id, data, state) do
        {:ok, new_state} -> {:reply, {:ok, id}, new_state}
        {:error, reason} -> {:reply, {:error, reason}, state}
      end
    else
      {:reply, {:error, :invalid_data}, state}
    end
  end

  @impl true
  def handle_call({:query, pattern}, _from, state) do
    {s, p, o} = pattern

    Logger.debug("Querying with pattern {#{inspect(s)}, #{inspect(p)}, #{inspect(o)}}")

    matches =
      state
      |> lookup_candidates(s, p, o)
      |> Enum.filter(fn {_node_id, data} -> pattern_match?(data, s, p, o) end)

    results = Enum.map(matches, fn {node_id, data} -> {node_id, data, []} end)
    Logger.debug("Query matched #{length(results)} nodes")
    {:reply, {:ok, results}, state}
  end

  defp lookup_candidates(state, s, _p, _o) when s != nil do
    lookup_index(state, state.subject_index, s)
  end

  defp lookup_candidates(state, _s, _p, o) when o != nil do
    lookup_index(state, state.object_index, o)
  end

  defp lookup_candidates(state, _s, p, _o) when p != nil do
    lookup_index(state, state.predicate_index, p)
  end

  defp lookup_candidates(state, _s, _p, _o), do: Map.to_list(state.nodes)

  defp lookup_index(state, index, key) do
    index
    |> Map.get(key, [])
    |> Enum.reverse()
    |> Enum.map(fn node_id ->
      case Map.fetch(state.nodes, node_id) do
        {:ok, data} -> {node_id, data}
        :error -> nil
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

  defp write_node(node_id, data, state) do
    node_path = Path.join([state.db_path, @nodes_dir, "#{node_id}.bin"])

    if Map.has_key?(state.nodes, node_id) or File.exists?(node_path) do
      {:error, :id_collision}
    else
      persist_written_node(node_path, node_id, data, state)
    end
  end

  defp persist_written_node(node_path, node_id, data, state) do
    case atomic_write(node_path, data) do
      :ok ->
        Logger.debug("Node #{node_id} persisted to disk")
        {:ok, put_node(state, node_id, data)}

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp put_node(state, node_id, data) do
    %{
      state
      | nodes: Map.put(state.nodes, node_id, data),
        next_id: state.next_id + 1,
        subject_index: put_index_entry(state.subject_index, data, :subject, node_id),
        predicate_index: put_index_entry(state.predicate_index, data, :predicate, node_id),
        object_index: put_index_entry(state.object_index, data, :object, node_id)
    }
  end

  defp atomic_write(path, data) do
    tmp_path = path <> ".tmp"
    serialized_data = :erlang.term_to_binary(data)

    case File.open(tmp_path, [:write, :binary]) do
      {:ok, fd} ->
        finish_atomic_write(fd, tmp_path, path, serialized_data)

      {:error, reason} ->
        {:error, reason}
    end
  end

  defp finish_atomic_write(fd, tmp_path, path, serialized_data) do
    result = write_and_sync(fd, serialized_data)
    File.close(fd)

    case result do
      :ok ->
        rename_tmp(tmp_path, path)

      {:error, reason} ->
        _ = File.rm(tmp_path)
        {:error, reason}
    end
  end

  defp write_and_sync(fd, serialized_data) do
    with :ok <- IO.binwrite(fd, serialized_data) do
      :file.sync(fd)
    end
  end

  defp rename_tmp(tmp_path, path) do
    case File.rename(tmp_path, path) do
      :ok ->
        # Persist the directory entry that rename created. The node bytes are
        # already fsynced; a missing directory sync would only risk losing the
        # name after a crash.
        _ = fsync_dir(Path.dirname(path))
        :ok

      {:error, reason} ->
        _ = File.rm(tmp_path)
        {:error, reason}
    end
  end

  # Directory fsync is supported on Unix BEAM via [:read, :directory]. Some
  # platforms reject opening or syncing a directory; those errors are ignored
  # so a successful rename still counts as a completed write.
  defp fsync_dir(dir) do
    case open_directory(dir) do
      {:ok, fd} ->
        result = sync_directory(fd)
        :file.close(fd)
        result

      {:error, _reason} ->
        :ok
    end
  end

  defp open_directory(dir) do
    case :file.open(dir, [:read, :directory]) do
      {:ok, fd} -> {:ok, fd}
      {:error, _} -> :file.open(dir, [:read])
    end
  end

  defp sync_directory(fd) do
    case :file.sync(fd) do
      :ok -> :ok
      {:error, _reason} -> :ok
    end
  end
end
