defmodule Kylix.Storage.PersistentDAGEngineTest do
  use ExUnit.Case, async: false

  alias Kylix.Storage.PersistentDAGEngine

  @legacy_dir Path.expand("../fixtures/storage/legacy_nodes", __DIR__)

  setup do
    tmp = Path.join(System.tmp_dir!(), "kylix-disk-#{System.unique_integer([:positive])}")
    File.mkdir_p!(Path.join(tmp, "nodes"))

    on_exit(fn ->
      File.rm_rf!(tmp)
    end)

    {:ok, db_path: tmp}
  end

  test "loads fixture files written in the original term_to_binary format", %{db_path: db_path} do
    copy_legacy_nodes(db_path)
    start_engine!(db_path)

    assert {:ok, [{"1", data1, []}]} =
             PersistentDAGEngine.query(
               {"entity:legacy-1", "prov:wasGeneratedBy", "activity:legacy"}
             )

    assert data1.subject == "entity:legacy-1"
    assert data1.signature == "legacy-sig-1"

    assert {:ok, [{"2", data2, []}]} =
             PersistentDAGEngine.query({"entity:legacy-2", nil, nil})

    assert data2.object == "agent:legacy"

    assert {:ok, "3"} =
             PersistentDAGEngine.store(%{
               subject: "entity:legacy-3",
               predicate: "prov:wasGeneratedBy",
               object: "activity:legacy"
             })
  end

  test "boot skips a truncated .bin file and keeps serving valid nodes", %{db_path: db_path} do
    write_node(db_path, "1", %{subject: "s1", predicate: "p", object: "o1"})
    File.write!(Path.join([db_path, "nodes", "2.bin"]), <<1, 2, 3, 4, 5>>)

    start_engine!(db_path)

    assert {:ok, [{"1", %{subject: "s1"}, []}]} = PersistentDAGEngine.query({"s1", "p", "o1"})
    assert {:ok, []} = PersistentDAGEngine.query({nil, nil, "missing"})
    refute File.exists?(Path.join([db_path, "nodes", "2.bin"]))
    assert File.exists?(Path.join([db_path, "quarantine", "2.bin"]))

    assert {:ok, "3"} =
             PersistentDAGEngine.store(%{subject: "s3", predicate: "p", object: "o3"})
  end

  test "boot skips a corrupt .bin file after restart", %{db_path: db_path} do
    start_engine!(db_path)

    assert {:ok, "1"} =
             PersistentDAGEngine.store(%{subject: "keep", predicate: "p", object: "o"})

    stop_supervised!(PersistentDAGEngine)
    File.write!(Path.join([db_path, "nodes", "1.bin"]), "not-a-erlang-term")
    write_node(db_path, "2", %{subject: "kept", predicate: "p", object: "o2"})

    start_engine!(db_path)

    assert {:ok, [{"2", %{subject: "kept"}, []}]} = PersistentDAGEngine.query({"kept", "p", "o2"})
    assert {:ok, []} = PersistentDAGEngine.query({"keep", "p", "o"})
    assert File.exists?(Path.join([db_path, "quarantine", "1.bin"]))
  end

  test "ignores leftover .tmp files on boot", %{db_path: db_path} do
    write_node(db_path, "1", %{subject: "s1", predicate: "p", object: "o1"})
    File.write!(Path.join([db_path, "nodes", "2.bin.tmp"]), "partial-write")

    start_engine!(db_path)

    assert {:ok, [{"1", _, []}]} = PersistentDAGEngine.query({"s1", nil, nil})

    assert {:ok, "2"} =
             PersistentDAGEngine.store(%{subject: "s2", predicate: "p", object: "o2"})
  end

  test "successful writes leave a readable .bin and no .tmp", %{db_path: db_path} do
    start_engine!(db_path)

    assert {:ok, "1"} =
             PersistentDAGEngine.store(%{subject: "s", predicate: "p", object: "o"})

    node_path = Path.join([db_path, "nodes", "1.bin"])
    assert File.exists?(node_path)
    refute File.exists?(node_path <> ".tmp")

    decoded =
      node_path
      |> File.read!()
      |> :erlang.binary_to_term([:safe])

    assert decoded.subject == "s"
  end

  test "indexed queries match by subject, predicate, and object", %{db_path: db_path} do
    start_engine!(db_path)

    assert {:ok, "1"} =
             PersistentDAGEngine.store(%{subject: "s1", predicate: "p1", object: "o1"})

    assert {:ok, "2"} =
             PersistentDAGEngine.store(%{subject: "s1", predicate: "p2", object: "o2"})

    assert {:ok, "3"} =
             PersistentDAGEngine.store(%{subject: "s2", predicate: "p1", object: "o1"})

    assert {:ok, subject_hits} = PersistentDAGEngine.query({"s1", nil, nil})
    assert Enum.map(subject_hits, &elem(&1, 0)) == ["1", "2"]

    assert {:ok, predicate_hits} = PersistentDAGEngine.query({nil, "p1", nil})
    assert Enum.map(predicate_hits, &elem(&1, 0)) == ["1", "3"]

    assert {:ok, object_hits} = PersistentDAGEngine.query({nil, nil, "o1"})
    assert Enum.map(object_hits, &elem(&1, 0)) == ["1", "3"]

    assert {:ok, [{"1", _, []}]} = PersistentDAGEngine.query({"s1", "p1", "o1"})
    assert {:ok, all} = PersistentDAGEngine.query({nil, nil, nil})
    assert length(all) == 3
  end

  test "does not reuse a quarantined highest id after two restarts", %{db_path: db_path} do
    write_node(db_path, "1", %{subject: "s1", predicate: "p", object: "o1"})
    File.write!(Path.join([db_path, "nodes", "2.bin"]), <<1, 2, 3, 4, 5>>)

    start_engine!(db_path)
    assert File.exists?(Path.join([db_path, "quarantine", "2.bin"]))
    stop_supervised!(PersistentDAGEngine)

    start_engine!(db_path)
    stop_supervised!(PersistentDAGEngine)

    start_engine!(db_path)

    assert {:ok, "3"} =
             PersistentDAGEngine.store(%{subject: "s3", predicate: "p", object: "o3"})

    refute File.exists?(Path.join([db_path, "nodes", "2.bin"]))
    assert File.exists?(Path.join([db_path, "nodes", "3.bin"]))
  end

  test "next_id continues after restart without clobbering existing files", %{db_path: db_path} do
    start_engine!(db_path)

    assert {:ok, "1"} =
             PersistentDAGEngine.store(%{subject: "s1", predicate: "p", object: "o1"})

    stop_supervised!(PersistentDAGEngine)
    start_engine!(db_path)

    assert {:ok, "2"} =
             PersistentDAGEngine.store(%{subject: "s2", predicate: "p", object: "o2"})

    assert File.exists?(Path.join([db_path, "nodes", "1.bin"]))
    assert File.exists?(Path.join([db_path, "nodes", "2.bin"]))
  end

  defp start_engine!(db_path) do
    start_supervised!({PersistentDAGEngine, [db_path: db_path]})
  end

  defp copy_legacy_nodes(db_path) do
    dest = Path.join(db_path, "nodes")

    @legacy_dir
    |> File.ls!()
    |> Enum.each(fn file ->
      File.cp!(Path.join(@legacy_dir, file), Path.join(dest, file))
    end)
  end

  defp write_node(db_path, id, data) do
    path = Path.join([db_path, "nodes", "#{id}.bin"])
    File.write!(path, :erlang.term_to_binary(data))
  end
end
