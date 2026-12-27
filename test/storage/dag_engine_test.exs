defmodule Kylix.Storage.DAGEngineTest do
  use ExUnit.Case, async: false

  alias Kylix.Storage.DAGEngine
  alias Kylix.Test.App

  setup do
    App.restart()
    :ok
  end

  test "assigns monotonic ids without scanning existing keys" do
    assert {:ok, "1"} = DAGEngine.store(%{subject: "s1", predicate: "p", object: "o1"})
    assert {:ok, "2"} = DAGEngine.store(%{subject: "s2", predicate: "p", object: "o2"})
    assert {:ok, "3"} = DAGEngine.store(%{subject: "s3", predicate: "p", object: "o3"})
  end

  test "query reads ETS indexes for subject, predicate, and object" do
    assert {:ok, "1"} = DAGEngine.store(%{subject: "s1", predicate: "p1", object: "o1"})
    assert {:ok, "2"} = DAGEngine.store(%{subject: "s1", predicate: "p2", object: "o2"})
    assert {:ok, "3"} = DAGEngine.store(%{subject: "s2", predicate: "p1", object: "o1"})

    assert {:ok, subject_hits} = DAGEngine.query({"s1", nil, nil})
    assert Enum.map(subject_hits, &elem(&1, 0)) |> Enum.sort() == ["1", "2"]

    assert {:ok, predicate_hits} = DAGEngine.query({nil, "p1", nil})
    assert Enum.map(predicate_hits, &elem(&1, 0)) |> Enum.sort() == ["1", "3"]

    assert {:ok, object_hits} = DAGEngine.query({nil, nil, "o1"})
    assert Enum.map(object_hits, &elem(&1, 0)) |> Enum.sort() == ["1", "3"]

    assert {:ok, [{id, data, []}]} = DAGEngine.query({"s1", "p1", "o1"})
    assert id == "1"
    assert data.object == "o1"
  end

  test "query runs in the caller process rather than the engine GenServer" do
    assert {:ok, "1"} = DAGEngine.store(%{subject: "s", predicate: "p", object: "o"})

    task = Task.async(fn -> DAGEngine.query({"s", "p", "o"}) end)
    assert {:ok, [{"1", %{subject: "s"}, []}]} = Task.await(task)
  end

  test "rejects non-map store payloads" do
    assert {:error, :invalid_data} = DAGEngine.store("triple")
  end

  test "store publishes index entries for a node that query can resolve" do
    assert {:ok, "1"} = DAGEngine.store(%{subject: "s", predicate: "p", object: "o"})

    # insert_node writes indexes before @table so a reader cannot observe a
    # row without its index entries. After store returns, both sides are present.
    assert :ets.lookup(:subject_index, "s") == [{"s", "1"}]
    assert :ets.lookup(:predicate_index, "p") == [{"p", "1"}]
    assert :ets.lookup(:object_index, "o") == [{"o", "1"}]
    assert :ets.lookup(:dag_nodes, "1") == [{"1", %{subject: "s", predicate: "p", object: "o"}}]
    assert {:ok, [{"1", _, []}]} = DAGEngine.query({"s", "p", "o"})
  end

  test "shared predicate inserts stay queryable" do
    ids =
      Enum.map(1..50, fn i ->
        {:ok, id} = DAGEngine.store(%{subject: "s#{i}", predicate: "shared", object: "o#{i}"})
        id
      end)

    assert {:ok, hits} = DAGEngine.query({nil, "shared", nil})
    assert Enum.map(hits, &elem(&1, 0)) |> Enum.sort() == Enum.sort(ids)
  end
end
