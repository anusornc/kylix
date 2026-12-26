defmodule Kylix.Eval.PersistNotPublicTest do
  use ExUnit.Case

  alias Kylix.Query.SparqlEngine

  alias Kylix.Eval.Fig1
  alias Kylix.Eval.Suite
  alias Kylix.Test.App
  alias Kylix.Test.Attester

  setup do
    App.restart()
  end

  test "accept counter is not a production reset" do
    refute function_exported?(Kylix.BlockchainServer, :reset_tx_count, 1)
    refute function_exported?(Kylix.BlockchainServer, :get_tx_count, 0)
  end

  test "in-memory persist is not cleared through a named storage process" do
    refute function_exported?(Kylix.Storage.DAGEngine, :clear_all, 0)
  end

  test "the facade has no public {s,p,o} query" do
    refute function_exported?(Kylix, :query, 1)
  end

  test "accept's process has no public {s,p,o} query" do
    refute function_exported?(Kylix.BlockchainServer, :query, 1)
  end

  test "accept's process has no receive_transaction door" do
    assert Code.ensure_loaded?(Kylix.BlockchainServer)
    refute function_exported?(Kylix.BlockchainServer, :receive_transaction, 1)
  end

  test "Coordinator is not a caller-facing name" do
    refute Code.ensure_loaded?(Kylix.Storage.Coordinator)
  end

  test "the facade has no public persist function" do
    refute function_exported?(Kylix, :persist, 0)
    refute function_exported?(Kylix, :persist, 1)
  end

  test "disk adapter has no get_node peek" do
    assert Code.ensure_loaded?(Kylix.Storage.PersistentDAGEngine)
    refute function_exported?(Kylix.Storage.PersistentDAGEngine, :get_node, 1)
  end

  test "disk adapter has no get_all_nodes peek" do
    assert Code.ensure_loaded?(Kylix.Storage.PersistentDAGEngine)
    refute function_exported?(Kylix.Storage.PersistentDAGEngine, :get_all_nodes, 0)
  end

  test "memory adapter has no get_node peek" do
    assert Code.ensure_loaded?(Kylix.Storage.DAGEngine)
    refute function_exported?(Kylix.Storage.DAGEngine, :get_node, 1)
  end

  test "memory adapter has no get_all_nodes peek" do
    assert Code.ensure_loaded?(Kylix.Storage.DAGEngine)
    refute function_exported?(Kylix.Storage.DAGEngine, :get_all_nodes, 0)
  end

  test "persist seam has no add_node or add_edge mutate" do
    assert Code.ensure_loaded?(Kylix.Storage)
    refute_mutate_exports(Kylix.Storage)
  end

  test "memory adapter has no add_node or add_edge mutate" do
    assert Code.ensure_loaded?(Kylix.Storage.DAGEngine)
    refute_mutate_exports(Kylix.Storage.DAGEngine)
  end

  test "disk adapter has no add_node or add_edge mutate" do
    assert Code.ensure_loaded?(Kylix.Storage.PersistentDAGEngine)
    refute_mutate_exports(Kylix.Storage.PersistentDAGEngine)
  end

  test "disk adapter has no checkpoint" do
    assert Code.ensure_loaded?(Kylix.Storage.PersistentDAGEngine)
    refute function_exported?(Kylix.Storage.PersistentDAGEngine, :checkpoint, 1)
  end

  test "raw add_node call no longer succeeds on the memory adapter" do
    refute_raw_call(
      Kylix.Storage.DAGEngine,
      {:add_node, "chosen", %{subject: "s", predicate: "p", object: "o"}}
    )
  end

  test "raw add_edge call no longer succeeds on the memory adapter" do
    refute_raw_call(Kylix.Storage.DAGEngine, {:add_edge, "from", "to", "label"})
  end

  test "raw add_node call no longer succeeds on the disk adapter" do
    start_disk_adapter!()

    refute_raw_call(
      Kylix.Storage.PersistentDAGEngine,
      {:add_node, "chosen", %{subject: "s", predicate: "p", object: "o"}}
    )
  end

  test "raw add_edge call no longer succeeds on the disk adapter" do
    start_disk_adapter!()
    refute_raw_call(Kylix.Storage.PersistentDAGEngine, {:add_edge, "from", "to", "label"})
  end

  test "fig1 generated-by matches at execute/1 after isolating persist by restart", %{} do
    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("fig1_restart_attester", public_key)

    assert {:ok, 15} = Fig1.record(validator_id: attester, private_key: private_key)

    query = Suite.query("generated-by")
    expected = Suite.expected("generated-by")

    assert {:ok, results} = SparqlEngine.execute(query)
    assert results == expected
  end

  defp refute_mutate_exports(module) do
    for arity <- 0..5 do
      refute function_exported?(module, :add_node, arity)
      refute function_exported?(module, :add_edge, arity)
    end
  end

  defp start_disk_adapter! do
    tmp = Path.join(System.tmp_dir!(), "kylix-disk-mutate-#{System.unique_integer([:positive])}")
    File.mkdir_p!(tmp)

    on_exit(fn ->
      File.rm_rf!(tmp)
    end)

    start_supervised!({Kylix.Storage.PersistentDAGEngine, [db_path: tmp]})
  end

  defp refute_raw_call(server, message) do
    pid = GenServer.whereis(server)
    assert is_pid(pid)
    assert Process.alive?(pid)

    reason = catch_exit(GenServer.call(server, message))
    assert function_clause_exit?(reason)
  end

  defp function_clause_exit?({{:function_clause, _stack}, _call}), do: true
  defp function_clause_exit?({:function_clause, _stack}), do: true
  defp function_clause_exit?(_reason), do: false
end
