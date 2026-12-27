defmodule Kylix.API.DashboardDataTest do
  use ExUnit.Case, async: false

  alias Kylix.API.DashboardData
  alias Kylix.Test.App
  alias Kylix.Test.Attester

  setup do
    App.restart()
    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("dashboard_attester", public_key)
    {:ok, %{attester: attester, private_key: private_key}}
  end

  test "stats reports an empty chain after restart" do
    payload = DashboardData.stats()

    assert payload.status == "success"
    assert payload.data.transaction_count == 0
    assert payload.data.validator_count >= 1
    assert payload.data.latest_transactions == []
    assert "integration_validator" in payload.data.validators
  end

  test "graph is empty after restart" do
    payload = DashboardData.graph()

    assert payload.status == "success"
    assert payload.data.node_count == 0
    assert payload.data.edge_count == 0
    assert payload.data.nodes == []
    assert payload.data.edges == []
  end

  test "stats and graph include a stored PROV-O triple", %{
    attester: attester,
    private_key: private_key
  } do
    signature =
      Attester.signature(
        "entity:fig1",
        "prov:wasGeneratedBy",
        "activity:plot",
        attester,
        private_key
      )

    assert {:ok, tx_id} =
             Kylix.add_transaction(
               "entity:fig1",
               "prov:wasGeneratedBy",
               "activity:plot",
               attester,
               signature
             )

    stats = DashboardData.stats()
    assert stats.data.transaction_count == 1
    [latest] = stats.data.latest_transactions
    assert latest.id == tx_id
    assert latest.subject == "entity:fig1"
    assert latest.predicate == "prov:wasGeneratedBy"
    assert latest.object == "activity:plot"
    assert latest.validator == attester
    assert is_binary(latest.hash)
    assert is_binary(latest.timestamp)
    refute Map.has_key?(latest, :signature)

    graph = DashboardData.graph()
    assert graph.data.node_count == 2
    assert graph.data.edge_count == 1
    kinds = Map.new(graph.data.nodes, fn node -> {node.id, node.kind} end)
    assert kinds["entity:fig1"] == "entity"
    assert kinds["activity:plot"] == "activity"
    [edge] = graph.data.edges
    assert edge.source == "entity:fig1"
    assert edge.target == "activity:plot"
    assert edge.predicate == "prov:wasGeneratedBy"
  end

  test "graph classifies GS1 identifiers and CBV predicates", %{
    attester: attester,
    private_key: private_key
  } do
    record_triple(
      attester,
      private_key,
      "entity:lot-2017",
      "gs1:epc",
      "sgtin:0614141.107346.2017"
    )

    record_triple(
      attester,
      private_key,
      "activity:commission-lot",
      "cbv:bizStep",
      "urn:epcglobal:cbv:bizstep:commissioning"
    )

    record_triple(
      attester,
      private_key,
      "entity:case-0001",
      "gs1:epc",
      "sscc:0614141.0000000001"
    )

    record_triple(attester, private_key, "lgtin:0614141.012345.998877", "cbv:disp", "active")
    record_triple(attester, private_key, "sgln:0614141.00001.0", "cbv:disp", "active")
    record_triple(attester, private_key, "grai:0614141.00001.123", "cbv:disp", "active")
    record_triple(attester, private_key, "giai:0614141.asset1", "cbv:disp", "active")
    record_triple(attester, private_key, "gsin:0614141.000000001", "cbv:disp", "active")
    record_triple(attester, private_key, "agent:packer", "prov:actedOnBehalfOf", "agent:receiver")

    graph = DashboardData.graph()
    kinds = Map.new(graph.data.nodes, fn node -> {node.id, node.kind} end)

    assert kinds["sgtin:0614141.107346.2017"] == "gs1"
    assert kinds["sscc:0614141.0000000001"] == "gs1"
    assert kinds["entity:lot-2017"] == "entity"
    assert kinds["entity:case-0001"] == "entity"
    assert kinds["lgtin:0614141.012345.998877"] == "gs1"
    assert kinds["sgln:0614141.00001.0"] == "gs1"
    assert kinds["grai:0614141.00001.123"] == "gs1"
    assert kinds["giai:0614141.asset1"] == "gs1"
    assert kinds["gsin:0614141.000000001"] == "gs1"
    assert kinds["agent:packer"] == "agent"
    assert kinds["urn:epcglobal:cbv:bizstep:commissioning"] == "resource"

    predicates = Enum.map(graph.data.edges, & &1.predicate)
    assert "cbv:bizStep" in predicates
  end

  defp record_triple(attester, private_key, subject, predicate, object) do
    signature = Attester.signature(subject, predicate, object, attester, private_key)

    assert {:ok, _tx_id} =
             Kylix.add_transaction(subject, predicate, object, attester, signature)
  end
end
