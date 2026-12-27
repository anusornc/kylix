defmodule Kylix.Eval.EpcisSuiteTest do
  use ExUnit.Case
  import ExUnit.CaptureIO

  alias Kylix.Eval.Epcis
  alias Kylix.Eval.EpcisRunner
  alias Kylix.Eval.EpcisSuite
  alias Kylix.Ontology.EpcisMapping
  alias Kylix.Query.SparqlEngine
  alias Kylix.Test.App
  alias Kylix.Test.Attester

  setup do
    App.restart()

    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("epcis_attester", public_key)

    {:ok, private_key: private_key, attester: attester}
  end

  test "loads the Chiang Rai fixture and answers the EPCIS queries", %{
    private_key: private_key,
    attester: attester
  } do
    assert {:ok, counts} = Epcis.record(validator_id: attester, private_key: private_key)
    assert counts.events == 14
    assert counts.master == 24

    for name <- EpcisSuite.names() do
      query = EpcisSuite.query(name)
      expected = EpcisSuite.expected(name)
      assert {:ok, results} = SparqlEngine.execute(query)
      assert results == expected
    end
  end

  test "invalid fixture events and triples are rejected", %{
    private_key: private_key,
    attester: attester
  } do
    invalid = Epcis.invalid()

    for event <- invalid["events"] do
      case EpcisMapping.to_triples(event) do
        {:error, :invalid_epcis_event} ->
          :ok

        {:ok, triples} ->
          assert Enum.any?(triples, fn {s, p, o} ->
                   match?({:error, _}, Kylix.Ontology.validate_triple(s, p, o))
                 end)
      end
    end

    for fact <- invalid["triples"] do
      signature =
        Attester.signature(fact["s"], fact["p"], fact["o"], attester, private_key)

      assert {:error, _reason} =
               Kylix.add_transaction(fact["s"], fact["p"], fact["o"], attester, signature)
    end
  end

  test "EpcisRunner diffs expected bindings", %{
    private_key: private_key,
    attester: attester
  } do
    parent = self()

    output =
      capture_io(fn ->
        send(parent, {:run, EpcisRunner.run(validator_id: attester, private_key: private_key)})
      end)

    assert_received {:run, {:ok, rows}}
    assert Enum.map(rows, & &1.name) == EpcisSuite.names()
    assert Enum.all?(rows, & &1.match?)
    assert output =~ "trace-item"
    assert output =~ "CR-R-001" or output =~ "cbv:BizStep-commissioning"
  end

  test "SPARQL accepts epcis, cbv, gs1, and rdf prefixes" do
    query = """
    SELECT ?event
    WHERE { ?event rdf:type epcis:ObjectEvent . }
    """

    assert {:ok, []} = SparqlEngine.execute(query)
  end

  test "SPARQL still rejects an unknown prefix" do
    query = """
    SELECT ?event
    WHERE { ?event foo:bar "x" . }
    """

    assert {:error, _reason} = SparqlEngine.execute(query)
  end
end
