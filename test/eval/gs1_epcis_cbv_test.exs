defmodule Kylix.Eval.Gs1EpcisCbvTest do
  use ExUnit.Case, async: false

  alias Kylix.Query.SparqlEngine
  alias Kylix.Test.App
  alias Kylix.Test.Attester

  @fixture_path Path.expand("../../eval/gs1-epcis-cbv.json", __DIR__)
  @pack "https://id.gs1.org/01/08850001234025/21/CR-R-001"
  @commission "https://example.org/kylix/demo/evt/01-commission-roast"
  @ship "https://example.org/kylix/demo/evt/03-ship"

  setup do
    App.restart()
    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("gs1_eval_attester", public_key)
    facts = @fixture_path |> File.read!() |> Jason.decode!()
    record_facts(facts, attester, private_key)
    :ok
  end

  test "demo fixture triples pass the active ontology profiles" do
    facts = @fixture_path |> File.read!() |> Jason.decode!()

    Enum.each(facts, fn fact ->
      assert :ok = Kylix.Ontology.validate_triple(fact["s"], fact["p"], fact["o"])
    end)
  end

  test "records the canonical EPCIS/CBV fixture through add_transaction" do
    facts = @fixture_path |> File.read!() |> Jason.decode!()
    assert length(facts) == 43

    assert {:ok, results} =
             SparqlEngine.execute("SELECT ?s ?p ?o WHERE { ?s ?p ?o . }")

    assert length(results) == 43
  end

  test "answers an epcis:bizStep question" do
    query = """
    SELECT ?step
    WHERE { "#{@commission}" epcis:bizStep ?step . }
    """

    assert {:ok, [%{"step" => "cbv:BizStep-commissioning"}]} = SparqlEngine.execute(query)
  end

  test "answers a shipping event question" do
    query = """
    SELECT ?event
    WHERE { ?event epcis:bizStep cbv:BizStep-shipping . }
    """

    assert {:ok, [%{"event" => @ship}]} = SparqlEngine.execute(query)
  end

  test "answers a pack disposition question" do
    query = """
    SELECT ?disposition
    WHERE { "https://example.org/kylix/demo/evt/05-retail-sell" epcis:disposition ?disposition . }
    """

    assert {:ok, [%{"disposition" => "cbv:Disp-retail_sold"}]} = SparqlEngine.execute(query)
  end

  test "finds events that list the traced pack" do
    query = """
    SELECT ?event
    WHERE { ?event epcis:epcList "#{@pack}" . }
    """

    assert {:ok, rows} = SparqlEngine.execute(query)
    events = Enum.map(rows, & &1["event"])
    assert @commission in events
    assert @ship in events
  end

  defp record_facts(facts, validator_id, private_key) do
    Enum.each(facts, fn fact ->
      signature =
        Attester.signature(fact["s"], fact["p"], fact["o"], validator_id, private_key)

      assert {:ok, _tx_id} =
               Kylix.add_transaction(fact["s"], fact["p"], fact["o"], validator_id, signature)
    end)
  end
end
