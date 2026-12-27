defmodule Kylix.Eval.Gs1EpcisCbvTest do
  use ExUnit.Case, async: false

  alias Kylix.Query.SparqlEngine
  alias Kylix.Test.App
  alias Kylix.Test.Attester

  @fixture_path Path.expand("../../eval/gs1-epcis-cbv.json", __DIR__)

  setup do
    App.restart()
    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("gs1_eval_attester", public_key)
    facts = @fixture_path |> File.read!() |> Jason.decode!()
    record_facts(facts, attester, private_key)
    :ok
  end

  test "records the GS1 EPCIS/CBV fixture" do
    facts = @fixture_path |> File.read!() |> Jason.decode!()
    assert length(facts) == 19

    assert {:ok, results} =
             SparqlEngine.execute("SELECT ?s ?p ?o WHERE { ?s ?p ?o . }")

    assert length(results) == 19
  end

  test "answers a quoted CBV bizStep question" do
    query = """
    SELECT ?step
    WHERE { "activity:commission-lot" "cbv:bizStep" ?step . }
    """

    assert {:ok, [%{"step" => "urn:epcglobal:cbv:bizstep:commissioning"}]} =
             SparqlEngine.execute(query)
  end

  test "answers a GS1 shipping event question" do
    query = """
    SELECT ?event
    WHERE { ?event "cbv:bizStep" "urn:epcglobal:cbv:bizstep:shipping" . }
    """

    assert {:ok, [%{"event" => "activity:ship-case"}]} = SparqlEngine.execute(query)
  end

  test "answers a GS1 case lineage question" do
    query = """
    SELECT ?item
    WHERE { "entity:case-0001" prov:wasDerivedFrom ?item . }
    """

    assert {:ok, [%{"item" => "entity:lot-2017"}]} = SparqlEngine.execute(query)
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
