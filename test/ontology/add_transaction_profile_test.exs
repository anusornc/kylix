defmodule Kylix.Ontology.AddTransactionProfileTest do
  use ExUnit.Case

  alias Kylix.Test.App
  alias Kylix.Test.Attester

  setup do
    App.restart()

    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("ontology_attester", public_key)

    {:ok, private_key: private_key, attester: attester}
  end

  test "records a valid EPCIS bizStep triple", %{private_key: private_key, attester: attester} do
    signature =
      Attester.signature(
        "https://example.org/kylix/chiang-rai/evt/03-commission-roast",
        "epcis:bizStep",
        "cbv:BizStep-commissioning",
        attester,
        private_key
      )

    assert {:ok, _tx} =
             Kylix.add_transaction(
               "https://example.org/kylix/chiang-rai/evt/03-commission-roast",
               "epcis:bizStep",
               "cbv:BizStep-commissioning",
               attester,
               signature
             )
  end

  test "rejects an invalid CBV bizStep at add_transaction", %{
    private_key: private_key,
    attester: attester
  } do
    signature =
      Attester.signature("evt:bad", "epcis:bizStep", "harvesting", attester, private_key)

    assert {:error, :invalid_epcis_relationship} =
             Kylix.add_transaction("evt:bad", "epcis:bizStep", "harvesting", attester, signature)
  end

  test "keeps the PROV-O error atom for a bad wasGeneratedBy triple", %{
    private_key: private_key,
    attester: attester
  } do
    signature =
      Attester.signature(
        "activity:process1",
        "prov:wasGeneratedBy",
        "entity:document1",
        attester,
        private_key
      )

    assert {:error, :invalid_provenance_relationship} =
             Kylix.add_transaction(
               "activity:process1",
               "prov:wasGeneratedBy",
               "entity:document1",
               attester,
               signature
             )
  end
end
