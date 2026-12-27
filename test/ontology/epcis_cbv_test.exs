defmodule Kylix.Ontology.EpcisCbvTest do
  use ExUnit.Case, async: true

  alias Kylix.Ontology.Cbv
  alias Kylix.Ontology.EpcisCbv

  test "accepts CBV 2.0 bizStep values in compact, web, and URN forms" do
    assert :ok =
             EpcisCbv.validate_triple("evt:1", "epcis:bizStep", "cbv:BizStep-commissioning")

    assert :ok =
             EpcisCbv.validate_triple(
               "evt:1",
               "https://ref.gs1.org/epcis/bizStep",
               "https://ref.gs1.org/cbv/BizStep-shipping"
             )

    assert :ok =
             EpcisCbv.validate_triple(
               "evt:1",
               "epcis:bizStep",
               "urn:epcglobal:cbv:bizstep:receiving"
             )
  end

  test "rejects a bizStep that is not on the CBV 2.0 list" do
    assert {:error, :invalid_epcis_relationship} =
             EpcisCbv.validate_triple("evt:1", "epcis:bizStep", "harvesting")
  end

  test "accepts CBV 2.0 disposition values and rejects unknown ones" do
    assert :ok =
             EpcisCbv.validate_triple("evt:1", "epcis:disposition", "cbv:Disp-in_transit")

    assert {:error, :invalid_epcis_relationship} =
             EpcisCbv.validate_triple("evt:1", "epcis:disposition", "cbv:Disp-quarantined")
  end

  test "accepts the five EPCIS 2.0 event types" do
    for type <- EpcisCbv.event_types() do
      assert :ok = EpcisCbv.validate_triple("evt:1", "rdf:type", "epcis:" <> type)
    end
  end

  test "rejects an unknown EPCIS class on rdf:type" do
    assert {:error, :invalid_epcis_relationship} =
             EpcisCbv.validate_triple("evt:1", "rdf:type", "epcis:SensorEvent")
  end

  test "rdf:type of a non-EPCIS class stays accepted" do
    assert :ok =
             EpcisCbv.validate_triple(
               "https://id.gs1.org/01/08850001234025",
               "rdf:type",
               "gs1:Product"
             )
  end

  test "accepts EPCIS action values and rejects others" do
    assert :ok = EpcisCbv.validate_triple("evt:1", "epcis:action", "ADD")
    assert :ok = EpcisCbv.validate_triple("evt:1", "epcis:action", "OBSERVE")
    assert :ok = EpcisCbv.validate_triple("evt:1", "epcis:action", "DELETE")

    assert {:error, :invalid_epcis_relationship} =
             EpcisCbv.validate_triple("evt:1", "epcis:action", "UPDATE")
  end

  test "accepts shaped eventTime and eventTimeZoneOffset values" do
    assert :ok =
             EpcisCbv.validate_triple("evt:1", "epcis:eventTime", "2026-01-12T02:00:00Z")

    assert :ok =
             EpcisCbv.validate_triple("evt:1", "epcis:eventTimeZoneOffset", "+07:00")

    assert {:error, :invalid_epcis_relationship} =
             EpcisCbv.validate_triple("evt:1", "epcis:eventTime", "yesterday")

    assert {:error, :invalid_epcis_relationship} =
             EpcisCbv.validate_triple("evt:1", "epcis:eventTimeZoneOffset", "ICT")
  end

  test "rejects impossible eventTime and eventTimeZoneOffset values" do
    assert {:error, :invalid_epcis_relationship} =
             EpcisCbv.validate_triple("evt:1", "epcis:eventTime", "2026-99-99T99:99:99+99:99")

    assert {:error, :invalid_epcis_relationship} =
             EpcisCbv.validate_triple("evt:1", "epcis:eventTime", "2026-02-30T00:00:00Z")

    assert {:error, :invalid_epcis_relationship} =
             EpcisCbv.validate_triple("evt:1", "epcis:eventTimeZoneOffset", "+99:99")
  end

  test "accepts CBV business transaction and source/destination types" do
    assert :ok =
             EpcisCbv.validate_triple("desadv:1", "epcis:bizTransactionType", "cbv:BTT-desadv")

    assert :ok =
             EpcisCbv.validate_triple(
               "https://id.gs1.org/414/8850001234032",
               "epcis:sourceOrDestinationType",
               "cbv:SDT-location"
             )

    assert {:error, :invalid_epcis_relationship} =
             EpcisCbv.validate_triple("desadv:1", "epcis:bizTransactionType", "invoice")
  end

  test "required links must be present-shaped" do
    assert :ok =
             EpcisCbv.validate_triple(
               "evt:1",
               "epcis:epcList",
               "https://id.gs1.org/01/08850001234025/21/CR-R-001"
             )

    assert {:error, :invalid_epcis_relationship} =
             EpcisCbv.validate_triple("evt:1", "epcis:parentID", "   ")
  end

  test "unknown predicates stay accepted" do
    assert :ok = EpcisCbv.validate_triple("evt:1", "example:note", "anything")
    assert :ok = EpcisCbv.validate_triple("subject1", "predicate1", "object1")
  end

  test "CBV lists match the EPCIS 2.0 JSON-LD context sizes" do
    assert length(Cbv.biz_steps()) == 41
    assert length(Cbv.dispositions()) == 33
    assert length(Cbv.biz_transaction_types()) == 13
    assert Cbv.source_dest_types() == ["location", "owning_party", "possessing_party"]
  end
end
