defmodule Kylix.Ontology.EpcisMappingTest do
  use ExUnit.Case, async: true

  alias Kylix.Ontology.EpcisMapping

  @event %{
    "type" => "ObjectEvent",
    "eventID" => "https://example.org/kylix/chiang-rai/evt/03-commission-roast",
    "eventTime" => "2026-01-15T04:30:00Z",
    "eventTimeZoneOffset" => "+07:00",
    "action" => "ADD",
    "bizStep" => "commissioning",
    "disposition" => "active",
    "bizLocation" => "https://id.gs1.org/414/8850001234032",
    "epcList" => ["https://id.gs1.org/01/08850001234025/21/CR-R-001"]
  }

  test "maps an ObjectEvent onto documented EPCIS and CBV triples" do
    assert {:ok, triples} = EpcisMapping.to_triples(@event)

    assert {"https://example.org/kylix/chiang-rai/evt/03-commission-roast", "rdf:type",
            "epcis:ObjectEvent"} in triples

    assert {"https://example.org/kylix/chiang-rai/evt/03-commission-roast", "epcis:bizStep",
            "cbv:BizStep-commissioning"} in triples

    assert {"https://example.org/kylix/chiang-rai/evt/03-commission-roast", "epcis:disposition",
            "cbv:Disp-active"} in triples

    assert {"https://example.org/kylix/chiang-rai/evt/03-commission-roast", "epcis:epcList",
            "https://id.gs1.org/01/08850001234025/21/CR-R-001"} in triples
  end

  test "maps a TransformationEvent input and output lists" do
    event = %{
      "type" => "TransformationEvent",
      "eventID" => "https://example.org/kylix/chiang-rai/evt/02-roast",
      "eventTime" => "2026-01-15T04:00:00Z",
      "eventTimeZoneOffset" => "+07:00",
      "inputEPCList" => ["https://id.gs1.org/01/08850001234018/21/CR-G-001"],
      "outputEPCList" => ["https://id.gs1.org/01/08850001234025/21/CR-R-001"]
    }

    assert {:ok, triples} = EpcisMapping.to_triples(event)

    assert {"https://example.org/kylix/chiang-rai/evt/02-roast", "epcis:outputEPCList",
            "https://id.gs1.org/01/08850001234025/21/CR-R-001"} in triples
  end

  test "maps a TransactionEvent business transaction type" do
    event = %{
      "type" => "TransactionEvent",
      "eventID" => "https://example.org/kylix/chiang-rai/evt/05-desadv",
      "eventTime" => "2026-01-16T01:00:00Z",
      "eventTimeZoneOffset" => "+07:00",
      "action" => "ADD",
      "bizTransactionList" => [
        %{
          "bizTransaction" => "https://example.org/kylix/chiang-rai/desadv/2026-01-16",
          "type" => "desadv"
        }
      ]
    }

    assert {:ok, triples} = EpcisMapping.to_triples(event)

    assert {"https://example.org/kylix/chiang-rai/desadv/2026-01-16", "epcis:bizTransactionType",
            "cbv:BTT-desadv"} in triples
  end

  test "rejects an unknown event type" do
    event = Map.put(@event, "type", "SensorEvent")
    assert {:error, :invalid_epcis_event} = EpcisMapping.to_triples(event)
  end

  test "rejects an ObjectEvent without action" do
    event = Map.delete(@event, "action")
    assert {:error, :invalid_epcis_event} = EpcisMapping.to_triples(event)
  end

  test "rejects a TransformationEvent with no inputs or outputs" do
    event = %{
      "type" => "TransformationEvent",
      "eventID" => "https://example.org/kylix/chiang-rai/evt/bad-empty-transform",
      "eventTime" => "2026-01-15T04:00:00Z",
      "eventTimeZoneOffset" => "+07:00"
    }

    assert {:error, :invalid_epcis_event} = EpcisMapping.to_triples(event)
  end

  test "rejects a non-map event" do
    assert {:error, :invalid_epcis_event} = EpcisMapping.to_triples("ObjectEvent")
  end

  test "rejects an AggregationEvent without parentID" do
    event = %{
      "type" => "AggregationEvent",
      "eventID" => "https://example.org/kylix/chiang-rai/evt/bad-agg",
      "eventTime" => "2026-01-15T06:00:00Z",
      "eventTimeZoneOffset" => "+07:00",
      "action" => "ADD"
    }

    assert {:error, :invalid_epcis_event} = EpcisMapping.to_triples(event)
  end

  test "maps AssociationEvent and source/destination lists" do
    event = %{
      "type" => "AssociationEvent",
      "eventID" => "https://example.org/kylix/chiang-rai/evt/11-associate-shelf",
      "eventTime" => "2026-01-17T05:00:00Z",
      "eventTimeZoneOffset" => "+07:00",
      "action" => "ADD",
      "parentID" => "https://id.gs1.org/414/8850001234056",
      "childEPCs" => ["https://id.gs1.org/01/08850001234025/21/CR-R-001"],
      "sourceList" => [
        %{"source" => "https://id.gs1.org/414/8850001234032", "type" => "location"}
      ]
    }

    assert {:ok, triples} = EpcisMapping.to_triples(event)

    assert {"https://example.org/kylix/chiang-rai/evt/11-associate-shelf", "rdf:type",
            "epcis:AssociationEvent"} in triples

    assert {"https://id.gs1.org/414/8850001234032", "epcis:sourceOrDestinationType",
            "cbv:SDT-location"} in triples
  end

  test "maps TransformationEvent quantity lists onto class identifiers" do
    event = %{
      "type" => "TransformationEvent",
      "eventID" => "https://example.org/kylix/chiang-rai/evt/02-roast-qty",
      "eventTime" => "2026-01-15T04:00:00Z",
      "eventTimeZoneOffset" => "+07:00",
      "inputQuantityList" => [
        %{
          "epcClass" => "https://id.gs1.org/01/08850001234018/10/CR-G-LOT",
          "quantity" => 20,
          "uom" => "KGM"
        }
      ],
      "outputQuantityList" => [
        %{
          "epcClass" => "https://id.gs1.org/01/08850001234025/10/CR-R-LOT",
          "quantity" => 18.5,
          "uom" => "KGM"
        }
      ]
    }

    assert {:ok, triples} = EpcisMapping.to_triples(event)

    assert {"https://example.org/kylix/chiang-rai/evt/02-roast-qty", "epcis:inputQuantityList",
            "https://id.gs1.org/01/08850001234018/10/CR-G-LOT"} in triples

    assert {"https://id.gs1.org/01/08850001234018/10/CR-G-LOT", "epcis:quantity", "20"} in triples

    assert {"https://id.gs1.org/01/08850001234018/10/CR-G-LOT", "epcis:uom", "KGM"} in triples

    assert {"https://example.org/kylix/chiang-rai/evt/02-roast-qty", "epcis:outputQuantityList",
            "https://id.gs1.org/01/08850001234025/10/CR-R-LOT"} in triples

    assert {"https://id.gs1.org/01/08850001234025/10/CR-R-LOT", "epcis:quantity", "18.5"} in triples
  end

  test "rejects a non-binary disposition list element" do
    event = Map.put(@event, "disposition", [123])
    assert {:error, :invalid_epcis_event} = EpcisMapping.to_triples(event)
  end

  test "rejects a non-binary epcList element" do
    event = Map.put(@event, "epcList", [123])
    assert {:error, :invalid_epcis_event} = EpcisMapping.to_triples(event)
  end

  test "rejects a malformed quantity list element" do
    event = %{
      "type" => "TransformationEvent",
      "eventID" => "https://example.org/kylix/chiang-rai/evt/bad-qty",
      "eventTime" => "2026-01-15T04:00:00Z",
      "eventTimeZoneOffset" => "+07:00",
      "inputQuantityList" => [%{"quantity" => 1}]
    }

    assert {:error, :invalid_epcis_event} = EpcisMapping.to_triples(event)
  end
end
