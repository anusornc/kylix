defmodule Kylix.Ontology.Gs1WebTest do
  use ExUnit.Case, async: true

  alias Kylix.Ontology.Gs1Web

  test "accepts GTIN values of the GS1 lengths" do
    assert :ok = Gs1Web.validate_triple("p", "gs1:gtin", "08850001")
    assert :ok = Gs1Web.validate_triple("p", "gs1:gtin", "088500012340")
    assert :ok = Gs1Web.validate_triple("p", "gs1:gtin", "8850001234018")
    assert :ok = Gs1Web.validate_triple("p", "https://ref.gs1.org/voc/gtin", "08850001234025")
    assert :ok = Gs1Web.validate_triple("p", "https://gs1.org/voc/gtin", "08850001234025")
  end

  test "rejects a GTIN that is not 8, 12, 13, or 14 digits" do
    assert {:error, :invalid_gs1_relationship} =
             Gs1Web.validate_triple("p", "gs1:gtin", "not-a-gtin")

    assert {:error, :invalid_gs1_relationship} =
             Gs1Web.validate_triple("p", "gs1:gtin", "123")
  end

  test "accepts a 13-digit GLN and rejects other shapes" do
    assert :ok =
             Gs1Web.validate_triple("loc", "gs1:globalLocationNumber", "8850001234056")

    assert :ok =
             Gs1Web.validate_triple(
               "loc",
               "https://gs1.org/voc/globalLocationNumber",
               "8850001234056"
             )

    assert :ok =
             Gs1Web.validate_triple(
               "loc",
               "https://ref.gs1.org/voc/globalLocationNumber",
               "8850001234056"
             )

    assert {:error, :invalid_gs1_relationship} =
             Gs1Web.validate_triple("loc", "gs1:globalLocationNumber", "885000123405")
  end

  test "unknown gs1 predicates stay accepted" do
    assert :ok = Gs1Web.validate_triple("p", "gs1:productName", "Chiang Rai Assam tea")
  end
end
