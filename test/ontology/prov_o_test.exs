defmodule Kylix.Ontology.ProvOTest do
  use ExUnit.Case, async: true

  alias Kylix.Ontology.ProvO

  test "accepts a well-shaped wasGeneratedBy triple" do
    assert :ok =
             ProvO.validate_triple("entity:fig1", "prov:wasGeneratedBy", "activity:plot")
  end

  test "rejects wasGeneratedBy when the subject is not an entity" do
    assert {:error, :invalid_provenance_relationship} =
             ProvO.validate_triple("activity:plot", "prov:wasGeneratedBy", "activity:plot")
  end

  test "rejects wasGeneratedBy when the object is not an activity" do
    assert {:error, :invalid_provenance_relationship} =
             ProvO.validate_triple("entity:fig1", "prov:wasGeneratedBy", "entity:fig1")
  end

  test "accepts a well-shaped wasAttributedTo triple" do
    assert :ok =
             ProvO.validate_triple("entity:fig1", "prov:wasAttributedTo", "agent:alice")
  end

  test "rejects wasAttributedTo when the object is not an agent" do
    assert {:error, :invalid_provenance_relationship} =
             ProvO.validate_triple("entity:fig1", "prov:wasAttributedTo", "activity:plot")
  end

  test "accepts other prov predicates and unknown predicates" do
    assert :ok = ProvO.validate_triple("activity:plot", "prov:used", "entity:model")
    assert :ok = ProvO.validate_triple("subject1", "predicate1", "object1")
  end
end
