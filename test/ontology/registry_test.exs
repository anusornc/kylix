defmodule Kylix.Ontology.RegistryTest do
  use ExUnit.Case, async: false

  alias Kylix.Ontology

  setup do
    original = Application.get_env(:kylix, :ontology_profiles)
    on_exit(fn -> Application.put_env(:kylix, :ontology_profiles, original) end)
    :ok
  end

  test "all built-in profiles are on by default" do
    Application.delete_env(:kylix, :ontology_profiles)
    assert Ontology.active_profiles() == [:prov_o, :epcis_cbv, :gs1_web]
  end

  test "PROV-O errors stay :invalid_provenance_relationship" do
    assert {:error, :invalid_provenance_relationship} =
             Ontology.validate_triple("activity:plot", "prov:wasGeneratedBy", "entity:fig1")
  end

  test "EPCIS errors use :invalid_epcis_relationship" do
    assert {:error, :invalid_epcis_relationship} =
             Ontology.validate_triple("evt:1", "epcis:bizStep", "harvesting")
  end

  test "a disabled EPCIS profile accepts a non-CBV bizStep" do
    Application.put_env(:kylix, :ontology_profiles, [:prov_o])

    assert :ok = Ontology.validate_triple("evt:1", "epcis:bizStep", "harvesting")
  end

  test "unknown profile names are ignored" do
    Application.put_env(:kylix, :ontology_profiles, [:prov_o, :not_a_profile])
    assert Ontology.active_profiles() == [:prov_o]
  end

  test "a non-list profile config falls back to every built-in profile" do
    Application.put_env(:kylix, :ontology_profiles, :prov_o)
    assert Ontology.active_profiles() == [:prov_o, :epcis_cbv, :gs1_web]
  end
end
