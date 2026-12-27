defmodule Kylix.Ontology.ProvO do
  @moduledoc """
  PROV-O shape checks for `prov:wasGeneratedBy` and `prov:wasAttributedTo`.

  Other `prov:` predicates, and every non-`prov:` predicate, are accepted.
  """

  @behaviour Kylix.Ontology.Profile

  @impl true
  def validate_triple(s, p, o) do
    if String.starts_with?(p, "prov:") do
      check_prov(s, p, o)
    else
      :ok
    end
  end

  defp check_prov(s, "prov:wasGeneratedBy", o) do
    if String.starts_with?(s, "entity:") and String.starts_with?(o, "activity:") do
      :ok
    else
      {:error, :invalid_provenance_relationship}
    end
  end

  defp check_prov(s, "prov:wasAttributedTo", o) do
    if String.starts_with?(s, "entity:") and String.starts_with?(o, "agent:") do
      :ok
    else
      {:error, :invalid_provenance_relationship}
    end
  end

  defp check_prov(_s, _p, _o), do: :ok
end
