defmodule Kylix.Ontology.Gs1Web do
  @moduledoc """
  Light GS1 Web Vocabulary shape checks for identifier properties.

  `gs1:gtin` must be 8, 12, 13, or 14 digits. `gs1:globalLocationNumber` must be
  13 digits. Other `gs1:` predicates stay accepted.
  """

  @behaviour Kylix.Ontology.Profile

  @impl true
  def validate_triple(_s, p, o) do
    case canonical_predicate(p) do
      :gtin -> check_digits(o, [8, 12, 13, 14])
      :global_location_number -> check_digits(o, [13])
      _ -> :ok
    end
  end

  defp check_digits(o, lengths) do
    if Regex.match?(~r/\A\d+\z/, o) and byte_size(o) in lengths do
      :ok
    else
      {:error, :invalid_gs1_relationship}
    end
  end

  defp canonical_predicate("gs1:gtin"), do: :gtin
  defp canonical_predicate("https://gs1.org/voc/gtin"), do: :gtin
  defp canonical_predicate("https://ref.gs1.org/voc/gtin"), do: :gtin
  defp canonical_predicate("gs1:globalLocationNumber"), do: :global_location_number

  defp canonical_predicate("https://gs1.org/voc/globalLocationNumber"),
    do: :global_location_number

  defp canonical_predicate("https://ref.gs1.org/voc/globalLocationNumber"),
    do: :global_location_number

  defp canonical_predicate(_), do: :unknown
end
