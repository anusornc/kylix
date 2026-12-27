defmodule Kylix.Ontology do
  @moduledoc """
  Runs the configured ontology profiles against a candidate triple.

  Profiles default to PROV-O, EPCIS/CBV, and the GS1 Web Vocabulary. Each
  profile ignores predicates it does not own, so unknown predicates stay
  accepted.
  """

  @default_profiles [:prov_o, :epcis_cbv, :gs1_web]

  @profile_modules %{
    prov_o: Kylix.Ontology.ProvO,
    epcis_cbv: Kylix.Ontology.EpcisCbv,
    gs1_web: Kylix.Ontology.Gs1Web
  }

  @doc "Validate `s p o` with every active ontology profile."
  @spec validate_triple(String.t(), String.t(), String.t()) :: :ok | {:error, atom()}
  def validate_triple(s, p, o) do
    Enum.reduce_while(active_modules(), :ok, fn module, :ok ->
      case module.validate_triple(s, p, o) do
        :ok -> {:cont, :ok}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  @doc "Configured profile names, defaulting to every built-in profile."
  @spec active_profiles() :: [atom()]
  def active_profiles do
    case Application.get_env(:kylix, :ontology_profiles, @default_profiles) do
      profiles when is_list(profiles) ->
        Enum.filter(profiles, &Map.has_key?(@profile_modules, &1))

      _ ->
        @default_profiles
    end
  end

  defp active_modules do
    Enum.map(active_profiles(), &Map.fetch!(@profile_modules, &1))
  end
end
