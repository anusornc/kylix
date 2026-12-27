defmodule Kylix.Ontology.EpcisCbv do
  @moduledoc """
  Light EPCIS 2.0 / CBV 2.0 shape checks on individual triples.

  Unknown predicates stay accepted. Checks apply only when the predicate is a
  recognised EPCIS or CBV term (compact CURIE or full IRI).
  """

  @behaviour Kylix.Ontology.Profile

  alias Kylix.Ontology.Cbv

  @event_types ~w(
    ObjectEvent AggregationEvent TransactionEvent TransformationEvent AssociationEvent
  )

  @actions ~w(ADD OBSERVE DELETE)

  @predicate_kinds %{
    "bizStep" => :biz_step,
    "disposition" => :disposition,
    "persistentDisposition" => :persistent_disposition,
    "action" => :action,
    "eventTime" => :event_time,
    "eventTimeZoneOffset" => :event_time_zone_offset,
    "bizTransactionType" => :biz_transaction_type,
    "sourceOrDestinationType" => :source_or_destination_type
  }

  @required_links ~w(
    epcList childEPCs parentID inputEPCList outputEPCList
    bizLocation readPoint bizTransactionList sourceList
    destinationList transformationID
  )

  @impl true
  def validate_triple(_s, p, o) do
    case canonical_predicate(p) do
      :type -> check_type(o)
      :biz_step -> check_member(Cbv.biz_step?(o))
      :disposition -> check_member(Cbv.disposition?(o))
      :persistent_disposition -> check_member(Cbv.disposition?(o))
      :action -> check_member(o in @actions)
      :event_time -> check_event_time(o)
      :event_time_zone_offset -> check_offset(o)
      :biz_transaction_type -> check_member(Cbv.biz_transaction_type?(o))
      :source_or_destination_type -> check_member(Cbv.source_dest_type?(o))
      :required_link -> check_present(o)
      _ -> :ok
    end
  end

  @doc "The five EPCIS 2.0 event type local names."
  @spec event_types() :: [String.t()]
  def event_types, do: @event_types

  defp check_type(o) do
    if event_type?(o) or not epcis_class?(o) do
      :ok
    else
      {:error, :invalid_epcis_relationship}
    end
  end

  defp check_member(true), do: :ok
  defp check_member(false), do: {:error, :invalid_epcis_relationship}

  defp check_present(o) when is_binary(o) do
    if String.trim(o) == "" do
      {:error, :invalid_epcis_relationship}
    else
      :ok
    end
  end

  defp check_event_time(o) do
    if Regex.match?(~r/\A\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})\z/, o) do
      :ok
    else
      {:error, :invalid_epcis_relationship}
    end
  end

  defp check_offset(o) do
    if Regex.match?(~r/\A[+-](?:0\d|1[0-3]):[0-5]\d\z|\A\+14:00\z|\A-14:00\z/, o) do
      :ok
    else
      {:error, :invalid_epcis_relationship}
    end
  end

  defp event_type?(o) do
    Enum.any?(@event_types, fn name ->
      o == "epcis:" <> name or o == "https://ref.gs1.org/epcis/" <> name
    end)
  end

  defp epcis_class?(o) do
    String.starts_with?(o, "epcis:") or String.starts_with?(o, "https://ref.gs1.org/epcis/")
  end

  defp canonical_predicate(p) do
    local = predicate_local(p)

    cond do
      local == "type" and rdf_type?(p) -> :type
      Map.has_key?(@predicate_kinds, local) -> Map.fetch!(@predicate_kinds, local)
      local in @required_links -> :required_link
      true -> :unknown
    end
  end

  defp predicate_local("epcis:" <> local), do: local
  defp predicate_local("https://ref.gs1.org/epcis/" <> local), do: local
  defp predicate_local("rdf:type"), do: "type"
  defp predicate_local("http://www.w3.org/1999/02/22-rdf-syntax-ns#type"), do: "type"
  defp predicate_local(_), do: nil

  defp rdf_type?("rdf:type"), do: true
  defp rdf_type?("http://www.w3.org/1999/02/22-rdf-syntax-ns#type"), do: true
  defp rdf_type?(_), do: false
end
