defmodule Kylix.Ontology.EpcisMapping do
  @moduledoc """
  Maps a simplified EPCIS 2.0 event map onto Kylix triples.

  Compact CURIEs follow the EPCIS 2.0 JSON-LD context:
  `epcis:` → `https://ref.gs1.org/epcis/`, `cbv:` → `https://ref.gs1.org/cbv/`.
  Event identifiers and GS1 Digital Link URIs are stored as plain strings.
  Short CBV names (`commissioning`, `active`) expand to `cbv:BizStep-*` and
  `cbv:Disp-*`.

  Required fields checked here are event-shaped: `type`, `eventID`,
  `eventTime`, and `eventTimeZoneOffset` on every event; `action` on
  ObjectEvent, AggregationEvent, TransactionEvent, and AssociationEvent;
  `parentID` on AggregationEvent and AssociationEvent; a non-empty
  `bizTransactionList` on TransactionEvent; and at least one input or output
  identifier list on TransformationEvent.
  """

  alias Kylix.Ontology.Cbv
  alias Kylix.Ontology.EpcisCbv

  @event_types EpcisCbv.event_types()

  @typedoc "One `{subject, predicate, object}` string triple."
  @type triple :: {String.t(), String.t(), String.t()}

  @doc """
  Convert one event map to triples.

  Returns `{:ok, triples}` or `{:error, reason}` when required fields are
  missing or the event type is not an EPCIS 2.0 event class.
  """
  @spec to_triples(map()) :: {:ok, [triple()]} | {:error, atom()}
  def to_triples(event) when is_map(event) do
    with {:ok, type} <- fetch_type(event),
         {:ok, event_id} <- fetch_required(event, "eventID"),
         {:ok, event_time} <- fetch_required(event, "eventTime"),
         {:ok, offset} <- fetch_required(event, "eventTimeZoneOffset"),
         :ok <- check_type_fields(type, event) do
      triples =
        [
          {event_id, "rdf:type", "epcis:" <> type},
          {event_id, "epcis:eventTime", event_time},
          {event_id, "epcis:eventTimeZoneOffset", offset}
        ]
        |> add_optional(event_id, event, "action", "epcis:action")
        |> add_biz_step(event_id, event)
        |> add_disposition(event_id, event, "disposition", "epcis:disposition")
        |> add_disposition(
          event_id,
          event,
          "persistentDisposition",
          "epcis:persistentDisposition"
        )
        |> add_optional(event_id, event, "readPoint", "epcis:readPoint")
        |> add_optional(event_id, event, "bizLocation", "epcis:bizLocation")
        |> add_optional(event_id, event, "parentID", "epcis:parentID")
        |> add_optional(event_id, event, "transformationID", "epcis:transformationID")
        |> add_list(event_id, event, "epcList", "epcis:epcList")
        |> add_list(event_id, event, "childEPCs", "epcis:childEPCs")
        |> add_list(event_id, event, "inputEPCList", "epcis:inputEPCList")
        |> add_list(event_id, event, "outputEPCList", "epcis:outputEPCList")
        |> add_biz_transactions(event_id, event)
        |> add_sources(event_id, event, "sourceList", "epcis:sourceList")
        |> add_sources(event_id, event, "destinationList", "epcis:destinationList")

      {:ok, triples}
    end
  end

  def to_triples(_), do: {:error, :invalid_epcis_event}

  defp fetch_type(event) do
    case Map.get(event, "type") do
      type when type in @event_types -> {:ok, type}
      _ -> {:error, :invalid_epcis_event}
    end
  end

  defp fetch_required(event, key) do
    case Map.get(event, key) do
      value when is_binary(value) and value != "" -> {:ok, value}
      _ -> {:error, :invalid_epcis_event}
    end
  end

  defp check_type_fields("TransformationEvent", event) do
    if transformation_ids?(event) do
      :ok
    else
      {:error, :invalid_epcis_event}
    end
  end

  defp check_type_fields(type, event) do
    with :ok <- require_action(event) do
      check_specific_fields(type, event)
    end
  end

  defp transformation_ids?(event) do
    list_present?(event, "inputEPCList") or list_present?(event, "outputEPCList") or
      list_present?(event, "inputQuantityList") or list_present?(event, "outputQuantityList")
  end

  defp check_specific_fields("AggregationEvent", event), do: require_field(event, "parentID")
  defp check_specific_fields("AssociationEvent", event), do: require_field(event, "parentID")

  defp check_specific_fields("TransactionEvent", event) do
    if list_present?(event, "bizTransactionList") do
      :ok
    else
      {:error, :invalid_epcis_event}
    end
  end

  defp check_specific_fields(_type, _event), do: :ok

  defp require_action(event) do
    case Map.get(event, "action") do
      action when action in ~w(ADD OBSERVE DELETE) -> :ok
      _ -> {:error, :invalid_epcis_event}
    end
  end

  defp require_field(event, key) do
    case fetch_required(event, key) do
      {:ok, _} -> :ok
      error -> error
    end
  end

  defp list_present?(event, key) do
    case Map.get(event, key) do
      list when is_list(list) and list != [] -> true
      _ -> false
    end
  end

  defp add_optional(triples, _id, event, key, predicate) do
    case Map.get(event, key) do
      value when is_binary(value) and value != "" ->
        triples ++ [{event_id(triples), predicate, value}]

      _ ->
        triples
    end
  end

  defp add_biz_step(triples, _id, event) do
    case Map.get(event, "bizStep") do
      value when is_binary(value) and value != "" ->
        triples ++ [{event_id(triples), "epcis:bizStep", Cbv.biz_step_curie(value)}]

      _ ->
        triples
    end
  end

  defp add_disposition(triples, _id, event, key, predicate) do
    case Map.get(event, key) do
      value when is_binary(value) and value != "" ->
        triples ++ [{event_id(triples), predicate, Cbv.disposition_curie(value)}]

      list when is_list(list) ->
        Enum.reduce(list, triples, fn value, acc ->
          acc ++ [{event_id(acc), predicate, Cbv.disposition_curie(value)}]
        end)

      _ ->
        triples
    end
  end

  defp add_list(triples, _id, event, key, predicate) do
    case Map.get(event, key) do
      list when is_list(list) ->
        Enum.reduce(list, triples, fn value, acc ->
          acc ++ [{event_id(acc), predicate, value}]
        end)

      _ ->
        triples
    end
  end

  defp add_biz_transactions(triples, _id, event) do
    case Map.get(event, "bizTransactionList") do
      list when is_list(list) ->
        Enum.reduce(list, triples, &append_biz_transaction(&2, &1))

      _ ->
        triples
    end
  end

  defp append_biz_transaction(triples, %{"bizTransaction" => id} = tx) when is_binary(id) do
    triples = triples ++ [{event_id(triples), "epcis:bizTransactionList", id}]

    case Map.get(tx, "type") do
      type when is_binary(type) and type != "" ->
        triples ++ [{id, "epcis:bizTransactionType", Cbv.biz_transaction_type_curie(type)}]

      _ ->
        triples
    end
  end

  defp append_biz_transaction(triples, id) when is_binary(id) do
    triples ++ [{event_id(triples), "epcis:bizTransactionList", id}]
  end

  defp append_biz_transaction(triples, _), do: triples

  defp add_sources(triples, _id, event, key, predicate) do
    case Map.get(event, key) do
      list when is_list(list) ->
        Enum.reduce(list, triples, fn entry, acc -> append_source(acc, predicate, entry) end)

      _ ->
        triples
    end
  end

  defp append_source(triples, predicate, %{"source" => id} = entry) when is_binary(id) do
    append_source_or_dest(triples, predicate, id, Map.get(entry, "type"))
  end

  defp append_source(triples, predicate, %{"destination" => id} = entry) when is_binary(id) do
    append_source_or_dest(triples, predicate, id, Map.get(entry, "type"))
  end

  defp append_source(triples, _predicate, _), do: triples

  defp append_source_or_dest(triples, predicate, id, type) do
    triples = triples ++ [{event_id(triples), predicate, id}]

    if is_binary(type) and type != "" do
      triples ++ [{id, "epcis:sourceOrDestinationType", Cbv.source_dest_type_curie(type)}]
    else
      triples
    end
  end

  defp event_id([{id, _, _} | _]), do: id
end
