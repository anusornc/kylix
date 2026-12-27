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
  identifier or quantity list on TransformationEvent.

  TransformationEvent `inputQuantityList` and `outputQuantityList` follow the
  same compact-CURIE style as the other #188 lists. Each QuantityElement
  becomes `{eventID} epcis:inputQuantityList|outputQuantityList {epcClass}`.
  Optional `quantity` and `uom` hang off that class identifier, matching how
  `bizTransactionType` hangs off a transaction id:

  * `{epcClass} epcis:quantity {decimal}`
  * `{epcClass} epcis:uom {code}`

  Quantity lists are never dropped. A missing `epcClass`, a non-object
  element, or a non-binary identifier returns `{:error, :invalid_epcis_event}`.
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
         :ok <- check_type_fields(type, event),
         {:ok, triples} <- build_triples(event_id, type, event_time, offset, event) do
      {:ok, Enum.reverse(triples)}
    end
  end

  def to_triples(_), do: {:error, :invalid_epcis_event}

  defp build_triples(event_id, type, event_time, offset, event) do
    triples = [
      {event_id, "epcis:eventTimeZoneOffset", offset},
      {event_id, "epcis:eventTime", event_time},
      {event_id, "rdf:type", "epcis:" <> type}
    ]

    with {:ok, triples} <- add_optional(triples, event_id, event, "action", "epcis:action"),
         {:ok, triples} <- add_biz_step(triples, event_id, event),
         {:ok, triples} <-
           add_disposition(triples, event_id, event, "disposition", "epcis:disposition"),
         {:ok, triples} <-
           add_disposition(
             triples,
             event_id,
             event,
             "persistentDisposition",
             "epcis:persistentDisposition"
           ),
         {:ok, triples} <- add_optional(triples, event_id, event, "readPoint", "epcis:readPoint"),
         {:ok, triples} <-
           add_optional(triples, event_id, event, "bizLocation", "epcis:bizLocation"),
         {:ok, triples} <- add_optional(triples, event_id, event, "parentID", "epcis:parentID"),
         {:ok, triples} <-
           add_optional(triples, event_id, event, "transformationID", "epcis:transformationID"),
         {:ok, triples} <- add_list(triples, event_id, event, "epcList", "epcis:epcList"),
         {:ok, triples} <- add_list(triples, event_id, event, "childEPCs", "epcis:childEPCs"),
         {:ok, triples} <-
           add_list(triples, event_id, event, "inputEPCList", "epcis:inputEPCList"),
         {:ok, triples} <-
           add_list(triples, event_id, event, "outputEPCList", "epcis:outputEPCList"),
         {:ok, triples} <-
           add_quantity_list(
             triples,
             event_id,
             event,
             "inputQuantityList",
             "epcis:inputQuantityList"
           ),
         {:ok, triples} <-
           add_quantity_list(
             triples,
             event_id,
             event,
             "outputQuantityList",
             "epcis:outputQuantityList"
           ),
         {:ok, triples} <- add_biz_transactions(triples, event_id, event),
         {:ok, triples} <-
           add_sources(triples, event_id, event, "sourceList", "epcis:sourceList") do
      add_sources(triples, event_id, event, "destinationList", "epcis:destinationList")
    end
  end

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

  defp add_optional(triples, event_id, event, key, predicate) do
    case Map.fetch(event, key) do
      :error ->
        {:ok, triples}

      {:ok, value} when is_binary(value) and value != "" ->
        {:ok, [{event_id, predicate, value} | triples]}

      {:ok, ""} ->
        {:ok, triples}

      {:ok, _value} ->
        {:error, :invalid_epcis_event}
    end
  end

  defp add_biz_step(triples, event_id, event) do
    case Map.fetch(event, "bizStep") do
      :error ->
        {:ok, triples}

      {:ok, value} when is_binary(value) and value != "" ->
        {:ok, [{event_id, "epcis:bizStep", Cbv.biz_step_curie(value)} | triples]}

      {:ok, ""} ->
        {:ok, triples}

      {:ok, _value} ->
        {:error, :invalid_epcis_event}
    end
  end

  defp add_disposition(triples, event_id, event, key, predicate) do
    case Map.fetch(event, key) do
      :error ->
        {:ok, triples}

      {:ok, value} when is_binary(value) and value != "" ->
        {:ok, [{event_id, predicate, Cbv.disposition_curie(value)} | triples]}

      {:ok, ""} ->
        {:ok, triples}

      {:ok, list} when is_list(list) ->
        prepend_disposition_list(triples, event_id, predicate, list)

      {:ok, _value} ->
        {:error, :invalid_epcis_event}
    end
  end

  defp prepend_disposition_list(triples, event_id, predicate, list) do
    Enum.reduce_while(list, {:ok, triples}, fn
      value, {:ok, acc} when is_binary(value) and value != "" ->
        {:cont, {:ok, [{event_id, predicate, Cbv.disposition_curie(value)} | acc]}}

      _value, _acc ->
        {:halt, {:error, :invalid_epcis_event}}
    end)
  end

  defp add_list(triples, event_id, event, key, predicate) do
    case Map.fetch(event, key) do
      :error ->
        {:ok, triples}

      {:ok, list} when is_list(list) ->
        prepend_binary_list(triples, event_id, predicate, list)

      {:ok, _value} ->
        {:error, :invalid_epcis_event}
    end
  end

  defp prepend_binary_list(triples, event_id, predicate, list) do
    Enum.reduce_while(list, {:ok, triples}, fn
      value, {:ok, acc} when is_binary(value) and value != "" ->
        {:cont, {:ok, [{event_id, predicate, value} | acc]}}

      _value, _acc ->
        {:halt, {:error, :invalid_epcis_event}}
    end)
  end

  defp add_quantity_list(triples, event_id, event, key, predicate) do
    case Map.fetch(event, key) do
      :error ->
        {:ok, triples}

      {:ok, list} when is_list(list) ->
        Enum.reduce_while(list, {:ok, triples}, fn entry, {:ok, acc} ->
          case prepend_quantity(acc, event_id, predicate, entry) do
            {:ok, next} -> {:cont, {:ok, next}}
            error -> {:halt, error}
          end
        end)

      {:ok, _value} ->
        {:error, :invalid_epcis_event}
    end
  end

  defp prepend_quantity(triples, event_id, predicate, %{"epcClass" => class} = entry)
       when is_binary(class) and class != "" do
    triples = [{event_id, predicate, class} | triples]

    with {:ok, triples} <- prepend_quantity_value(triples, class, Map.get(entry, "quantity")) do
      prepend_uom(triples, class, Map.get(entry, "uom"))
    end
  end

  defp prepend_quantity(_triples, _event_id, _predicate, _entry) do
    {:error, :invalid_epcis_event}
  end

  defp prepend_quantity_value(triples, _class, nil), do: {:ok, triples}

  defp prepend_quantity_value(triples, class, quantity) when is_integer(quantity) do
    {:ok, [{class, "epcis:quantity", Integer.to_string(quantity)} | triples]}
  end

  defp prepend_quantity_value(triples, class, quantity) when is_float(quantity) do
    {:ok, [{class, "epcis:quantity", Float.to_string(quantity)} | triples]}
  end

  defp prepend_quantity_value(triples, class, quantity)
       when is_binary(quantity) and quantity != "" do
    {:ok, [{class, "epcis:quantity", quantity} | triples]}
  end

  defp prepend_quantity_value(_triples, _class, _quantity), do: {:error, :invalid_epcis_event}

  defp prepend_uom(triples, _class, nil), do: {:ok, triples}

  defp prepend_uom(triples, class, uom) when is_binary(uom) and uom != "" do
    {:ok, [{class, "epcis:uom", uom} | triples]}
  end

  defp prepend_uom(_triples, _class, _uom), do: {:error, :invalid_epcis_event}

  defp add_biz_transactions(triples, event_id, event) do
    case Map.fetch(event, "bizTransactionList") do
      :error ->
        {:ok, triples}

      {:ok, list} when is_list(list) ->
        Enum.reduce_while(list, {:ok, triples}, fn entry, {:ok, acc} ->
          case prepend_biz_transaction(acc, event_id, entry) do
            {:ok, next} -> {:cont, {:ok, next}}
            error -> {:halt, error}
          end
        end)

      {:ok, _value} ->
        {:error, :invalid_epcis_event}
    end
  end

  defp prepend_biz_transaction(triples, event_id, %{"bizTransaction" => id} = tx)
       when is_binary(id) and id != "" do
    triples = [{event_id, "epcis:bizTransactionList", id} | triples]

    case Map.get(tx, "type") do
      type when is_binary(type) and type != "" ->
        {:ok, [{id, "epcis:bizTransactionType", Cbv.biz_transaction_type_curie(type)} | triples]}

      nil ->
        {:ok, triples}

      "" ->
        {:ok, triples}

      _type ->
        {:error, :invalid_epcis_event}
    end
  end

  defp prepend_biz_transaction(triples, event_id, id) when is_binary(id) and id != "" do
    {:ok, [{event_id, "epcis:bizTransactionList", id} | triples]}
  end

  defp prepend_biz_transaction(_triples, _event_id, _entry), do: {:error, :invalid_epcis_event}

  defp add_sources(triples, event_id, event, key, predicate) do
    case Map.fetch(event, key) do
      :error ->
        {:ok, triples}

      {:ok, list} when is_list(list) ->
        Enum.reduce_while(list, {:ok, triples}, fn entry, {:ok, acc} ->
          case prepend_source(acc, event_id, predicate, entry) do
            {:ok, next} -> {:cont, {:ok, next}}
            error -> {:halt, error}
          end
        end)

      {:ok, _value} ->
        {:error, :invalid_epcis_event}
    end
  end

  defp prepend_source(triples, event_id, predicate, %{"source" => id} = entry)
       when is_binary(id) and id != "" do
    prepend_source_or_dest(triples, event_id, predicate, id, Map.get(entry, "type"))
  end

  defp prepend_source(triples, event_id, predicate, %{"destination" => id} = entry)
       when is_binary(id) and id != "" do
    prepend_source_or_dest(triples, event_id, predicate, id, Map.get(entry, "type"))
  end

  defp prepend_source(_triples, _event_id, _predicate, _entry) do
    {:error, :invalid_epcis_event}
  end

  defp prepend_source_or_dest(triples, event_id, predicate, id, type) do
    triples = [{event_id, predicate, id} | triples]

    cond do
      is_binary(type) and type != "" ->
        {:ok, [{id, "epcis:sourceOrDestinationType", Cbv.source_dest_type_curie(type)} | triples]}

      type in [nil, ""] ->
        {:ok, triples}

      true ->
        {:error, :invalid_epcis_event}
    end
  end
end
