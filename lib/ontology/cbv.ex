defmodule Kylix.Ontology.Cbv do
  @moduledoc """
  CBV 2.0 standard vocabulary code lists used by the EPCIS/CBV profile.

  Values are taken from GS1 Core Business Vocabulary 2.0 (June 2022) and the
  EPCIS 2.0 JSON-LD context (`cbv:` → `https://ref.gs1.org/cbv/`).
  """

  @biz_steps ~w(
    accepting arriving assembling collecting commissioning consigning
    creating_class_instance cycle_counting decommissioning departing destroying
    disassembling dispensing encoding entering_exiting holding inspecting
    installing killing loading other packing picking receiving removing
    repackaging repairing replacing reserving retail_selling sampling
    sensor_reporting shipping staging_outbound stock_taking stocking storing
    transporting unloading unpacking void_shipping
  )

  @dispositions ~w(
    active available completeness_inferred completeness_verified conformant
    container_closed container_open damaged destroyed dispensed disposed encoded
    expired in_progress in_transit inactive mismatch_class mismatch_instance
    mismatch_quantity needs_replacement no_pedigree_match non_conformant
    non_sellable_other partially_dispensed recalled reserved retail_sold returned
    sellable_accessible sellable_not_accessible stolen unavailable unknown
  )

  @biz_transaction_types ~w(
    bol cert desadv inv pedigree po poc prodorder recadv rma testprd testres upevt
  )

  @source_dest_types ~w(location owning_party possessing_party)

  @doc "CBV 2.0 business step short names (section 7.1.3)."
  @spec biz_steps() :: [String.t()]
  def biz_steps, do: @biz_steps

  @doc "CBV 2.0 disposition short names (section 7.2.3), including deprecated no_pedigree_match."
  @spec dispositions() :: [String.t()]
  def dispositions, do: @dispositions

  @doc "CBV 2.0 business transaction type short names (section 7.3.3)."
  @spec biz_transaction_types() :: [String.t()]
  def biz_transaction_types, do: @biz_transaction_types

  @doc "CBV 2.0 source/destination type short names (section 7.4.3)."
  @spec source_dest_types() :: [String.t()]
  def source_dest_types, do: @source_dest_types

  @doc "True when `value` is a CBV 2.0 bizStep identifier in a recognised URI form."
  @spec biz_step?(String.t()) :: boolean()
  def biz_step?(value) when is_binary(value) do
    member_of?(value, @biz_steps, "BizStep-", "bizstep:")
  end

  @doc "True when `value` is a CBV 2.0 disposition identifier in a recognised URI form."
  @spec disposition?(String.t()) :: boolean()
  def disposition?(value) when is_binary(value) do
    member_of?(value, @dispositions, "Disp-", "disp:")
  end

  @doc "True when `value` is a CBV 2.0 business transaction type in a recognised URI form."
  @spec biz_transaction_type?(String.t()) :: boolean()
  def biz_transaction_type?(value) when is_binary(value) do
    member_of?(value, @biz_transaction_types, "BTT-", "btt:")
  end

  @doc "True when `value` is a CBV 2.0 source/destination type in a recognised URI form."
  @spec source_dest_type?(String.t()) :: boolean()
  def source_dest_type?(value) when is_binary(value) do
    member_of?(value, @source_dest_types, "SDT-", "sdt:")
  end

  @doc "Expand a CBV short name or already-qualified identifier to the compact CURIE used in triples."
  @spec biz_step_curie(String.t()) :: String.t()
  def biz_step_curie(value), do: expand(value, @biz_steps, "cbv:BizStep-")

  @doc "Expand a disposition short name or identifier to a compact CURIE."
  @spec disposition_curie(String.t()) :: String.t()
  def disposition_curie(value), do: expand(value, @dispositions, "cbv:Disp-")

  @doc "Expand a business transaction type short name or identifier to a compact CURIE."
  @spec biz_transaction_type_curie(String.t()) :: String.t()
  def biz_transaction_type_curie(value), do: expand(value, @biz_transaction_types, "cbv:BTT-")

  @doc "Expand a source/destination type short name or identifier to a compact CURIE."
  @spec source_dest_type_curie(String.t()) :: String.t()
  def source_dest_type_curie(value), do: expand(value, @source_dest_types, "cbv:SDT-")

  defp member_of?(value, names, web_suffix, urn_suffix) do
    Enum.any?(names, fn name ->
      value == name or
        value == "cbv:" <> web_suffix <> name or
        value == "https://ref.gs1.org/cbv/" <> web_suffix <> name or
        value == "urn:epcglobal:cbv:" <> urn_suffix <> name
    end)
  end

  defp expand(value, names, curie_prefix) do
    cond do
      value in names -> curie_prefix <> value
      String.starts_with?(value, curie_prefix) -> value
      true -> value
    end
  end
end
