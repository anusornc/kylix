defmodule Kylix.Ontology.Profile do
  @moduledoc """
  Behaviour for a pluggable ontology profile that shape-checks one triple.
  """

  @callback validate_triple(subject :: String.t(), predicate :: String.t(), object :: String.t()) ::
              :ok | {:error, atom()}
end
