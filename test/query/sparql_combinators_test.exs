defmodule Kylix.Query.SparqlCombinatorsTest do
  use ExUnit.Case, async: true

  alias Kylix.Query.SparqlCombinators

  test "compile-time combinator builders remain callable" do
    assert SparqlCombinators.whitespace() != []
    assert SparqlCombinators.optional_whitespace() != []
    assert SparqlCombinators.ci_kw("SELECT") != []
    assert SparqlCombinators.ci_kw("BY") != []
    assert SparqlCombinators.variable() != []
    assert SparqlCombinators.quoted() != []
    assert SparqlCombinators.iri() != []
    assert SparqlCombinators.curie() != []
    assert SparqlCombinators.integer_literal() != []
  end
end
