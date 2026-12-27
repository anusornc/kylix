defmodule Kylix.Query.SparqlEngineLimitsTest do
  use ExUnit.Case

  alias Kylix.Query.SparqlEngine
  alias Kylix.Test.App

  setup do
    App.restart()
    previous = Application.get_env(:kylix, :query_limits)

    on_exit(fn ->
      Application.put_env(:kylix, :query_limits, previous)
    end)

    :ok
  end

  test "rejects a query that exceeds the byte-size cap" do
    put_limits(max_query_bytes: 32)
    query = ~s(SELECT ?s WHERE { ?s ?p "this query is definitely longer than thirty-two bytes" })

    assert {:error, "query limit exceeded: query byte size"} = SparqlEngine.execute(query)
  end

  test "rejects a query that exceeds the triple-pattern cap" do
    put_limits(max_triple_patterns: 1)

    query = """
    SELECT ?s ?o
    WHERE {
      ?s prov:wasGeneratedBy ?a .
      ?s prov:used ?o .
    }
    """

    assert {:error, "query limit exceeded: triple pattern count"} = SparqlEngine.execute(query)
  end

  test "rejects an unjoined query that exceeds the row cap" do
    put_limits(max_rows: 3)

    for i <- 1..3 do
      store("s#{i}", "p1", "o#{i}")
      store("s#{i}", "p2", "x#{i}")
    end

    joined = ~s(SELECT ?s ?a ?b WHERE { ?s "p1" ?a . ?s "p2" ?b })
    cartesian = "SELECT ?a ?b WHERE { ?s1 ?p1 ?a . ?s2 ?p2 ?b }"

    assert {:ok, rows} = SparqlEngine.execute(joined)
    assert length(rows) == 3

    assert {:error, "query limit exceeded: row count"} = SparqlEngine.execute(cartesian)
  end

  test "row cap stops a Cartesian join before all candidate rows are materialized" do
    put_limits(max_rows: 501)

    for i <- 1..500 do
      store("s#{i}", "gs1:blow500", "o#{i}")
    end

    {:ok, counter} = Agent.start_link(fn -> 0 end)
    :meck.new(Kylix.Storage, [:passthrough])

    on_exit(fn ->
      try do
        :meck.unload(Kylix.Storage)
      rescue
        _ -> :ok
      end

      if Process.alive?(counter), do: Agent.stop(counter)
    end)

    :meck.expect(Kylix.Storage, :query, fn pattern ->
      result = :meck.passthrough([pattern])

      case result do
        {:ok, rows} -> Agent.update(counter, &(&1 + length(rows)))
        _ -> :ok
      end

      result
    end)

    query = "SELECT ?a ?x ?b ?y WHERE { ?a gs1:blow500 ?x . ?b gs1:blow500 ?y }"
    assert {:error, "query limit exceeded: row count"} = SparqlEngine.execute(query)

    materialized = Agent.get(counter, & &1)
    # First pattern returns 500 rows. The second pattern is queried per left
    # row and returns 500 matches each. A full join would materialize
    # 500 + 500*500 = 250_500 storage rows. Early stop must stay far below that.
    assert materialized < 5_000
    assert materialized >= 500
  end

  defp put_limits(overrides) do
    current = Application.get_env(:kylix, :query_limits, [])
    Application.put_env(:kylix, :query_limits, Keyword.merge(current, overrides))
  end

  defp store(s, p, o) do
    {:ok, _} = Kylix.Storage.store(%{subject: s, predicate: p, object: o})
  end
end
