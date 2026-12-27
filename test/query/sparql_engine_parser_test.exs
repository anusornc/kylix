defmodule Kylix.Query.SparqlEngineParserTest do
  use ExUnit.Case

  alias Kylix.Query.SparqlEngine
  alias Kylix.Test.App

  setup do
    App.restart()
    :ok
  end

  describe "keyword rejection ignores literals and IRIs" do
    test "quoted LIMIT inside a literal is accepted" do
      assert_accepted(~s(SELECT ?s WHERE { ?s ?p "Limit Edition Coffee" }))
    end

    test "quoted DISTINCT inside a literal is accepted" do
      assert_accepted(~s(SELECT ?s WHERE { ?s ?p "distinct batch" }))
    end

    test "quoted ORDER BY, FILTER, MIN, and MAX inside a literal are accepted" do
      assert_accepted(~s(SELECT ?s WHERE { ?s ?p "ORDER BY FILTER MIN MAX" }))
    end

    test "IRI text containing LIMIT is accepted" do
      assert_accepted("SELECT ?s WHERE { ?s ?p <http://example.org/LIMIT> }")
    end

    test "FILTER as a query keyword is still rejected" do
      assert_rejected(
        ~s|SELECT ?s WHERE { ?s ?p "x" } FILTER(?s = "a")|,
        "FILTER is not in the lineage suite"
      )
    end
  end

  describe "keyword case" do
    test "lowercase select and where parse" do
      assert_accepted(~s(select ?s where { ?s ?p "x" }))
    end

    test "mixed-case count, group by, order by, and limit parse" do
      query = """
      Select ?s (CoUnT(?s) As ?n)
      Where { ?s prov:wasAttributedTo "agent:alice" }
      Group By ?s
      Order By Desc(?n)
      Limit 2
      """

      assert_accepted(query)
    end

    test "lowercase forbidden keywords are rejected" do
      assert_rejected(
        ~s(select ?s where { ?s ?p "x" } offset 1),
        "OFFSET is not in the lineage suite"
      )
    end
  end

  describe "unicode" do
    test "Thai literals match stored values" do
      store("entity:thai", "prov:label", "กาแฟ")

      assert {:ok, [%{"s" => "entity:thai"}]} =
               SparqlEngine.execute(~s(SELECT ?s WHERE { ?s prov:label "กาแฟ" }))
    end

    test "Thai local names parse and match" do
      store("entity:thai", "cbv:สินค้า", "กาแฟ")

      assert {:ok, [%{"o" => "กาแฟ"}]} =
               SparqlEngine.execute("SELECT ?o WHERE { \"entity:thai\" cbv:สินค้า ?o }")
    end

    test "hyphenated local names from the EPCIS prefixes still parse" do
      assert_accepted("SELECT ?e WHERE { ?e epcis:bizStep cbv:BizStep-commissioning }")
    end
  end

  describe "IRIs" do
    test "full IRIs match stored URI strings" do
      store(
        "https://example.org/kylix/chiang-rai/evt/13-retail-sell",
        "epcis:eventTime",
        "2026-01-18T07:20:00Z"
      )

      query =
        "SELECT ?t WHERE { <https://example.org/kylix/chiang-rai/evt/13-retail-sell> epcis:eventTime ?t }"

      assert {:ok, [%{"t" => "2026-01-18T07:20:00Z"}]} = SparqlEngine.execute(query)
    end

    test "quoted URI strings still match the same stored values" do
      store(
        "https://example.org/kylix/chiang-rai/evt/13-retail-sell",
        "epcis:eventTime",
        "2026-01-18T07:20:00Z"
      )

      query =
        ~s(SELECT ?t WHERE { "https://example.org/kylix/chiang-rai/evt/13-retail-sell" epcis:eventTime ?t })

      assert {:ok, [%{"t" => "2026-01-18T07:20:00Z"}]} = SparqlEngine.execute(query)
    end

    test "IRIs are not expanded from CURIEs and CURIEs are not expanded from IRIs" do
      store("entity:fig1", "prov:wasGeneratedBy", "activity:plot")

      iri_query =
        "SELECT ?a WHERE { \"entity:fig1\" <http://www.w3.org/ns/prov#wasGeneratedBy> ?a }"

      curie_query = "SELECT ?a WHERE { \"entity:fig1\" prov:wasGeneratedBy ?a }"

      assert {:ok, []} = SparqlEngine.execute(iri_query)
      assert {:ok, [%{"a" => "activity:plot"}]} = SparqlEngine.execute(curie_query)
    end
  end

  describe "string escapes" do
    test "escaped quotes, backslashes, and whitespace escapes decode" do
      store("entity:esc", "prov:label", "say \"hi\"")
      store("entity:slash", "prov:label", "a\\b")
      store("entity:nl", "prov:label", "line\nbreak")
      store("entity:tab", "prov:label", "a\tb")

      assert {:ok, [%{"s" => "entity:esc"}]} =
               SparqlEngine.execute(~s(SELECT ?s WHERE { ?s prov:label "say \\"hi\\"" }))

      assert {:ok, [%{"s" => "entity:slash"}]} =
               SparqlEngine.execute(~s(SELECT ?s WHERE { ?s prov:label "a\\\\b" }))

      assert {:ok, [%{"s" => "entity:nl"}]} =
               SparqlEngine.execute(~s(SELECT ?s WHERE { ?s prov:label "line\\nbreak" }))

      assert {:ok, [%{"s" => "entity:tab"}]} =
               SparqlEngine.execute(~s(SELECT ?s WHERE { ?s prov:label "a\\tb" }))
    end

    test "unicode escapes decode to the same stored Thai literal" do
      store("entity:thai", "prov:label", "กาแฟ")

      assert {:ok, [%{"s" => "entity:thai"}]} =
               SparqlEngine.execute(
                 ~s(SELECT ?s WHERE { ?s prov:label "\\u0e01\\u0e32\\u0e41\\u0e1f" })
               )
    end

    test "invalid escapes are parse errors" do
      assert {:error, reason} = SparqlEngine.execute(~s(SELECT ?s WHERE { ?s ?p "\\q" }))
      assert reason =~ "Parse error"
    end

    test "remaining SPARQL escapes decode" do
      store("entity:apos", "prov:label", "it's")
      store("entity:bs", "prov:label", "a\bb")
      store("entity:cr", "prov:label", "a\rb")
      store("entity:ff", "prov:label", "a\fb")
      store("entity:thai", "prov:label", "กาแฟ")

      assert {:ok, [%{"s" => "entity:apos"}]} =
               SparqlEngine.execute(~s(SELECT ?s WHERE { ?s prov:label "it\\'s" }))

      assert {:ok, [%{"s" => "entity:bs"}]} =
               SparqlEngine.execute(~s(SELECT ?s WHERE { ?s prov:label "a\\bb" }))

      assert {:ok, [%{"s" => "entity:cr"}]} =
               SparqlEngine.execute(~s(SELECT ?s WHERE { ?s prov:label "a\\rb" }))

      assert {:ok, [%{"s" => "entity:ff"}]} =
               SparqlEngine.execute(~s(SELECT ?s WHERE { ?s prov:label "a\\fb" }))

      assert {:ok, [%{"s" => "entity:thai"}]} =
               SparqlEngine.execute(
                 ~s(SELECT ?s WHERE { ?s prov:label "\\U00000e01\\U00000e32\\U00000e41\\U00000e1f" })
               )
    end

    test "invalid unicode escapes are parse errors" do
      assert {:error, reason} = SparqlEngine.execute(~s(SELECT ?s WHERE { ?s ?p "\\uD800" }))
      assert reason =~ "Parse error"
    end
  end

  describe "audit literal cases" do
    test "whitespace inside a quoted literal is preserved" do
      store("entity:spaces", "prov:label", "two  spaces")

      assert {:ok, [%{"s" => "entity:spaces"}]} =
               SparqlEngine.execute(~s(SELECT ?s WHERE { ?s prov:label "two  spaces" }))
    end

    test "Thai literals parse and match stored values" do
      store("entity:thai", "prov:label", "กาแฟ")

      assert {:ok, [%{"s" => "entity:thai"}]} =
               SparqlEngine.execute(~s(SELECT ?s WHERE { ?s prov:label "กาแฟ" }))
    end

    test "the empty literal parses and matches" do
      store("entity:empty", "prov:label", "")

      assert {:ok, [%{"s" => "entity:empty"}]} =
               SparqlEngine.execute(~s(SELECT ?s WHERE { ?s prov:label "" }))
    end
  end

  describe "GROUP BY projection" do
    test "ungrouped projected variables with COUNT are rejected" do
      store("entity:a", "prov:wasAttributedTo", "agent:alice")

      query = "SELECT ?s (COUNT(?o) AS ?c) WHERE { ?s prov:wasAttributedTo ?o }"
      assert {:error, reason} = SparqlEngine.execute(query)
      assert reason =~ "projected variable ?s must appear in GROUP BY"
    end

    test "COUNT without extra projected variables still works" do
      store("entity:a", "prov:wasAttributedTo", "agent:alice")

      query = "SELECT (COUNT(?o) AS ?c) WHERE { ?s prov:wasAttributedTo ?o }"
      assert {:ok, [%{"c" => 1}]} = SparqlEngine.execute(query)
    end
  end

  test "leftover tokens after a valid query fail the parse" do
    query = ~s(SELECT ?s WHERE { ?s ?p "x" } leftover)
    assert {:error, reason} = SparqlEngine.execute(query)
    assert reason =~ "Parse error" or reason =~ "Failed to parse entire query"
  end

  describe "ORDER BY and LIMIT" do
    setup do
      store("e1", "epcis:eventTime", "2026-01-16T01:15:00Z")
      store("e2", "epcis:eventTime", "2026-01-18T07:20:00Z")
      store("e3", "epcis:eventTime", "2026-01-15T04:30:00Z")
      :ok
    end

    test "ORDER BY ASC is the default" do
      query = "SELECT ?e ?t WHERE { ?e epcis:eventTime ?t } ORDER BY ?t"

      assert {:ok, results} = SparqlEngine.execute(query)

      assert Enum.map(results, & &1["e"]) == ["e3", "e1", "e2"]
    end

    test "ORDER BY DESC returns latest eventTime first" do
      query = "SELECT ?e ?t WHERE { ?e epcis:eventTime ?t } ORDER BY DESC(?t) LIMIT 1"

      assert {:ok, [%{"e" => "e2", "t" => "2026-01-18T07:20:00Z"}]} = SparqlEngine.execute(query)
    end

    test "LIMIT 0 returns no rows" do
      query = "SELECT ?e WHERE { ?e epcis:eventTime ?t } LIMIT 0"
      assert {:ok, []} = SparqlEngine.execute(query)
    end

    test "ORDER BY on a variable that is not selected is rejected" do
      query = "SELECT ?e WHERE { ?e epcis:eventTime ?t } ORDER BY ?t"
      assert {:error, reason} = SparqlEngine.execute(query)
      assert reason =~ "ORDER BY"
      assert reason =~ "not in the lineage suite"
    end

    test "negative LIMIT is rejected" do
      query = "SELECT ?e WHERE { ?e epcis:eventTime ?t } LIMIT -1"
      assert {:error, reason} = SparqlEngine.execute(query)
      assert reason =~ "LIMIT requires a non-negative integer"
    end
  end

  describe "still rejected constructs" do
    @rejected [
      {"UNION",
       ~s(SELECT ?s WHERE { { "entity:fig1" prov:wasGeneratedBy ?s } UNION { "entity:fig1" prov:used ?s } })},
      {"FILTER", ~s|SELECT ?s WHERE { ?s ?p "x" . FILTER(?s = "entity:fig1") }|},
      {"OPTIONAL",
       ~s(SELECT ?s WHERE { "entity:fig1" prov:wasGeneratedBy ?s . OPTIONAL { ?s prov:used ?x } })},
      {"PREFIX",
       "PREFIX prov: <http://www.w3.org/ns/prov#> SELECT ?s WHERE { ?s prov:wasGeneratedBy ?o }"},
      {"property paths", "SELECT ?e WHERE { \"entity:fig1\" prov:wasDerivedFrom+ ?e }"},
      {"property path alternative",
       "SELECT ?e WHERE { \"entity:fig1\" prov:wasDerivedFrom|prov:used ?e }"},
      {"property path inverse", "SELECT ?e WHERE { \"entity:fig1\" ^prov:wasDerivedFrom ?e }"},
      {"SELECT *", ~s(SELECT * WHERE { "entity:fig1" prov:wasGeneratedBy ?s })},
      {"DISTINCT", ~s(SELECT DISTINCT ?s WHERE { "entity:fig1" prov:wasGeneratedBy ?s })},
      {"OFFSET", ~s(SELECT ?s WHERE { "entity:fig1" prov:wasGeneratedBy ?s } OFFSET 1)},
      {"DELETE", "DELETE { ?s ?p ?o } WHERE { ?s ?p ?o }"},
      {"INSERT", "INSERT { ?s ?p ?o } WHERE { ?s ?p ?o }"}
    ]

    for {name, query} <- @rejected do
      test "rejects #{name}" do
        assert {:error, reason} = SparqlEngine.execute(unquote(query))
        assert reason =~ "not in the lineage suite"
      end
    end
  end

  defp assert_accepted(query) do
    assert {:ok, _} = SparqlEngine.execute(query)
  end

  defp assert_rejected(query, message) do
    assert {:error, ^message} = SparqlEngine.execute(query)
  end

  defp store(s, p, o) do
    {:ok, _} = Kylix.Storage.store(%{subject: s, predicate: p, object: o})
  end
end
