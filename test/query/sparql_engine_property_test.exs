defmodule Kylix.Query.SparqlEnginePropertyTest do
  use ExUnit.Case
  use ExUnitProperties

  alias Kylix.Query.SparqlEngine
  alias Kylix.Test.App

  setup do
    App.restart()
    :ok
  end

  property "generated valid lineage queries parse and execute" do
    check all(query <- valid_query()) do
      assert {:ok, results} = SparqlEngine.execute(query)
      assert is_list(results)
    end
  end

  property "arbitrary literal contents never trigger keyword rejection" do
    check all(content <- literal_content()) do
      query = "SELECT ?s WHERE { ?s ?p \"#{escape_literal(content)}\" }"
      result = SparqlEngine.execute(query)

      case result do
        {:ok, results} ->
          assert is_list(results)

        {:error, reason} ->
          refute reason =~ "is not in the lineage suite"
      end
    end
  end

  property "keywords embedded in literals never trigger keyword rejection" do
    check all(
            keyword <-
              member_of([
                "LIMIT",
                "DISTINCT",
                "ORDER BY",
                "FILTER",
                "MIN",
                "MAX",
                "UNION",
                "PREFIX"
              ]),
            prefix <- string(:alphanumeric, max_length: 8),
            suffix <- string(:alphanumeric, max_length: 8)
          ) do
      literal = prefix <> " " <> keyword <> " " <> suffix
      query = "SELECT ?s WHERE { ?s ?p \"#{literal}\" }"
      assert {:ok, _} = SparqlEngine.execute(query)
    end
  end

  defp valid_query do
    gen all(
          select_kw <- keyword_case("SELECT"),
          where_kw <- keyword_case("WHERE"),
          var <- variable_name(),
          pred <-
            member_of(["prov:wasGeneratedBy", "epcis:eventTime", "cbv:BizStep-commissioning"]),
          literal <- literal_content(),
          order? <- boolean(),
          limit? <- boolean(),
          direction <- member_of(["", "ASC", "DESC", "asc", "desc"]),
          limit <- integer(0..5)
        ) do
      order =
        if order? do
          dir =
            case direction do
              "" -> "?#{var}"
              other -> "#{other}(?#{var})"
            end

          " ORDER BY #{dir}"
        else
          ""
        end

      limit_clause = if limit?, do: " LIMIT #{limit}", else: ""

      "#{select_kw} ?#{var} #{where_kw} { ?#{var} #{pred} \"#{escape_literal(literal)}\" . }#{order}#{limit_clause}"
    end
  end

  defp keyword_case(word) do
    member_of([word, String.downcase(word), String.capitalize(String.downcase(word))])
  end

  defp variable_name do
    gen all(
          first <- member_of(["s", "e", "event", "รายการ"]),
          rest <- string(:alphanumeric, max_length: 4)
        ) do
      first <> rest
    end
  end

  defp literal_content do
    one_of([
      string(:utf8, max_length: 24),
      member_of([
        "Limit Edition Coffee",
        "distinct batch",
        "กาแฟ",
        "say \"hi\"",
        "ORDER BY FILTER MIN MAX"
      ])
    ])
  end

  defp escape_literal(content) do
    content
    |> String.replace("\\", "\\\\")
    |> String.replace("\"", "\\\"")
    |> String.replace("\n", "\\n")
    |> String.replace("\r", "\\r")
    |> String.replace("\t", "\\t")
  end
end
