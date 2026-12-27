defmodule Kylix.Query.SparqlEngine do
  @moduledoc """
  Lineage suite: ask provenance and EPCIS traceability questions at execute/1.

  Predicates and other compact names may use the `prov:`, `epcis:`, `cbv:`,
  `gs1:`, or `rdf:` prefixes. `PREFIX` declarations stay outside the subset.
  Full IRIs in `<...>` are compared as the IRI text; prefixes are not expanded.
  """

  import NimbleParsec
  import Kylix.Query.SparqlCombinators

  alias Kylix.Query.LineageLexer

  node = choice([variable(), quoted(), iri(), curie()])

  triple_pattern =
    node
    |> ignore(whitespace())
    |> concat(node)
    |> ignore(whitespace())
    |> concat(node)
    |> ignore(optional_whitespace())
    |> optional(ignore(string(".")))
    |> ignore(optional_whitespace())
    |> tag(:triple)

  aggregate =
    ignore(string("("))
    |> ignore(optional_whitespace())
    |> ignore(ci_kw("COUNT"))
    |> ignore(optional_whitespace())
    |> ignore(string("("))
    |> ignore(optional_whitespace())
    |> concat(variable())
    |> ignore(optional_whitespace())
    |> ignore(string(")"))
    |> ignore(whitespace())
    |> ignore(ci_kw("AS"))
    |> ignore(whitespace())
    |> concat(variable())
    |> ignore(optional_whitespace())
    |> ignore(string(")"))
    |> tag(:aggregate)

  select_item =
    choice([aggregate, variable()])
    |> ignore(optional_whitespace())

  select_clause =
    ignore(ci_kw("SELECT"))
    |> ignore(whitespace())
    |> times(select_item, min: 1)
    |> tag(:select)

  where_clause =
    ignore(ci_kw("WHERE"))
    |> ignore(whitespace())
    |> ignore(string("{"))
    |> ignore(optional_whitespace())
    |> times(triple_pattern, min: 1)
    |> ignore(optional_whitespace())
    |> ignore(string("}"))
    |> tag(:where)

  group_by_clause =
    ignore(ci_kw("GROUP"))
    |> ignore(whitespace())
    |> ignore(ci_kw("BY"))
    |> ignore(whitespace())
    |> times(
      ignore(optional_whitespace()) |> concat(variable()) |> ignore(optional_whitespace()),
      min: 1
    )
    |> tag(:group_by)

  order_direction =
    choice([
      ci_kw("ASC") |> replace(:asc),
      ci_kw("DESC") |> replace(:desc)
    ])

  order_by_clause =
    ignore(ci_kw("ORDER"))
    |> ignore(whitespace())
    |> ignore(ci_kw("BY"))
    |> ignore(whitespace())
    |> choice([
      order_direction
      |> ignore(optional_whitespace())
      |> ignore(string("("))
      |> ignore(optional_whitespace())
      |> concat(variable())
      |> ignore(optional_whitespace())
      |> ignore(string(")")),
      replace(empty(), :asc) |> concat(variable())
    ])
    |> tag(:order_by)

  limit_clause =
    ignore(ci_kw("LIMIT"))
    |> ignore(whitespace())
    |> concat(integer_literal())
    |> tag(:limit)

  lineage_query =
    optional(ignore(whitespace()))
    |> concat(select_clause)
    |> ignore(optional_whitespace())
    |> concat(where_clause)
    |> ignore(optional_whitespace())
    |> optional(concat(group_by_clause, ignore(optional_whitespace())))
    |> optional(concat(order_by_clause, ignore(optional_whitespace())))
    |> optional(concat(limit_clause, ignore(optional_whitespace())))
    |> eos()

  defparsecp(:parse_query, lineage_query)

  def execute(query) do
    query = query |> ensure_utf8_encoding() |> String.trim()

    with :ok <- check_query_bytes(query),
         :ok <- LineageLexer.check(query),
         {:ok, parsed} <- parse_lineage(query) do
      evaluate(parsed)
    end
  rescue
    e ->
      {:error, "Query execution error: #{Exception.message(e)}"}
  end

  defp parse_lineage(query) do
    case parse_query(query) do
      {:ok, parsed, "", _, _, _} ->
        convert(parsed)

      {:ok, _, rest, _, _, _} ->
        {:error, "Failed to parse entire query. Stopped at: #{rest}"}

      {:error, reason, rest, _, _, _} ->
        {:error, "Parse error: #{reason}, at: #{rest}"}
    end
  end

  defp convert(parsed) do
    {variables, aggregates} = process_select(Keyword.get(parsed, :select, []))
    patterns = process_where(Keyword.get(parsed, :where, []))

    group_by = process_group_by(Keyword.get(parsed, :group_by))

    with {:ok, patterns} <- patterns,
         :ok <- check_pattern_count(patterns),
         :ok <- validate_grouping(variables, aggregates, group_by),
         {:ok, order_by} <- process_order_by(Keyword.get(parsed, :order_by), variables),
         {:ok, limit} <- process_limit(Keyword.get(parsed, :limit)) do
      {:ok,
       %{
         variables: variables,
         patterns: patterns,
         aggregates: aggregates,
         group_by: group_by,
         order_by: order_by,
         limit: limit
       }}
    end
  end

  defp process_select(items) do
    Enum.reduce(items, {[], []}, fn
      {:variable, var}, {vars, aggs} ->
        {vars ++ [var], aggs}

      {:aggregate, [{:variable, var}, {:variable, alias_var}]}, {vars, aggs} ->
        agg = %{function: :count, variable: var, alias: alias_var}
        {vars ++ [alias_var], aggs ++ [agg]}

      _, acc ->
        acc
    end)
  end

  defp process_where(items) do
    Enum.reduce_while(items, {:ok, []}, fn
      {:triple, [s, p, o]}, {:ok, acc} ->
        with {:ok, s} <- process_node(s),
             {:ok, p} <- process_node(p),
             {:ok, o} <- process_node(o) do
          {:cont, {:ok, acc ++ [%{s: s, p: p, o: o}]}}
        else
          {:error, reason} -> {:halt, {:error, reason}}
        end

      _, acc ->
        {:cont, acc}
    end)
  end

  defp process_group_by(nil), do: []
  defp process_group_by(items), do: Enum.map(items, fn {:variable, var} -> var end)

  defp process_order_by(nil, _variables), do: {:ok, nil}

  defp process_order_by([direction, {:variable, var}], variables)
       when direction in [:asc, :desc] do
    if var in variables do
      {:ok, %{variable: var, direction: direction}}
    else
      {:error, "ORDER BY #{var} is not in the lineage suite"}
    end
  end

  defp process_order_by(_, _), do: {:error, "ORDER BY is not in the lineage suite"}

  defp process_limit(nil), do: {:ok, nil}

  defp process_limit([digits]) when is_binary(digits) do
    if digits == "0" or not String.starts_with?(digits, "0") do
      {:ok, String.to_integer(digits)}
    else
      {:error, "LIMIT requires a non-negative integer"}
    end
  end

  defp process_limit(_), do: {:error, "LIMIT requires a non-negative integer"}

  defp process_node({:variable, var}), do: {:ok, "?" <> var}
  defp process_node({:iri, value}), do: {:ok, value}
  defp process_node({:curie, [prefix, local]}), do: {:ok, prefix <> ":" <> local}

  defp process_node({:quoted_raw, raw}) do
    case decode_quoted(raw) do
      {:ok, value} -> {:ok, value}
      :error -> {:error, "Parse error: invalid string escape, at: #{inspect(raw)}"}
    end
  end

  defp process_node(_), do: {:error, "Parse error: invalid node, at: "}

  defp decode_quoted(raw), do: decode_quoted(raw, [])

  defp decode_quoted(<<>>, acc) do
    {:ok, acc |> Enum.reverse() |> List.to_string()}
  end

  defp decode_quoted(<<"\\\"", rest::binary>>, acc), do: decode_quoted(rest, [?" | acc])
  defp decode_quoted(<<"\\'", rest::binary>>, acc), do: decode_quoted(rest, [?' | acc])
  defp decode_quoted(<<"\\\\", rest::binary>>, acc), do: decode_quoted(rest, [?\\ | acc])
  defp decode_quoted(<<"\\t", rest::binary>>, acc), do: decode_quoted(rest, [?\t | acc])
  defp decode_quoted(<<"\\b", rest::binary>>, acc), do: decode_quoted(rest, [?\b | acc])
  defp decode_quoted(<<"\\n", rest::binary>>, acc), do: decode_quoted(rest, [?\n | acc])
  defp decode_quoted(<<"\\r", rest::binary>>, acc), do: decode_quoted(rest, [?\r | acc])
  defp decode_quoted(<<"\\f", rest::binary>>, acc), do: decode_quoted(rest, [?\f | acc])

  defp decode_quoted(<<"\\u", hex::binary-size(4), rest::binary>>, acc) do
    decode_uchar(hex, rest, acc)
  end

  defp decode_quoted(<<"\\U", hex::binary-size(8), rest::binary>>, acc) do
    decode_uchar(hex, rest, acc)
  end

  defp decode_quoted(<<"\\", _::binary>>, _acc), do: :error

  defp decode_quoted(<<c::utf8, rest::binary>>, acc), do: decode_quoted(rest, [c | acc])
  defp decode_quoted(_, _), do: :error

  defp decode_uchar(hex, rest, acc) do
    case Integer.parse(hex, 16) do
      {code, ""} when code in 0..0x10FFFF and code not in 0xD800..0xDFFF ->
        decode_quoted(rest, [code | acc])

      _ ->
        :error
    end
  end

  defp evaluate(query) do
    with {:ok, rows} <- bgp(query.patterns),
         {:ok, rows} <- cap_rows(apply_aggregations(rows, query.aggregates, query.group_by)),
         {:ok, rows} <- cap_rows(apply_order(rows, query.order_by)),
         {:ok, rows} <- cap_rows(apply_limit(rows, query.limit)) do
      project(rows, query.variables)
    end
  end

  defp bgp(patterns) do
    max_rows = query_limit(:max_rows)

    Enum.reduce_while(patterns, {:ok, [%{}]}, fn pattern, {:ok, solutions} ->
      case join_pattern(solutions, pattern, max_rows) do
        {:ok, rows} -> {:cont, {:ok, rows}}
        {:error, reason} -> {:halt, {:error, reason}}
      end
    end)
  end

  defp join_pattern(solutions, pattern, max_rows) do
    solutions
    |> Enum.reduce_while({0, []}, fn solution, {count, acc} ->
      join_solution(solution, pattern, count, acc, max_rows)
    end)
    |> case do
      {:error, reason} -> {:error, reason}
      {_count, rows} -> {:ok, Enum.reverse(rows)}
    end
  end

  defp join_solution(solution, pattern, count, acc, max_rows) do
    {s, p, o} = {
      bound(pattern.s, solution),
      bound(pattern.p, solution),
      bound(pattern.o, solution)
    }

    case Kylix.Storage.query({s, p, o}) do
      {:ok, results} ->
        merge_until_cap(results, solution, pattern, count, acc, max_rows)

      _ ->
        {:cont, {count, acc}}
    end
  end

  defp merge_until_cap(results, solution, pattern, count, acc, max_rows) do
    Enum.reduce_while(results, {count, acc}, fn result, {count, acc} ->
      merge_candidate(result, solution, pattern, count, acc, max_rows)
    end)
    |> case do
      {:error, reason} -> {:halt, {:error, reason}}
      next -> {:cont, next}
    end
  end

  defp merge_candidate(result, solution, pattern, count, acc, max_rows) do
    case triple_data(result) do
      nil ->
        {:cont, {count, acc}}

      data ->
        case merge_triple(solution, pattern, data) do
          nil -> {:cont, {count, acc}}
          merged -> keep_or_halt(merged, count, acc, max_rows)
        end
    end
  end

  defp keep_or_halt(merged, count, acc, max_rows) do
    count = count + 1

    if count > max_rows do
      {:halt, {:error, "query limit exceeded: row count"}}
    else
      {:cont, {count, [merged | acc]}}
    end
  end

  defp bound("?" <> var, solution), do: Map.get(solution, var)
  defp bound(literal, _solution), do: literal

  defp triple_data({_id, data, _edges}) when is_map(data) do
    if Map.has_key?(data, :subject) and Map.has_key?(data, :predicate) and
         Map.has_key?(data, :object) do
      data
    else
      nil
    end
  end

  defp triple_data(_), do: nil

  defp merge_triple(solution, pattern, data) do
    [
      {:s, data.subject},
      {:p, data.predicate},
      {:o, data.object}
    ]
    |> Enum.reduce_while(solution, fn {key, value}, acc ->
      case Map.fetch!(pattern, key) do
        "?" <> var ->
          case Map.fetch(acc, var) do
            :error -> {:cont, Map.put(acc, var, value)}
            {:ok, ^value} -> {:cont, acc}
            {:ok, _} -> {:halt, nil}
          end

        _ ->
          {:cont, acc}
      end
    end)
  end

  defp apply_aggregations(rows, [], _group_by), do: rows

  defp apply_aggregations(rows, aggregates, group_by) do
    groups =
      if group_by == [] do
        [rows]
      else
        rows
        |> Enum.group_by(fn row -> Enum.map(group_by, &Map.get(row, &1)) end)
        |> Map.values()
      end

    Enum.map(groups, fn group_rows ->
      base =
        case {group_by, group_rows} do
          {[], _} -> %{}
          {_vars, []} -> %{}
          {vars, [first | _]} -> Map.new(vars, fn v -> {v, Map.get(first, v)} end)
        end

      Enum.reduce(aggregates, base, fn agg, acc ->
        n =
          group_rows
          |> Enum.map(&Map.get(&1, agg.variable))
          |> Enum.reject(&is_nil/1)
          |> length()

        Map.put(acc, agg.alias, n)
      end)
    end)
  end

  defp apply_order(rows, nil), do: rows

  defp apply_order(rows, %{variable: var, direction: direction}) do
    Enum.sort_by(rows, &Map.get(&1, var), direction)
  end

  defp apply_limit(rows, nil), do: rows
  defp apply_limit(rows, n) when is_integer(n) and n >= 0, do: Enum.take(rows, n)

  defp check_query_bytes(query) do
    max_bytes = query_limit(:max_query_bytes)

    if byte_size(query) > max_bytes do
      {:error, "query limit exceeded: query byte size"}
    else
      :ok
    end
  end

  defp check_pattern_count(patterns) do
    max_patterns = query_limit(:max_triple_patterns)

    if length(patterns) > max_patterns do
      {:error, "query limit exceeded: triple pattern count"}
    else
      :ok
    end
  end

  defp cap_rows(rows) do
    max_rows = query_limit(:max_rows)

    if length(rows) > max_rows do
      {:error, "query limit exceeded: row count"}
    else
      {:ok, rows}
    end
  end

  defp validate_grouping(_variables, [], _group_by), do: :ok

  defp validate_grouping(variables, aggregates, group_by) do
    aliases = MapSet.new(Enum.map(aggregates, & &1.alias))
    grouped = MapSet.new(group_by)

    case Enum.find(variables, fn var ->
           not MapSet.member?(aliases, var) and not MapSet.member?(grouped, var)
         end) do
      nil ->
        :ok

      var ->
        {:error, "projected variable ?#{var} must appear in GROUP BY when aggregates are present"}
    end
  end

  defp query_limit(key) do
    defaults = [max_query_bytes: 16_384, max_triple_patterns: 32, max_rows: 10_000]

    :kylix
    |> Application.get_env(:query_limits, defaults)
    |> Keyword.get(key, Keyword.fetch!(defaults, key))
  end

  defp project(rows, variables) do
    {:ok,
     Enum.map(rows, fn row ->
       Map.new(variables, fn var -> {var, Map.get(row, var)} end)
     end)}
  end

  defp ensure_utf8_encoding(input) when is_binary(input) do
    case :unicode.characters_to_binary(input, :utf8, :utf8) do
      converted when is_binary(converted) ->
        String.replace(converted, ~r/[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]/, "")

      _ ->
        String.replace(input, ~r/[^\x20-\x7E\n\r\t]/, "")
    end
  end

  defp ensure_utf8_encoding(input), do: "#{input}"
end
