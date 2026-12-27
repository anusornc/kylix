defmodule Kylix.Query.LineageLexer do
  @moduledoc false

  # Token-aware subset check. Quoted strings and IRIs are skipped so keyword
  # names inside literals never trigger rejection.

  @forbidden ~w(
    PREFIX BASE CONSTRUCT DESCRIBE ASK OPTIONAL UNION FILTER HAVING
    DELETE INSERT DROP LOAD CLEAR OFFSET SUM AVG MIN MAX GROUP_CONCAT DISTINCT
  )

  @spec check(String.t()) :: :ok | {:error, String.t()}
  def check(query) when is_binary(query) do
    scan(query, :start)
  end

  defp scan(<<>>, :start), do: {:error, "not in the lineage suite"}
  defp scan(<<>>, :seen_select), do: :ok

  defp scan(<<c, rest::binary>>, state) when c in [?\s, ?\n, ?\r, ?\t] do
    scan(rest, state)
  end

  defp scan(<<"\"", rest::binary>>, state) do
    case skip_string(rest) do
      {:ok, next} -> scan(next, mark_seen(state))
      :error -> :ok
    end
  end

  defp scan(<<"<", rest::binary>>, state) do
    case skip_iri(rest) do
      {:ok, next} -> scan(next, mark_seen(state))
      :error -> :ok
    end
  end

  defp scan(<<"?", rest::binary>>, state) do
    {_name, next} = take_varname(rest)
    scan(next, mark_seen(state))
  end

  defp scan(<<":", rest::binary>>, state) do
    {_name, next} = take_local(rest)
    scan(next, mark_seen(state))
  end

  defp scan(<<c, _rest::binary>>, _state) when c in [?*, ?+, ?/, ?|, ?^] do
    {:error, "property paths are not in the lineage suite"}
  end

  defp scan(<<c, _::binary>> = input, state) when c in ?A..?Z or c in ?a..?z do
    {word, next} = take_word(input)
    classify_word(String.upcase(word), next, state)
  end

  defp scan(<<_c::utf8, rest::binary>>, state) do
    scan(rest, mark_seen(state))
  end

  defp scan(<<_, rest::binary>>, state) do
    scan(rest, mark_seen(state))
  end

  defp classify_word("SELECT", rest, _state), do: scan_after_select(rest)

  defp classify_word("LIMIT", rest, state) do
    rest = skip_ws(rest)

    case rest do
      <<"-", _::binary>> -> {:error, "LIMIT requires a non-negative integer"}
      _ -> scan(rest, mark_seen(state))
    end
  end

  defp classify_word(word, _rest, _state) when word in @forbidden do
    {:error, "#{word} is not in the lineage suite"}
  end

  defp classify_word(_word, rest, state) do
    scan(rest, mark_seen(state))
  end

  defp scan_after_select(rest) do
    rest = skip_ws(rest)

    case rest do
      <<"*", _::binary>> -> {:error, "SELECT * is not in the lineage suite"}
      _ -> scan(rest, :seen_select)
    end
  end

  defp mark_seen(:start), do: :start
  defp mark_seen(_), do: :seen_select

  defp skip_ws(<<c, rest::binary>>) when c in [?\s, ?\n, ?\r, ?\t], do: skip_ws(rest)
  defp skip_ws(rest), do: rest

  defp skip_string(<<>>), do: :error
  defp skip_string(<<"\\", _c::utf8, rest::binary>>), do: skip_string(rest)
  defp skip_string(<<"\\", _, rest::binary>>), do: skip_string(rest)
  defp skip_string(<<"\"", rest::binary>>), do: {:ok, rest}
  defp skip_string(<<_c::utf8, rest::binary>>), do: skip_string(rest)
  defp skip_string(<<_, rest::binary>>), do: skip_string(rest)

  defp skip_iri(<<>>), do: :error
  defp skip_iri(<<">", rest::binary>>), do: {:ok, rest}
  defp skip_iri(<<_c::utf8, rest::binary>>), do: skip_iri(rest)
  defp skip_iri(<<_, rest::binary>>), do: skip_iri(rest)

  defp take_word(input), do: take_while(input, &word_char?/1)
  defp take_varname(input), do: take_while(input, &varname_char?/1)
  defp take_local(input), do: take_while(input, &local_char?/1)

  defp take_while(input, pred), do: take_while(input, pred, [])

  defp take_while(<<c::utf8, rest::binary>>, pred, acc) do
    if pred.(c) do
      take_while(rest, pred, [c | acc])
    else
      {acc |> Enum.reverse() |> List.to_string(), <<c::utf8, rest::binary>>}
    end
  end

  defp take_while(rest, _pred, acc) do
    {acc |> Enum.reverse() |> List.to_string(), rest}
  end

  defp word_char?(c), do: c in ?A..?Z or c in ?a..?z or c in ?0..?9 or c == ?_

  defp varname_char?(c) do
    word_char?(c) or unicode_name_char?(c)
  end

  defp local_char?(c) do
    varname_char?(c) or c == ?-
  end

  @unicode_name_ranges [
    0xC0..0xD6,
    0xD8..0xF6,
    0xF8..0x2FF,
    0x370..0x37D,
    0x37F..0x1FFF,
    0x200C..0x200D,
    0x2070..0x218F,
    0x2C00..0x2FEF,
    0x3001..0xD7FF,
    0xF900..0xFDCF,
    0xFDF0..0xFFFD,
    0xB7..0xB7,
    0x300..0x36F,
    0x203F..0x2040
  ]

  defp unicode_name_char?(c) when c < 128, do: false

  defp unicode_name_char?(c) do
    Enum.any?(@unicode_name_ranges, &(c in &1))
  end
end
