defmodule Kylix.Query.SparqlCombinators do
  @moduledoc false

  import NimbleParsec

  @pn_chars_base [
    ?A..?Z,
    ?a..?z,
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
    0xFDF0..0xFFFD
  ]

  @varname_chars @pn_chars_base ++
                   [?_, ?0..?9, 0xB7, 0x300..0x36F, 0x203F..0x2040]

  @local_chars @varname_chars ++ [?-]

  @iri_chars [
    not: ?<,
    not: ?>,
    not: ?",
    not: ?{,
    not: ?},
    not: ?|,
    not: ?^,
    not: ?`,
    not: ?\\,
    not: 0x00..0x20
  ]

  def whitespace do
    ascii_string([?\s, ?\n, ?\r, ?\t], min: 1)
  end

  def optional_whitespace do
    ascii_string([?\s, ?\n, ?\r, ?\t], min: 0)
  end

  def ci_kw(word) when is_binary(word) do
    word
    |> String.upcase()
    |> String.to_charlist()
    |> Enum.map(&ci_char/1)
    |> Enum.reduce(&concat(&2, &1))
    |> lookahead_not(ascii_char([?A..?Z, ?a..?z, ?0..?9, ?_]))
  end

  def variable do
    ignore(string("?"))
    |> utf8_string(@varname_chars, min: 1)
    |> unwrap_and_tag(:variable)
  end

  def quoted do
    ignore(string("\""))
    |> repeat(
      choice([
        string("\\") |> utf8_string([], 1),
        utf8_string([not: ?", not: ?\\, not: ?\n, not: ?\r], 1)
      ])
    )
    |> ignore(string("\""))
    |> reduce({Enum, :join, []})
    |> unwrap_and_tag(:quoted_raw)
  end

  def iri do
    ignore(string("<"))
    |> utf8_string(@iri_chars, min: 0)
    |> ignore(string(">"))
    |> unwrap_and_tag(:iri)
  end

  def curie do
    choice([
      string("prov"),
      string("epcis"),
      string("cbv"),
      string("gs1"),
      string("rdf")
    ])
    |> ignore(string(":"))
    |> concat(utf8_string(@local_chars, min: 1))
    |> tag(:curie)
  end

  def integer_literal do
    ascii_string([?0..?9], min: 1)
  end

  defp ci_char(char) when char in ?A..?Z, do: ascii_char([char, char + 32])
  defp ci_char(char), do: ascii_char([char])
end
