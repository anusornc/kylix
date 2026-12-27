# Write a canonical Kylix signing payload to a file.
#
# Transaction:
#   elixir scripts/write_signing_payload.exs tx SUBJECT PREDICATE OBJECT VALIDATOR_ID OUT
#
# Validator endorsement:
#   elixir scripts/write_signing_payload.exs validator NEW_ID PUBKEY_PEM_PATH KNOWN_BY OUT
#
# Payload layouts are documented in README.md.

defmodule Kylix.Scripts.WriteSigningPayload do
  @moduledoc false

  def main(["tx", subject, predicate, object, validator_id, out]) do
    payload =
      "kylix:tx:v1" <>
        lp(subject) <>
        lp(predicate) <>
        lp(object) <>
        lp(validator_id)

    File.write!(out, payload)
  end

  def main(["validator", validator_id, pem_path, known_by, out]) do
    pem = File.read!(pem_path)

    payload =
      "kylix:validator:v2" <>
        lp(validator_id) <>
        lp(pem) <>
        lp(known_by)

    File.write!(out, payload)
  end

  def main(_args) do
    IO.puts(:stderr, """
    usage:
      elixir scripts/write_signing_payload.exs tx SUBJECT PREDICATE OBJECT VALIDATOR_ID OUT
      elixir scripts/write_signing_payload.exs validator NEW_ID PUBKEY_PEM_PATH KNOWN_BY OUT
    """)

    System.halt(1)
  end

  defp lp(field) when is_binary(field) do
    <<byte_size(field)::unsigned-big-32, field::binary>>
  end
end

Kylix.Scripts.WriteSigningPayload.main(System.argv())
