defmodule Kylix.Auth.SignatureVerifier do
  @moduledoc """
  RSA-SHA256 signatures, PEM public-key loading, and canonical signing payloads.

  Transaction signatures cover `transaction_payload/4`. Validator endorsements
  cover `validator_payload/3`. Both payloads are length-prefixed and
  domain-separated. RSA-SHA256 hashes the payload once, matching
  `openssl dgst -sha256 -sign`. RSA moduli smaller than 2048 bits are rejected.
  """

  require Logger

  @tx_domain "kylix:tx:v1"
  @validator_domain "kylix:validator:v2"
  @min_rsa_bits 2048

  @doc """
  Canonical transaction payload: domain tag plus length-prefixed fields.

  Layout (big-endian 32-bit lengths, raw field bytes, no extra separators):

      "kylix:tx:v1"
      <> <<byte_size(subject)::unsigned-big-32, subject::binary>>
      <> <<byte_size(predicate)::unsigned-big-32, predicate::binary>>
      <> <<byte_size(object)::unsigned-big-32, object::binary>>
      <> <<byte_size(validator_id)::unsigned-big-32, validator_id::binary>>

  Accept-time is not part of the signed payload.
  """
  @spec transaction_payload(String.t(), String.t(), String.t(), String.t()) :: binary()
  def transaction_payload(subject, predicate, object, validator_id)
      when is_binary(subject) and is_binary(predicate) and is_binary(object) and
             is_binary(validator_id) do
    @tx_domain <>
      length_prefixed(subject) <>
      length_prefixed(predicate) <>
      length_prefixed(object) <>
      length_prefixed(validator_id)
  end

  @doc """
  Canonical validator-endorsement payload: domain tag plus length-prefixed
  new validator id, PEM public key, and endorsing `known_by` id.

      "kylix:validator:v2"
      <> <<byte_size(validator_id)::unsigned-big-32, validator_id::binary>>
      <> <<byte_size(pubkey_pem)::unsigned-big-32, pubkey_pem::binary>>
      <> <<byte_size(known_by)::unsigned-big-32, known_by::binary>>

  `pubkey_pem` is the exact PEM text submitted for the new validator.
  """
  @spec validator_payload(String.t(), String.t(), String.t()) :: binary()
  def validator_payload(validator_id, pubkey_pem, known_by)
      when is_binary(validator_id) and is_binary(pubkey_pem) and is_binary(known_by) do
    @validator_domain <>
      length_prefixed(validator_id) <>
      length_prefixed(pubkey_pem) <>
      length_prefixed(known_by)
  end

  @doc """
  SHA-256 digest of `transaction_payload/4`.

  Stored on accepted transactions. Signatures cover the payload, not this digest.
  """
  @spec transaction_digest(String.t(), String.t(), String.t(), String.t()) :: binary()
  def transaction_digest(subject, predicate, object, validator_id) do
    :crypto.hash(:sha256, transaction_payload(subject, predicate, object, validator_id))
  end

  @doc """
  Verifies a digital signature against the provided data and public key.

  `data` is the exact message that was signed (canonical payload bytes).
  RSA-SHA256 hashes `data` once.

  ## Returns

  - `:ok` if signature is valid
  - `{:error, reason}` otherwise
  """
  @spec verify(binary(), binary(), term()) :: :ok | {:error, atom()}
  def verify(data, signature, public_key)
      when is_binary(data) and is_binary(signature) do
    case decode_public_key(public_key) do
      {:ok, rsa_key} ->
        try do
          if :public_key.verify(data, :sha256, signature, rsa_key) do
            :ok
          else
            {:error, :invalid_signature}
          end
        rescue
          _ -> {:error, :verification_failed}
        end

      {:error, _} ->
        {:error, :verification_failed}
    end
  end

  def verify(_data, _signature, _public_key), do: {:error, :verification_failed}

  @doc """
  Signs data with the provided private key using RSA-SHA256 (single hash).
  """
  @spec sign(binary(), term()) :: binary()
  def sign(data, private_key) when is_binary(data) do
    :public_key.sign(data, :sha256, normalize_private_key(private_key))
  end

  @doc """
  Loads public keys from the configuration directory.

  Each regular `*.pub` file is PEM-decoded (`SubjectPublicKeyInfo` or
  `RSAPublicKey`). Malformed files are skipped and logged at error level.
  """
  @spec load_public_keys(String.t()) :: %{optional(String.t()) => tuple()}
  def load_public_keys(config_dir) do
    config_dir
    |> File.ls!()
    |> Enum.filter(fn file ->
      String.ends_with?(file, ".pub") and File.regular?(Path.join(config_dir, file))
    end)
    |> Enum.reduce(%{}, fn file, acc ->
      load_one_public_key(config_dir, file, acc)
    end)
  end

  @doc """
  Decodes a PEM, DER, or Erlang RSA public key into an `RSAPublicKey` record.
  """
  @spec decode_public_key(term()) :: {:ok, tuple()} | {:error, :invalid_public_key}
  def decode_public_key({:RSAPublicKey, n, e} = key) do
    accept_rsa_key(key, n, e)
  end

  def decode_public_key([e, n]) do
    with {:ok, e} <- rsa_int(e),
         {:ok, n} <- rsa_int(n) do
      accept_rsa_key({:RSAPublicKey, n, e}, n, e)
    else
      _ -> {:error, :invalid_public_key}
    end
  end

  def decode_public_key(pem) when is_binary(pem) do
    decode_pem_or_der(pem)
  end

  def decode_public_key(_other), do: {:error, :invalid_public_key}

  @doc """
  Encodes an RSA public key as SubjectPublicKeyInfo PEM.
  """
  @spec public_key_to_pem(term()) :: {:ok, String.t()} | {:error, :invalid_public_key}
  def public_key_to_pem(public_key) do
    case decode_public_key(public_key) do
      {:ok, rsa_key} ->
        entry = :public_key.pem_entry_encode(:SubjectPublicKeyInfo, rsa_key)
        {:ok, :public_key.pem_encode([entry])}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  DER SubjectPublicKeyInfo bytes for duplicate-key comparison.
  """
  @spec public_key_der(term()) :: {:ok, binary()} | {:error, :invalid_public_key}
  def public_key_der(public_key) do
    case decode_public_key(public_key) do
      {:ok, rsa_key} ->
        {:SubjectPublicKeyInfo, der, :not_encrypted} =
          :public_key.pem_entry_encode(:SubjectPublicKeyInfo, rsa_key)

        {:ok, der}

      {:error, reason} ->
        {:error, reason}
    end
  rescue
    _ -> {:error, :invalid_public_key}
  end

  @doc """
  Generates an RSA key pair for testing.

  ## Returns

  - `{:ok, {public_key, private_key}}` on success
  - `{:error, reason}` on failure
  """
  @spec generate_test_key_pair() :: {:ok, {tuple(), tuple()}}
  def generate_test_key_pair do
    private_key = :public_key.generate_key({:rsa, 2048, 65_537})
    {:RSAPrivateKey, _, n, e, d, p, q, e1, e2, c, _other} = private_key
    public_key = {:RSAPublicKey, n, e}
    # Keep a private key :public_key.sign/3 accepts.
    _ = {d, p, q, e1, e2, c}
    {:ok, {public_key, private_key}}
  end

  @doc """
  Standard Base64 decode of an HTTP `signature` field.
  """
  @spec decode_signature_base64(term()) :: {:ok, binary()} | {:error, :invalid_base64}
  def decode_signature_base64(signature) when is_binary(signature) do
    case Base.decode64(signature) do
      {:ok, raw} -> {:ok, raw}
      :error -> {:error, :invalid_base64}
    end
  end

  def decode_signature_base64(_signature), do: {:error, :invalid_base64}

  defp length_prefixed(field) when is_binary(field) do
    <<byte_size(field)::unsigned-big-32, field::binary>>
  end

  defp load_one_public_key(config_dir, file, acc) do
    validator_id = Path.rootname(file)
    path = Path.join(config_dir, file)

    case File.read(path) do
      {:ok, pem} ->
        case decode_public_key(pem) do
          {:ok, key} ->
            Map.put(acc, validator_id, key)

          {:error, reason} ->
            Logger.error("Failed to decode validator public key #{path}: #{inspect(reason)}")
            acc
        end

      {:error, reason} ->
        Logger.error("Failed to read validator public key #{path}: #{inspect(reason)}")
        acc
    end
  end

  defp decode_pem_or_der(bytes) do
    case :public_key.pem_decode(bytes) do
      [] -> decode_der(bytes)
      [entry] -> decode_single_pem_entry(entry)
      _multiple -> {:error, :invalid_public_key}
    end
  rescue
    _ -> {:error, :invalid_public_key}
  end

  defp decode_single_pem_entry(entry) do
    decoded = :public_key.pem_entry_decode(entry)

    case normalize_decoded_public_key(decoded) do
      {:ok, key} -> {:ok, key}
      _ -> {:error, :invalid_public_key}
    end
  rescue
    _ -> {:error, :invalid_public_key}
  end

  defp decode_der(bytes) do
    decoded =
      try do
        :public_key.der_decode(:SubjectPublicKeyInfo, bytes)
      rescue
        _ ->
          try do
            :public_key.der_decode(:RSAPublicKey, bytes)
          rescue
            _ -> nil
          end
      end

    case normalize_decoded_public_key(decoded) do
      {:ok, key} -> {:ok, key}
      _ -> {:error, :invalid_public_key}
    end
  end

  defp normalize_decoded_public_key({:RSAPublicKey, n, e}) when is_integer(n) and is_integer(e) do
    accept_rsa_key({:RSAPublicKey, n, e}, n, e)
  end

  defp normalize_decoded_public_key({:SubjectPublicKeyInfo, _alg, {:RSAPublicKey, n, e}})
       when is_integer(n) and is_integer(e) do
    accept_rsa_key({:RSAPublicKey, n, e}, n, e)
  end

  defp normalize_decoded_public_key({:SubjectPublicKeyInfo, _alg, key_bits})
       when is_binary(key_bits) do
    case :public_key.der_decode(:RSAPublicKey, key_bits) do
      {:RSAPublicKey, n, e} -> accept_rsa_key({:RSAPublicKey, n, e}, n, e)
      _ -> nil
    end
  rescue
    _ -> nil
  end

  defp normalize_decoded_public_key(_other), do: nil

  defp normalize_private_key({:RSAPrivateKey, _, _, _, _, _, _, _, _, _, _} = key), do: key

  defp normalize_private_key([e, n, d]) do
    {:RSAPrivateKey, :"two-prime", rsa_int!(n), rsa_int!(e), rsa_int!(d), 0, 0, 0, 0, 0,
     :asn1_NOVALUE}
  end

  defp normalize_private_key([e, n, d, p, q, e1, e2, c]) do
    {:RSAPrivateKey, :"two-prime", rsa_int!(n), rsa_int!(e), rsa_int!(d), rsa_int!(p),
     rsa_int!(q), rsa_int!(e1), rsa_int!(e2), rsa_int!(c), :asn1_NOVALUE}
  end

  defp normalize_private_key(other), do: other

  defp rsa_int(value) when is_integer(value), do: {:ok, value}
  defp rsa_int(value) when is_binary(value), do: {:ok, :binary.decode_unsigned(value)}
  defp rsa_int(_value), do: :error

  defp rsa_int!(value) do
    {:ok, int} = rsa_int(value)
    int
  end

  defp accept_rsa_key(key, n, e) when is_integer(n) and is_integer(e) and n > 0 and e > 0 do
    if rsa_modulus_bits(n) >= @min_rsa_bits do
      {:ok, key}
    else
      {:error, :invalid_public_key}
    end
  end

  defp accept_rsa_key(_key, _n, _e), do: {:error, :invalid_public_key}

  defp rsa_modulus_bits(n) when is_integer(n) and n > 0 do
    n |> :binary.encode_unsigned() |> bit_size()
  end
end
