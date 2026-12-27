defmodule Kylix.Auth.SignatureVerifierCoverageTest do
  use ExUnit.Case
  alias Kylix.Auth.SignatureVerifier

  test "verify rejects non-binary inputs" do
    assert {:error, :verification_failed} = SignatureVerifier.verify(:data, "sig", "key")
  end

  test "verify rejects a signature that does not match" do
    {:ok, {public_key, _private_key}} = SignatureVerifier.generate_test_key_pair()
    assert {:error, :invalid_signature} = SignatureVerifier.verify("data", "short", public_key)
  end

  test "decode_public_key accepts [e, n] lists and rejects other terms" do
    {:ok, {{:RSAPublicKey, n, e} = key, _priv}} = SignatureVerifier.generate_test_key_pair()
    assert {:ok, ^key} = SignatureVerifier.decode_public_key([e, n])
    assert {:error, :invalid_public_key} = SignatureVerifier.decode_public_key(:not_a_key)
  end

  test "public_key_to_pem and public_key_der reject invalid keys" do
    assert {:error, :invalid_public_key} = SignatureVerifier.public_key_to_pem("nope")
    assert {:error, :invalid_public_key} = SignatureVerifier.public_key_der("nope")
  end

  test "decode_signature_base64 rejects non-binaries" do
    assert {:error, :invalid_base64} = SignatureVerifier.decode_signature_base64(nil)
  end

  test "decode_public_key rejects RSA moduli smaller than 2048 bits" do
    private_key = :public_key.generate_key({:rsa, 1024, 65_537})
    {:RSAPrivateKey, _, n, e, _, _, _, _, _, _, _} = private_key

    assert {:error, :invalid_public_key} =
             SignatureVerifier.decode_public_key({:RSAPublicKey, n, e})
  end

  test "decode_public_key accepts DER SubjectPublicKeyInfo and RSAPublicKey" do
    {:ok, {public_key, _priv}} = SignatureVerifier.generate_test_key_pair()
    {:ok, der} = SignatureVerifier.public_key_der(public_key)
    assert {:ok, decoded} = SignatureVerifier.decode_public_key(der)
    {:ok, ^decoded} = SignatureVerifier.decode_public_key(public_key)

    {:RSAPublicKey, n, e} = public_key
    rsa_der = :public_key.der_encode(:RSAPublicKey, {:RSAPublicKey, n, e})
    assert {:ok, ^public_key} = SignatureVerifier.decode_public_key(rsa_der)
  end

  test "sign accepts legacy :crypto RSA private-key lists" do
    {public_key, private_key} = :crypto.generate_key(:rsa, {2048, 65_537})
    signature = SignatureVerifier.sign("legacy-list", private_key)
    assert :ok = SignatureVerifier.verify("legacy-list", signature, public_key)
  end
end
