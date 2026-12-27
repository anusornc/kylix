defmodule Kylix.ValidatorAuthTest do
  use ExUnit.Case, async: false

  alias Kylix.Auth.SignatureVerifier
  alias Kylix.Test.App
  alias Kylix.Test.Attester
  alias Kylix.Test.BootValidator

  setup do
    App.restart()
    :ok
  end

  test "rejects adding a validator without a valid endorsement signature" do
    {public_key, _private_key} = Attester.generate_keys()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)

    assert {:error, :invalid_signature} =
             Kylix.add_validator("unsigned_agent", pem, "integration_validator", <<0, 1, 2>>)

    refute "unsigned_agent" in Kylix.get_validators()
  end

  test "rejects overwriting an existing validator id" do
    {public_key, _private_key} = Attester.generate_keys()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)
    signature = BootValidator.endorse!("integration_validator", pem)

    assert {:error, :validator_already_exists} =
             Kylix.add_validator("integration_validator", pem, "integration_validator", signature)

    keys = SignatureVerifier.load_public_keys("config/validators")
    {:ok, boot_key} = SignatureVerifier.decode_public_key(BootValidator.public_pem!())
    assert keys["integration_validator"] == boot_key
  end

  test "rejects a duplicate public key under a new id" do
    {public_key, _private_key} = Attester.generate_keys()
    attester = Attester.seed("dup_key_source", public_key)
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)
    signature = BootValidator.endorse!("dup_key_clone", pem)

    assert {:error, :duplicate_public_key} =
             Kylix.add_validator("dup_key_clone", pem, "integration_validator", signature)

    assert attester in Kylix.get_validators()
    refute "dup_key_clone" in Kylix.get_validators()
  end

  test "rejects an unknown endorser" do
    {public_key, _private_key} = Attester.generate_keys()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)

    assert {:error, :unknown_validator} =
             Kylix.add_validator("orphan_agent", pem, "no_such_validator", <<0>>)
  end

  test "rejects a non-binary validator id and a non-binary signature" do
    {public_key, _private_key} = Attester.generate_keys()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)

    assert {:error, :invalid_validator_id} =
             Kylix.add_validator(123, pem, "integration_validator", <<0>>)

    assert {:error, :invalid_signature} =
             Kylix.add_validator("sig_not_binary", pem, "integration_validator", :not_a_sig)
  end

  test "accepts an Erlang RSA public key term by encoding it to PEM first" do
    {public_key, _private_key} = Attester.generate_keys()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)
    signature = BootValidator.endorse!("term_key_agent", pem)

    assert {:ok, "term_key_agent"} =
             Kylix.add_validator("term_key_agent", public_key, "integration_validator", signature)
  end

  test "rejects a non-binary RDF field" do
    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("nonbin_attester", public_key)
    payload = SignatureVerifier.transaction_payload("subject", "predicate", "object", attester)
    signature = SignatureVerifier.sign(payload, private_key)

    assert {:error, :invalid_subject} =
             Kylix.add_transaction(nil, "predicate", "object", attester, signature)
  end

  test "rejects an invalid public key" do
    signature = BootValidator.endorse!("bad_key_agent", "not-a-pem")

    assert {:error, :invalid_public_key} =
             Kylix.add_validator("bad_key_agent", "not-a-pem", "integration_validator", signature)
  end

  test "persists an endorsed validator across restart" do
    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("persist_agent", public_key)
    assert File.regular?("config/validators/persist_agent.pub")

    App.restart_preserving_validators()

    assert attester in Kylix.get_validators()

    payload =
      SignatureVerifier.transaction_payload("entity:persist", "prov:used", "entity:src", attester)

    signature = SignatureVerifier.sign(payload, private_key)

    assert {:ok, _tx} =
             Kylix.add_transaction(
               "entity:persist",
               "prov:used",
               "entity:src",
               attester,
               signature
             )
  end

  test "rejects whitespace-only subject, predicate, and object" do
    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("ws_attester", public_key)

    for {s, p, o, error} <- [
          {"   ", "predicate", "object", :invalid_subject},
          {"subject", "\t", "object", :invalid_predicate},
          {"subject", "predicate", "  \n", :invalid_object}
        ] do
      payload = SignatureVerifier.transaction_payload(s, p, o, attester)
      signature = SignatureVerifier.sign(payload, private_key)
      assert {:error, ^error} = Kylix.add_transaction(s, p, o, attester, signature)
    end
  end

  test "pipe-delimiter collision cannot replay a signature onto a different triple" do
    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("pipe_attester", public_key)

    payload = SignatureVerifier.transaction_payload("a|b", "c", "d", attester)
    signature = SignatureVerifier.sign(payload, private_key)

    assert {:ok, _} = Kylix.add_transaction("a|b", "c", "d", attester, signature)

    assert {:error, :invalid_signature} =
             Kylix.add_transaction("a", "b|c", "d", attester, signature)
  end
end
