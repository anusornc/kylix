defmodule KylixTest do
  use ExUnit.Case
  import Kylix.Auth.SignatureVerifier

  alias Kylix.Test.App
  alias Kylix.Test.Attester

  setup do
    App.restart()

    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("attester1", public_key)

    {:ok, private_key: private_key, public_key: public_key, attester: attester}
  end

  describe "signed Transaction accept" do
    test "accepts a correctly signed Transaction from a member Validator" do
      {member_pub, member_priv} = Attester.generate_keys()
      Attester.seed("member_attester", member_pub)

      subject = "subject-member"
      predicate = "predicate"
      object = "object"
      payload = transaction_payload(subject, predicate, object, "member_attester")
      signature = sign(payload, member_priv)

      assert {:ok, tx_id} =
               Kylix.add_transaction(subject, predicate, object, "member_attester", signature)

      assert is_binary(tx_id)
    end

    test "signature still verifies after accept-time moves" do
      {public_key, private_key} = Attester.generate_keys()
      Attester.seed("clock_attester", public_key)

      subject = "subject-clock"
      predicate = "predicate"
      object = "object"
      payload = transaction_payload(subject, predicate, object, "clock_attester")
      signature = sign(payload, private_key)

      Process.sleep(10)

      assert {:ok, _tx_id} =
               Kylix.add_transaction(subject, predicate, object, "clock_attester", signature)
    end

    test "rejects a Transaction whose signature does not match the statement" do
      {public_key, private_key} = Attester.generate_keys()
      Attester.seed("bad_sig_attester", public_key)

      subject = "subject-good"
      predicate = "predicate"
      object = "object"
      other_payload = transaction_payload("subject-other", predicate, object, "bad_sig_attester")
      bad_signature = sign(other_payload, private_key)

      assert {:error, :invalid_signature} =
               Kylix.add_transaction(
                 subject,
                 predicate,
                 object,
                 "bad_sig_attester",
                 bad_signature
               )
    end
  end

  describe "add transaction with valid validator and signature" do
    test "add transaction with valid validator and signature", %{
      private_key: private_key,
      attester: attester
    } do
      unique_subject = "subject-#{System.monotonic_time()}"
      payload = transaction_payload(unique_subject, "predicate", "object", attester)
      signature = sign(payload, private_key)

      assert {:ok, tx_id} =
               Kylix.add_transaction(unique_subject, "predicate", "object", attester, signature)

      assert is_binary(tx_id)
    end
  end

  describe "add transaction with invalid validator" do
    test "add transaction with invalid validator", %{private_key: private_key} do
      payload = transaction_payload("subject", "predicate", "object", "unknown_agent")
      signature = sign(payload, private_key)

      assert {:error, :unknown_validator} =
               Kylix.add_transaction("subject", "predicate", "object", "unknown_agent", signature)
    end
  end

  describe "one roster; the named Validator attests" do
    test "after vouching, a correctly signed Transaction from the new Validator is accepted" do
      {public_key, private_key} = Attester.generate_keys()
      vouched = Attester.seed("vouched_attester", public_key)

      subject = "subject-vouched"
      predicate = "predicate"
      object = "object"
      payload = transaction_payload(subject, predicate, object, vouched)
      signature = sign(payload, private_key)

      assert {:ok, tx_id} =
               Kylix.add_transaction(subject, predicate, object, vouched, signature)

      assert is_binary(tx_id)
    end

    test "get_validators lists the Validator add_validator wrote" do
      {public_key, private_key} = Attester.generate_keys()
      vouched = Attester.seed("listed_attester", public_key)

      validators = Kylix.get_validators()
      refute validators == []
      assert vouched in validators

      subject = "subject-listed"
      predicate = "predicate"
      object = "object"
      payload = transaction_payload(subject, predicate, object, vouched)
      signature = sign(payload, private_key)

      assert {:ok, _tx_id} =
               Kylix.add_transaction(subject, predicate, object, vouched, signature)
    end

    test "a member Validator can attest more than once" do
      {public_key, private_key} = Attester.generate_keys()
      member = Attester.seed("repeat_attester", public_key)

      first_payload = transaction_payload("subject-repeat-1", "predicate", "object", member)
      first_signature = sign(first_payload, private_key)

      assert {:ok, _tx1} =
               Kylix.add_transaction(
                 "subject-repeat-1",
                 "predicate",
                 "object",
                 member,
                 first_signature
               )

      second_payload = transaction_payload("subject-repeat-2", "predicate", "object", member)
      second_signature = sign(second_payload, private_key)

      assert {:ok, _tx2} =
               Kylix.add_transaction(
                 "subject-repeat-2",
                 "predicate",
                 "object",
                 member,
                 second_signature
               )
    end
  end
end
