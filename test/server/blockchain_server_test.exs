defmodule Kylix.BlockchainServerTest do
  use ExUnit.Case
  alias Kylix.BlockchainServer
  import Kylix.Auth.SignatureVerifier

  alias Kylix.Auth.SignatureVerifier
  alias Kylix.Test.App
  alias Kylix.Test.Attester
  alias Kylix.Test.BootValidator

  setup do
    App.restart()

    {public_key, private_key} = Attester.generate_keys()
    {public_key2, private_key2} = Attester.generate_keys()
    attester = Attester.seed("attester1", public_key)
    attester2 = Attester.seed("attester2", public_key2)

    {:ok,
     private_key: private_key,
     private_key2: private_key2,
     public_key: public_key,
     attester: attester,
     attester2: attester2}
  end

  describe "transaction operations" do
    test "add_transaction with valid validator", %{
      private_key: private_key,
      attester: attester
    } do
      payload = transaction_payload("subject1", "predicate1", "object1", attester)
      signature = sign(payload, private_key)

      assert {:ok, tx_id} =
               BlockchainServer.add_transaction(
                 "subject1",
                 "predicate1",
                 "object1",
                 attester,
                 signature
               )

      assert is_binary(tx_id)
    end

    test "add_transaction with invalid validator", %{private_key: private_key} do
      payload = transaction_payload("subject1", "predicate1", "object1", "unknown_agent")
      signature = sign(payload, private_key)

      assert {:error, :unknown_validator} =
               BlockchainServer.add_transaction(
                 "subject1",
                 "predicate1",
                 "object1",
                 "unknown_agent",
                 signature
               )
    end

    test "add_transaction with invalid signature", %{
      private_key: private_key,
      attester: attester
    } do
      other_payload = transaction_payload("other_subject", "predicate1", "object1", attester)
      bad_signature = sign(other_payload, private_key)

      assert {:error, :invalid_signature} =
               BlockchainServer.add_transaction(
                 "subject1",
                 "predicate1",
                 "object1",
                 attester,
                 bad_signature
               )
    end

    test "multiple transactions from different validators", %{
      private_key: private_key,
      private_key2: private_key2,
      attester: attester,
      attester2: attester2
    } do
      payload1 = transaction_payload("subject1", "predicate1", "object1", attester)
      signature1 = sign(payload1, private_key)

      assert {:ok, tx_id1} =
               BlockchainServer.add_transaction(
                 "subject1",
                 "predicate1",
                 "object1",
                 attester,
                 signature1
               )

      payload2 = transaction_payload("subject2", "predicate1", "object2", attester2)
      signature2 = sign(payload2, private_key2)

      assert {:ok, tx_id2} =
               BlockchainServer.add_transaction(
                 "subject2",
                 "predicate1",
                 "object2",
                 attester2,
                 signature2
               )

      assert tx_id1 != tx_id2
    end
  end

  describe "validator operations" do
    test "boot roster is file-backed names not a Mix.env plant" do
      validators = BlockchainServer.get_validators()
      assert is_list(validators)
      assert "integration_validator" in validators
      refute "agent1" in validators
      refute "agent2" in validators
    end

    test "add_validator with valid existing validator" do
      on_exit(fn -> File.rm("config/validators/added_agent.pub") end)

      {public_key, _private_key} = Attester.generate_keys()
      {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)
      signature = BootValidator.endorse!("added_agent", pem)

      assert {:ok, "added_agent"} =
               BlockchainServer.add_validator(
                 "added_agent",
                 pem,
                 "integration_validator",
                 signature
               )

      validators = BlockchainServer.get_validators()
      assert "added_agent" in validators
    end

    test "add_validator with unknown validator" do
      assert {:error, :unknown_validator} =
               BlockchainServer.add_validator(
                 "added_agent",
                 "pubkey123",
                 "unknown_agent",
                 <<0>>
               )
    end
  end
end
