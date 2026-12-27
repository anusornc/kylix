defmodule Kylix.Auth.SignatureVerifierTest do
  use ExUnit.Case
  alias Kylix.Auth.SignatureVerifier

  setup do
    tmp =
      Path.join(System.tmp_dir!(), "kylix-sig-#{System.unique_integer([:positive, :monotonic])}")

    File.mkdir_p!(tmp)

    on_exit(fn ->
      File.rm_rf!(tmp)
    end)

    {:ok, tmp: tmp}
  end

  describe "transaction_payload/4 and transaction_digest/4" do
    test "creates deterministic hashes for same input" do
      hash1 = SignatureVerifier.transaction_digest("Alice", "knows", "Bob", "validator1")
      hash2 = SignatureVerifier.transaction_digest("Alice", "knows", "Bob", "validator1")

      assert hash1 == hash2
      assert is_binary(hash1)
      assert byte_size(hash1) == 32
    end

    test "produces different hashes for different inputs" do
      hash1 = SignatureVerifier.transaction_digest("Alice", "knows", "Bob", "validator1")
      hash2 = SignatureVerifier.transaction_digest("Bob", "knows", "Bob", "validator1")
      hash3 = SignatureVerifier.transaction_digest("Alice", "likes", "Bob", "validator1")
      hash4 = SignatureVerifier.transaction_digest("Alice", "knows", "Charlie", "validator1")
      hash5 = SignatureVerifier.transaction_digest("Alice", "knows", "Bob", "validator2")

      hashes = [hash1, hash2, hash3, hash4, hash5]
      unique_hashes = Enum.uniq(hashes)
      assert length(unique_hashes) == length(hashes)
    end

    test "does not change when accept-time would have moved" do
      hash1 = SignatureVerifier.transaction_digest("Alice", "knows", "Bob", "validator1")
      Process.sleep(10)
      hash2 = SignatureVerifier.transaction_digest("Alice", "knows", "Bob", "validator1")
      assert hash1 == hash2
    end

    test "old pipe-delimited collision no longer hashes equal" do
      left = SignatureVerifier.transaction_digest("a|b", "c", "d", "v_col")
      right = SignatureVerifier.transaction_digest("a", "b|c", "d", "v_col")
      refute left == right

      left_payload = SignatureVerifier.transaction_payload("a|b", "c", "d", "v_col")
      right_payload = SignatureVerifier.transaction_payload("a", "b|c", "d", "v_col")
      refute left_payload == right_payload
    end

    test "payload is domain-separated and length-prefixed" do
      payload = SignatureVerifier.transaction_payload("a", "b", "c", "v")

      assert payload ==
               "kylix:tx:v1" <>
                 <<1::unsigned-big-32, "a">> <>
                 <<1::unsigned-big-32, "b">> <>
                 <<1::unsigned-big-32, "c">> <>
                 <<1::unsigned-big-32, "v">>
    end
  end

  describe "validator_payload/3" do
    test "payload is domain-separated and length-prefixed" do
      pem = "-----BEGIN PUBLIC KEY-----\nMIIB\n-----END PUBLIC KEY-----\n"
      payload = SignatureVerifier.validator_payload("n1", pem, "boot")

      assert payload ==
               "kylix:validator:v2" <>
                 <<2::unsigned-big-32, "n1">> <>
                 <<byte_size(pem)::unsigned-big-32, pem::binary>> <>
                 <<4::unsigned-big-32, "boot">>
    end
  end

  describe "verify/3" do
    test "accepts a signature that matches the data and public key" do
      {:ok, {public_key, private_key}} = SignatureVerifier.generate_test_key_pair()
      data = "test transaction data"
      signature = SignatureVerifier.sign(data, private_key)

      assert :ok = SignatureVerifier.verify(data, signature, public_key)
    end

    test "rejects a signature over different data" do
      {:ok, {public_key, private_key}} = SignatureVerifier.generate_test_key_pair()
      signature = SignatureVerifier.sign("original", private_key)

      assert {:error, :invalid_signature} =
               SignatureVerifier.verify("altered", signature, public_key)
    end

    test "rejects dummy signature and key material" do
      result = SignatureVerifier.verify("test data", "dummy signature", "dummy key")
      assert {:error, _reason} = result
    end

    test "verify handles exceptions gracefully" do
      result = SignatureVerifier.verify("test data", <<1, 2, 3>>, <<4, 5, 6>>)
      assert {:error, :verification_failed} = result
    end

    test "rejects a signature from the wrong key" do
      {:ok, {public_key, _private_key}} = SignatureVerifier.generate_test_key_pair()
      {:ok, {_other_pub, other_priv}} = SignatureVerifier.generate_test_key_pair()
      signature = SignatureVerifier.sign("payload", other_priv)

      assert {:error, :invalid_signature} =
               SignatureVerifier.verify("payload", signature, public_key)
    end

    test "rejects a tampered subject/predicate/object/validator triple" do
      {:ok, {public_key, private_key}} = SignatureVerifier.generate_test_key_pair()
      payload = SignatureVerifier.transaction_payload("s", "p", "o", "v")
      signature = SignatureVerifier.sign(payload, private_key)

      tampered = SignatureVerifier.transaction_payload("s", "p", "o-tampered", "v")

      assert {:error, :invalid_signature} =
               SignatureVerifier.verify(tampered, signature, public_key)
    end

    test "accepts a standard OpenSSL RSA-SHA256 signature", %{tmp: tmp} do
      key_path = Path.join(tmp, "ossl.key")
      pub_path = Path.join(tmp, "ossl.pub")
      payload_path = Path.join(tmp, "payload.bin")
      sig_path = Path.join(tmp, "payload.sig")

      payload =
        SignatureVerifier.transaction_payload("entity:ossl", "prov:used", "entity:x", "v1")

      File.write!(payload_path, payload)

      {_, 0} = System.cmd("openssl", ["genrsa", "-out", key_path, "2048"], stderr_to_stdout: true)

      {_, 0} =
        System.cmd("openssl", ["rsa", "-in", key_path, "-pubout", "-out", pub_path],
          stderr_to_stdout: true
        )

      {_, 0} =
        System.cmd(
          "openssl",
          ["dgst", "-sha256", "-sign", key_path, "-out", sig_path, payload_path],
          stderr_to_stdout: true
        )

      pem = File.read!(pub_path)
      signature = File.read!(sig_path)
      assert :ok = SignatureVerifier.verify(payload, signature, pem)
    end
  end

  describe "generate_test_key_pair/0" do
    test "generates a valid RSA key pair" do
      result = SignatureVerifier.generate_test_key_pair()

      assert {:ok, {public_key, private_key}} = result
      assert is_list(public_key) or is_binary(public_key) or is_tuple(public_key)
      assert is_list(private_key) or is_binary(private_key) or is_tuple(private_key)
    end
  end

  describe "sign/2" do
    test "creates a signature using the private key" do
      {:ok, {public_key, private_key}} = SignatureVerifier.generate_test_key_pair()
      data = "test transaction data"
      signature = SignatureVerifier.sign(data, private_key)

      assert is_binary(signature)
      assert :ok = SignatureVerifier.verify(data, signature, public_key)
    end
  end

  describe "load_public_keys/1" do
    test "loads and decodes real PEM public keys from disk", %{tmp: tmp} do
      {:ok, {pub1, priv1}} = SignatureVerifier.generate_test_key_pair()
      {:ok, {pub2, _priv2}} = SignatureVerifier.generate_test_key_pair()
      {:ok, pem1} = SignatureVerifier.public_key_to_pem(pub1)
      {:ok, pem2} = SignatureVerifier.public_key_to_pem(pub2)
      File.write!(Path.join(tmp, "validator1.pub"), pem1)
      File.write!(Path.join(tmp, "validator2.pub"), pem2)

      keys = SignatureVerifier.load_public_keys(tmp)

      assert Map.has_key?(keys, "validator1")
      assert Map.has_key?(keys, "validator2")

      payload = "disk-key-payload"
      signature = SignatureVerifier.sign(payload, priv1)
      assert :ok = SignatureVerifier.verify(payload, signature, keys["validator1"])
    end

    test "loads PKCS#1 RSA PUBLIC KEY PEM files", %{tmp: tmp} do
      key_path = Path.join(tmp, "pkcs1.key")
      pub_path = Path.join(tmp, "pkcs1.pub")

      {_, 0} = System.cmd("openssl", ["genrsa", "-out", key_path, "2048"], stderr_to_stdout: true)

      {_, 0} =
        System.cmd("openssl", ["rsa", "-in", key_path, "-RSAPublicKey_out", "-out", pub_path],
          stderr_to_stdout: true
        )

      File.cp!(pub_path, Path.join(tmp, "pkcs1_validator.pub"))
      keys = SignatureVerifier.load_public_keys(tmp)
      assert Map.has_key?(keys, "pkcs1_validator")
    end

    test "returns empty map for empty directory", %{tmp: tmp} do
      empty_dir = Path.join(tmp, "empty")
      File.mkdir_p!(empty_dir)
      assert SignatureVerifier.load_public_keys(empty_dir) == %{}
    end

    test "ignores non-pub files", %{tmp: tmp} do
      {:ok, {pub, _priv}} = SignatureVerifier.generate_test_key_pair()
      {:ok, pem} = SignatureVerifier.public_key_to_pem(pub)
      File.write!(Path.join(tmp, "validator1.pub"), pem)
      File.write!(Path.join(tmp, "validator2.txt"), pem)
      File.write!(Path.join(tmp, "validator3.key"), pem)

      keys = SignatureVerifier.load_public_keys(tmp)
      assert Map.keys(keys) == ["validator1"]
    end

    test "ignores a directory named like a .pub file", %{tmp: tmp} do
      {:ok, {pub, _priv}} = SignatureVerifier.generate_test_key_pair()
      {:ok, pem} = SignatureVerifier.public_key_to_pem(pub)
      File.mkdir_p!(Path.join(tmp, "not_a_key.pub"))
      File.write!(Path.join(tmp, "validator1.pub"), pem)

      keys = SignatureVerifier.load_public_keys(tmp)
      assert Map.keys(keys) == ["validator1"]
    end

    test "skips malformed PEM and logs an error", %{tmp: tmp} do
      File.write!(Path.join(tmp, "bad.pub"), "not-a-pem-key")
      {:ok, {pub, _priv}} = SignatureVerifier.generate_test_key_pair()
      {:ok, pem} = SignatureVerifier.public_key_to_pem(pub)
      File.write!(Path.join(tmp, "good.pub"), pem)

      log =
        ExUnit.CaptureLog.capture_log(fn ->
          keys = SignatureVerifier.load_public_keys(tmp)
          send(self(), {:keys, keys})
        end)

      assert_received {:keys, keys}
      assert Map.keys(keys) == ["good"]
      assert log =~ "Failed to decode validator public key"
      assert log =~ "bad.pub"
    end
  end
end
