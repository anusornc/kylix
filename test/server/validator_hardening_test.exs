defmodule Kylix.ValidatorHardeningTest do
  use ExUnit.Case, async: false

  alias Kylix.API.Router
  alias Kylix.Auth.SignatureVerifier
  alias Kylix.Test.App
  alias Kylix.Test.Attester
  alias Kylix.Test.BootValidator

  @invalid_ids [
    "../x",
    "../../etc/x",
    "/tmp/x",
    "a/b",
    ".",
    "..",
    "",
    <<0>>,
    "foo\\bar",
    String.duplicate("a", 65),
    "CON",
    "nul",
    "Aux",
    "com1",
    "LPT1"
  ]

  setup do
    App.restart()
    :ok
  end

  test "rejects RSA public keys smaller than 2048 bits" do
    for bits <- [512, 1024] do
      pem = small_public_pem(bits)
      signature = BootValidator.endorse!("small_#{bits}", pem)

      assert {:error, :invalid_public_key} =
               Kylix.add_validator("small_#{bits}", pem, "integration_validator", signature)

      refute "small_#{bits}" in Kylix.get_validators()
      refute File.exists?("config/validators/small_#{bits}.pub")
    end
  end

  test "rejects a PEM blob with more than one public-key block" do
    {pub1, _} = Attester.generate_keys()
    {pub2, _} = Attester.generate_keys()
    {:ok, pem1} = SignatureVerifier.public_key_to_pem(pub1)
    {:ok, pem2} = SignatureVerifier.public_key_to_pem(pub2)
    pem = pem1 <> pem2
    signature = BootValidator.endorse!("multi_pem", pem)

    assert {:error, :invalid_public_key} =
             Kylix.add_validator("multi_pem", pem, "integration_validator", signature)
  end

  test "does not follow a pre-created temp symlink or a final-path symlink" do
    dir = "config/validators"
    outside = Path.join(System.tmp_dir!(), "kylix-symlink-#{System.unique_integer([:positive])}")
    File.write!(outside, "do-not-clobber")

    on_exit(fn ->
      File.rm(outside)
      File.rm(Path.join(dir, "symlink_agent.pub"))
      File.rm(Path.join(dir, "symlink_agent.pub.tmp"))
      File.rm(Path.join(dir, "final_symlink.pub"))
    end)

    File.ln_s!(outside, Path.join(dir, "symlink_agent.pub.tmp"))

    {public_key, _private_key} = Attester.generate_keys()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)
    signature = BootValidator.endorse!("symlink_agent", pem)

    assert {:ok, "symlink_agent"} =
             Kylix.add_validator("symlink_agent", pem, "integration_validator", signature)

    assert File.read!(outside) == "do-not-clobber"
    assert File.regular?(Path.join(dir, "symlink_agent.pub"))
    refute match?({:ok, %{type: :symlink}}, File.lstat(Path.join(dir, "symlink_agent.pub")))

    File.ln_s!(outside, Path.join(dir, "final_symlink.pub"))
    {public_key2, _} = Attester.generate_keys()
    {:ok, pem2} = SignatureVerifier.public_key_to_pem(public_key2)
    signature2 = BootValidator.endorse!("final_symlink", pem2)

    assert {:error, :persist_failed} =
             Kylix.add_validator("final_symlink", pem2, "integration_validator", signature2)

    assert File.read!(outside) == "do-not-clobber"
    refute "final_symlink" in Kylix.get_validators()
  end

  test "rejects path-traversal, reserved, and malformed validator ids without writing files" do
    {public_key, _private_key} = Attester.generate_keys()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)

    for id <- @invalid_ids do
      signature =
        if is_binary(id) and id != "" do
          BootValidator.endorse!(id, pem)
        else
          <<0>>
        end

      assert {:error, :invalid_validator_id} =
               Kylix.add_validator(id, pem, "integration_validator", signature)
    end

    written =
      "config/validators"
      |> File.ls!()
      |> Enum.filter(&String.ends_with?(&1, ".pub"))

    assert written == ["integration_validator.pub"]
    refute File.exists?("/tmp/x.pub")
    refute File.exists?("etc/x.pub")
  end

  test "HTTP POST /validators rejects a traversal id with 4xx and writes nothing" do
    {public_key, _private_key} = Attester.generate_keys()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)
    signature = BootValidator.endorse!("../x", pem)

    conn =
      Plug.Test.conn(:post, "/validators", %{
        "validator_id" => "../x",
        "pubkey" => pem,
        "known_by" => "integration_validator",
        "signature" => Base.encode64(signature)
      })
      |> Plug.Conn.put_req_header("content-type", "application/json")
      |> Router.call(Router.init([]))

    assert conn.status in 400..499
    refute File.exists?("config/validators/../x.pub")
    refute File.exists?("x.pub")
  end

  test "endorsed validators survive a BlockchainServer crash and can still sign" do
    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("crash_agent", public_key)

    pid = Process.whereis(Kylix.BlockchainServer)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, _reason}, 1_000

    wait_for_server()

    assert attester in Kylix.get_validators()

    payload =
      SignatureVerifier.transaction_payload("entity:crash", "prov:used", "entity:src", attester)

    signature = SignatureVerifier.sign(payload, private_key)

    assert {:ok, _tx} =
             Kylix.add_transaction("entity:crash", "prov:used", "entity:src", attester, signature)
  end

  test "malformed .pub files are omitted from the roster" do
    File.write!("config/validators/broken_validator.pub", "not-a-pem")

    on_exit(fn -> File.rm("config/validators/broken_validator.pub") end)

    App.restart_preserving_validators()

    refute "broken_validator" in Kylix.get_validators()
    assert "integration_validator" in Kylix.get_validators()
  end

  defp small_public_pem(bits) do
    key_path =
      Path.join(System.tmp_dir!(), "kylix-rsa-#{bits}-#{System.unique_integer([:positive])}.key")

    pub_path = key_path <> ".pub"

    {_, 0} =
      System.cmd("openssl", ["genrsa", "-out", key_path, Integer.to_string(bits)],
        stderr_to_stdout: true
      )

    {_, 0} =
      System.cmd("openssl", ["rsa", "-in", key_path, "-pubout", "-out", pub_path],
        stderr_to_stdout: true
      )

    pem = File.read!(pub_path)
    File.rm(key_path)
    File.rm(pub_path)
    pem
  end

  defp wait_for_server(attempts \\ 50) do
    cond do
      is_pid(Process.whereis(Kylix.BlockchainServer)) ->
        :ok

      attempts <= 0 ->
        flunk("BlockchainServer did not restart")

      true ->
        Process.sleep(20)
        wait_for_server(attempts - 1)
    end
  end
end
