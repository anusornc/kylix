defmodule Mix.Tasks.Eval.Kylix do
  use Mix.Task

  @shortdoc "Load Fig1 and the EPCIS fixture, then emit correctness tables"

  @moduledoc """
  Records the Fig1 pipeline through the public record API, runs the lineage
  suite, diffs `eval/expected/`, and prints the paper correctness table.

  Then records the Chiang Rai EPCIS fixture, rejects the fixture's invalid
  events, runs the EPCIS traceability queries, and diffs `eval/epcis/expected/`.

  Fabric on-chain is reported as not answerable. No latency is published.

  This task generates a key pair, seeds that Validator, and records fixtures
  through `Kylix.add_transaction/5`. Drive it with `eval/run_kylix.sh`
  (`MIX_ENV=test`).
  """

  alias Kylix.Auth.SignatureVerifier
  alias Kylix.Eval.EpcisRunner
  alias Kylix.Eval.Runner

  @boot_id "integration_validator"
  @validators_dir "config/validators"

  @impl Mix.Task
  def run(_args) do
    unless Mix.env() == :test do
      Mix.raise(
        "eval.kylix records Fig1 in MIX_ENV=test; run MIX_ENV=test mix eval.kylix (see eval/run_kylix.sh)"
      )
    end

    _ = Application.stop(:kylix)
    File.rm(Path.join(@validators_dir, "fig1_attester.pub"))
    File.rm(Path.join(@validators_dir, "epcis_attester.pub"))
    ensure_boot_validator!()
    {:ok, _} = Application.ensure_all_started(:kylix)

    {:ok, {public_key, private_key}} = SignatureVerifier.generate_test_key_pair()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)

    {:ok, attester} =
      Kylix.add_validator("fig1_attester", pem, @boot_id, endorsement("fig1_attester", pem))

    case Runner.run(validator_id: attester, private_key: private_key) do
      {:ok, _rows} -> :ok
      {:error, _rows} -> Mix.raise("Lineage suite did not match expected bindings")
    end

    _ = Application.stop(:kylix)
    File.rm(Path.join(@validators_dir, "fig1_attester.pub"))
    ensure_boot_validator!()
    {:ok, _} = Application.ensure_all_started(:kylix)

    {:ok, epcis_attester} =
      Kylix.add_validator(
        "epcis_attester",
        pem,
        @boot_id,
        endorsement("epcis_attester", pem)
      )

    result =
      case EpcisRunner.run(validator_id: epcis_attester, private_key: private_key) do
        {:ok, _rows} -> :ok
        {:error, _reason} -> Mix.raise("EPCIS suite did not match expected bindings")
      end

    File.rm(Path.join(@validators_dir, "fig1_attester.pub"))
    File.rm(Path.join(@validators_dir, "epcis_attester.pub"))
    result
  end

  defp endorsement(validator_id, pem) do
    payload = SignatureVerifier.validator_payload(validator_id, pem, @boot_id)
    SignatureVerifier.sign(payload, boot_private_key!())
  end

  defp ensure_boot_validator! do
    {:ok, _} = Application.ensure_all_started(:public_key)
    File.mkdir_p!(@validators_dir)
    pub_path = Path.join(@validators_dir, "#{@boot_id}.pub")
    key_path = Path.join(@validators_dir, ".#{@boot_id}.key")

    unless usable_boot_keys?(pub_path, key_path) do
      {:ok, {public_key, private_key}} = SignatureVerifier.generate_test_key_pair()
      {:ok, pub_pem} = SignatureVerifier.public_key_to_pem(public_key)
      priv_entry = :public_key.pem_entry_encode(:RSAPrivateKey, private_key)
      File.write!(pub_path, pub_pem)
      File.write!(key_path, :public_key.pem_encode([priv_entry]))
    end
  end

  defp usable_boot_keys?(pub_path, key_path) do
    with true <- File.regular?(pub_path),
         true <- File.regular?(key_path),
         {:ok, pem} <- File.read(pub_path),
         {:ok, _} <- SignatureVerifier.decode_public_key(pem) do
      true
    else
      _ -> false
    end
  end

  defp boot_private_key! do
    pem = File.read!(Path.join(@validators_dir, ".#{@boot_id}.key"))
    [entry] = :public_key.pem_decode(pem)
    :public_key.pem_entry_decode(entry)
  end
end
