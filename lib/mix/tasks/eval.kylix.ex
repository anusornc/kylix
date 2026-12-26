defmodule Mix.Tasks.Eval.Kylix do
  use Mix.Task

  @shortdoc "Load Fig1 and emit the lineage correctness table"

  @moduledoc """
  Records the Fig1 pipeline through the public record API, runs the lineage
  suite, diffs `eval/expected/`, and prints the paper correctness table.

  Fabric on-chain is reported as not answerable. No latency is published.

  This task generates a key pair, seeds that Validator, and records Fig1
  through `Kylix.add_transaction/5`. Drive it with `eval/run_kylix.sh`
  (`MIX_ENV=test`).
  """

  alias Kylix.Auth.SignatureVerifier
  alias Kylix.Eval.Runner

  @impl Mix.Task
  def run(_args) do
    unless Mix.env() == :test do
      Mix.raise(
        "eval.kylix records Fig1 in MIX_ENV=test; run MIX_ENV=test mix eval.kylix (see eval/run_kylix.sh)"
      )
    end

    _ = Application.stop(:kylix)
    {:ok, _} = Application.ensure_all_started(:kylix)

    {:ok, {public_key, private_key}} = SignatureVerifier.generate_test_key_pair()
    {:ok, attester} = Kylix.add_validator("fig1_attester", public_key, "integration_validator")

    result =
      case Runner.run(validator_id: attester, private_key: private_key) do
        {:ok, _rows} -> :ok
        {:error, _rows} -> Mix.raise("Lineage suite did not match expected bindings")
      end

    File.rm("config/validators/fig1_attester.pub")
    result
  end
end
