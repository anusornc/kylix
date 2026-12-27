# Boot roster is file-backed from config/validators/*.pub, and that
# directory is gitignored. Plant a real RSA integration_validator key pair
# when a usable PEM is missing so endorsement signatures can be produced.
Code.require_file("support/boot_validator.exs", __DIR__)

validators_dir = Application.get_env(:kylix, :validators_dir, "config/validators")
File.mkdir_p!(validators_dir)
Kylix.Test.BootValidator.ensure!()

ExUnit.start()
{:ok, _} = Application.ensure_all_started(:kylix)

defmodule Kylix.Test.App do
  @moduledoc false

  alias Kylix.Test.BootValidator

  @boot_id "integration_validator"

  def restart do
    _ = Application.stop(:kylix)
    cleanup_runtime_validators()
    BootValidator.ensure!()
    {:ok, _} = Application.ensure_all_started(:kylix)
    :ok
  end

  def restart_preserving_validators do
    _ = Application.stop(:kylix)
    {:ok, _} = Application.ensure_all_started(:kylix)
    :ok
  end

  defp cleanup_runtime_validators do
    dir = Application.get_env(:kylix, :validators_dir, "config/validators")

    if File.dir?(dir) do
      dir
      |> File.ls!()
      |> Enum.each(fn file ->
        path = Path.join(dir, file)

        cond do
          file == "#{@boot_id}.pub" -> :ok
          file == ".#{@boot_id}.key" -> :ok
          String.ends_with?(file, ".pub") or String.ends_with?(file, ".pub.tmp") -> File.rm(path)
          String.starts_with?(file, ".") and String.ends_with?(file, ".key") -> File.rm(path)
          true -> :ok
        end
      end)
    end
  end
end

defmodule Kylix.Test.Attester do
  @moduledoc false

  alias Kylix.Auth.SignatureVerifier
  alias Kylix.Test.BootValidator

  @pub_dir "config/validators"

  def generate_keys do
    {:ok, {public_key, private_key}} = SignatureVerifier.generate_test_key_pair()
    {public_key, private_key}
  end

  def seed(id, public_key, known_by \\ "integration_validator") do
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)
    signature = BootValidator.endorse!(id, pem, known_by)
    {:ok, ^id} = Kylix.add_validator(id, pem, known_by, signature)
    persist_private_key_placeholder(id)

    ExUnit.Callbacks.on_exit(fn ->
      File.rm(Path.join(@pub_dir, "#{id}.pub"))
      File.rm(Path.join(@pub_dir, ".#{id}.key"))
    end)

    id
  end

  def seed_with_private_key(id, public_key, private_key, known_by \\ "integration_validator") do
    seed_id = seed(id, public_key, known_by)
    write_private_key(id, private_key)
    seed_id
  end

  def signature(subject, predicate, object, validator_id, private_key) do
    subject
    |> SignatureVerifier.transaction_payload(predicate, object, validator_id)
    |> SignatureVerifier.sign(private_key)
  end

  defp persist_private_key_placeholder(_id), do: :ok

  defp write_private_key(id, private_key) do
    entry = :public_key.pem_entry_encode(:RSAPrivateKey, private_key)
    File.write!(Path.join(@pub_dir, ".#{id}.key"), :public_key.pem_encode([entry]))
  end
end
