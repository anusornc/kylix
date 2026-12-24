# Boot roster is file-backed from config/validators/*.pub, and that
# directory is gitignored. Plant a dummy integration_validator.pub when a
# local one is missing so a fresh clone can run the suite with no keys.
validators_dir = Application.get_env(:kylix, :validators_dir, "config/validators")
boot_validator_pub = Path.join(validators_dir, "integration_validator.pub")

boot_validator_fixture =
  Path.expand("fixtures/validators/integration_validator.pub", __DIR__)

File.mkdir_p!(validators_dir)

unless File.exists?(boot_validator_pub) do
  File.cp!(boot_validator_fixture, boot_validator_pub)
end

ExUnit.start()
{:ok, _} = Application.ensure_all_started(:kylix)

defmodule Kylix.Test.App do
  @moduledoc false

  def restart do
    _ = Application.stop(:kylix)
    {:ok, _} = Application.ensure_all_started(:kylix)
    :ok
  end
end

defmodule Kylix.Test.Attester do
  @moduledoc false

  alias Kylix.Auth.SignatureVerifier

  @pub_dir "config/validators"

  def generate_keys do
    {:ok, {public_key, private_key}} = SignatureVerifier.generate_test_key_pair()
    {public_key, private_key}
  end

  def seed(id, public_key, known_by \\ "integration_validator") do
    {:ok, ^id} = Kylix.add_validator(id, public_key, known_by)
    ExUnit.Callbacks.on_exit(fn -> File.rm(Path.join(@pub_dir, "#{id}.pub")) end)
    id
  end

  def signature(subject, predicate, object, validator_id, private_key) do
    subject
    |> SignatureVerifier.hash_transaction(predicate, object, validator_id)
    |> SignatureVerifier.sign(private_key)
  end
end
