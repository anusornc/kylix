# Shared MIX_ENV=test helper: plant a real RSA boot validator so endorsement
# signatures can be produced. config/validators/ is gitignored.
defmodule Kylix.Test.BootValidator do
  @moduledoc false

  alias Kylix.Auth.SignatureVerifier

  @id "integration_validator"

  def id, do: @id

  def validators_dir do
    Application.get_env(:kylix, :validators_dir, "config/validators")
  end

  def pub_path, do: Path.join(validators_dir(), "#{@id}.pub")
  def key_path, do: Path.join(validators_dir(), ".#{@id}.key")

  def ensure! do
    {:ok, _} = Application.ensure_all_started(:public_key)
    File.mkdir_p!(validators_dir())

    unless usable_keys?() do
      write_fresh_keys!()
    end

    :ok
  end

  def private_key! do
    ensure!()
    pem = File.read!(key_path())
    [entry] = :public_key.pem_decode(pem)
    :public_key.pem_entry_decode(entry)
  end

  def public_pem! do
    ensure!()
    File.read!(pub_path())
  end

  def endorse!(validator_id, pubkey_pem, known_by \\ @id) do
    payload = SignatureVerifier.validator_payload(validator_id, pubkey_pem, known_by)
    SignatureVerifier.sign(payload, private_key_for!(known_by))
  end

  defp private_key_for!(@id), do: private_key!()

  defp private_key_for!(known_by) do
    path = Path.join(validators_dir(), ".#{known_by}.key")
    pem = File.read!(path)
    [entry] = :public_key.pem_decode(pem)
    :public_key.pem_entry_decode(entry)
  end

  defp usable_keys? do
    with true <- File.regular?(pub_path()),
         true <- File.regular?(key_path()),
         {:ok, pem} <- File.read(pub_path()),
         {:ok, _} <- SignatureVerifier.decode_public_key(pem) do
      true
    else
      _ -> false
    end
  end

  defp write_fresh_keys! do
    {:ok, {public_key, private_key}} = SignatureVerifier.generate_test_key_pair()
    {:ok, pub_pem} = SignatureVerifier.public_key_to_pem(public_key)
    priv_entry = :public_key.pem_entry_encode(:RSAPrivateKey, private_key)
    priv_pem = :public_key.pem_encode([priv_entry])
    File.write!(pub_path(), pub_pem)
    File.write!(key_path(), priv_pem)
  end
end
