defmodule Kylix.BlockchainServer do
  @moduledoc """
  Accepts signed transactions and manages the validator roster.
  """

  use GenServer
  require Logger

  alias Kylix.Auth.SignatureVerifier

  @config_dir "config/validators"
  @validator_id_pattern ~r/^[A-Za-z0-9_-]{1,64}$/
  @windows_reserved_ids MapSet.new(~w(
    CON PRN AUX NUL
    COM1 COM2 COM3 COM4 COM5 COM6 COM7 COM8 COM9
    LPT1 LPT2 LPT3 LPT4 LPT5 LPT6 LPT7 LPT8 LPT9
  ))

  # Start the Blockchain Server with given options
  # The server will manage transactions and validator information
  @spec start_link(keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(opts \\ []) do
    config_dir = Keyword.get(opts, :config_dir, @config_dir)

    GenServer.start_link(__MODULE__, [config_dir: config_dir], name: __MODULE__)
  end

  # Add a new transaction to the blockchain with the given subject, predicate, object
  # Requires a valid validator_id and signature to be accepted
  # Returns {:ok, tx_id} if successful or an error tuple
  @spec add_transaction(any(), any(), any(), String.t(), String.t()) ::
          {:ok, String.t()} | {:error, atom()}
  def add_transaction(s, p, o, validator_id, signature) do
    GenServer.call(__MODULE__, {:add_transaction, s, p, o, validator_id, signature})
  end

  # Get the list of current validators in the blockchain
  # Returns a list of validator identifiers
  @spec get_validators() :: [String.t()]
  def get_validators do
    GenServer.call(__MODULE__, :get_validators)
  end

  # Add a new validator to the blockchain
  # validator_id: unique identifier for the new validator
  # pubkey: PEM (or Erlang RSA public key) of the new validator
  # known_by: existing validator that vouches for the new one
  # signature: RSA-SHA256 endorsement by known_by over validator_payload/3
  # Returns {:ok, validator_id} if successful or an error tuple
  @spec add_validator(String.t(), term(), String.t(), binary()) ::
          {:ok, String.t()} | {:error, atom()}
  def add_validator(validator_id, pubkey, known_by, signature) do
    GenServer.call(__MODULE__, {:add_validator, validator_id, pubkey, known_by, signature})
  end

  @impl true
  def handle_call({:add_transaction, s, p, o, validator_id, signature}, _from, state) do
    {result, new_state} = do_add_transaction(s, p, o, validator_id, signature, state)
    {:reply, result, new_state}
  end

  @impl true
  def handle_call({:add_validator, validator_id, pubkey, known_by, signature}, _from, state) do
    {result, new_state} = do_add_validator(validator_id, pubkey, known_by, signature, state)

    if match?({:ok, _}, result) do
      broadcast_validators()
    end

    {:reply, result, new_state}
  end

  @impl true
  def handle_call(:get_validators, _from, state) do
    {:reply, state.validators, state}
  end

  # Initialize the server state with transaction count and validators
  @impl true
  def init(opts) do
    config_dir = Keyword.get(opts, :config_dir, @config_dir)

    File.mkdir_p!(config_dir)

    public_keys = SignatureVerifier.load_public_keys(config_dir)
    validators = public_keys |> Map.keys() |> Enum.sort()

    {:ok,
     %{
       validators: validators,
       validator_set: MapSet.new(validators),
       public_keys: public_keys,
       public_key_ders: der_index(public_keys),
       config_dir: config_dir,
       last_block_time: DateTime.utc_now()
     }}
  end

  defp do_add_validator(validator_id, pubkey, known_by, signature, state) do
    with :ok <- validate_validator_id(validator_id),
         :ok <- reject_existing_id(validator_id, state),
         :ok <- require_known_endorser(known_by, state),
         {:ok, pem} <- canonical_pubkey_pem(pubkey),
         {:ok, rsa_key} <- SignatureVerifier.decode_public_key(pem),
         {:ok, der} <- SignatureVerifier.public_key_der(rsa_key),
         :ok <- reject_duplicate_key(der, state),
         :ok <- verify_endorsement(validator_id, pem, known_by, signature, state),
         :ok <- persist_public_key(state.config_dir, validator_id, pem) do
      {:reply_ok, put_validator(state, validator_id, rsa_key, der)}
      |> then(fn {:reply_ok, new_state} -> {{:ok, validator_id}, new_state} end)
    else
      {:error, reason} -> {{:error, reason}, state}
    end
  end

  defp validate_validator_id(validator_id) when is_binary(validator_id) do
    reserved? = MapSet.member?(@windows_reserved_ids, String.upcase(validator_id))

    if String.match?(validator_id, @validator_id_pattern) and not reserved? do
      :ok
    else
      {:error, :invalid_validator_id}
    end
  end

  defp validate_validator_id(_validator_id), do: {:error, :invalid_validator_id}

  defp reject_existing_id(validator_id, state) do
    if MapSet.member?(state.validator_set, validator_id) do
      {:error, :validator_already_exists}
    else
      :ok
    end
  end

  defp require_known_endorser(known_by, state) do
    if MapSet.member?(state.validator_set, known_by) do
      :ok
    else
      {:error, :unknown_validator}
    end
  end

  defp canonical_pubkey_pem(pubkey) when is_binary(pubkey) do
    case SignatureVerifier.decode_public_key(pubkey) do
      {:ok, _key} -> {:ok, pubkey}
      {:error, reason} -> {:error, reason}
    end
  end

  defp canonical_pubkey_pem(pubkey) do
    SignatureVerifier.public_key_to_pem(pubkey)
  end

  defp reject_duplicate_key(der, state) do
    if MapSet.member?(state.public_key_ders, der) do
      {:error, :duplicate_public_key}
    else
      :ok
    end
  end

  defp verify_endorsement(validator_id, pem, known_by, signature, state)
       when is_binary(signature) do
    payload = SignatureVerifier.validator_payload(validator_id, pem, known_by)
    endorser_key = Map.get(state.public_keys, known_by)

    case SignatureVerifier.verify(payload, signature, endorser_key) do
      :ok ->
        :ok

      {:error, reason} ->
        Logger.warning("Invalid validator endorsement from #{known_by}: #{reason}")
        {:error, :invalid_signature}
    end
  end

  defp verify_endorsement(_validator_id, _pem, _known_by, _signature, _state) do
    {:error, :invalid_signature}
  end

  defp persist_public_key(config_dir, validator_id, pem) do
    path = Path.join(config_dir, validator_id <> ".pub")

    case refuse_symlink_or_existing(path) do
      :ok -> write_public_key_atomically(path, validator_id, pem)
      {:error, reason} -> {:error, reason}
    end
  end

  defp refuse_symlink_or_existing(path) do
    case File.lstat(path) do
      {:ok, %{type: :symlink}} ->
        Logger.error("Refusing to persist validator through symlink #{path}")
        {:error, :persist_failed}

      {:ok, _stat} ->
        {:error, :validator_already_exists}

      {:error, :enoent} ->
        :ok

      {:error, reason} ->
        Logger.error("Failed to stat validator path #{path}: #{inspect(reason)}")
        {:error, :persist_failed}
    end
  end

  defp write_public_key_atomically(path, validator_id, pem) do
    tmp =
      path <>
        "." <> Base.encode16(:crypto.strong_rand_bytes(16), case: :lower) <> ".tmp"

    try do
      {:ok, fd} = :file.open(String.to_charlist(tmp), [:write, :exclusive, :binary])

      try do
        :ok = :file.write(fd, pem)
        :ok = :file.sync(fd)
      after
        _ = :file.close(fd)
      end

      File.rename!(tmp, path)
      :ok
    rescue
      error ->
        Logger.error("Failed to persist validator #{validator_id}: #{Exception.message(error)}")
        _ = File.rm(tmp)
        {:error, :persist_failed}
    end
  end

  defp put_validator(state, validator_id, rsa_key, der) do
    %{
      state
      | validators: [validator_id | state.validators],
        validator_set: MapSet.put(state.validator_set, validator_id),
        public_keys: Map.put(state.public_keys, validator_id, rsa_key),
        public_key_ders: MapSet.put(state.public_key_ders, der)
    }
  end

  defp der_index(public_keys) do
    public_keys
    |> Map.values()
    |> Enum.reduce(MapSet.new(), fn key, acc ->
      case SignatureVerifier.public_key_der(key) do
        {:ok, der} -> MapSet.put(acc, der)
        {:error, _} -> acc
      end
    end)
  end

  # Shared implementation for adding transactions
  defp do_add_transaction(s, p, o, validator_id, signature, state) do
    if MapSet.member?(state.validator_set, validator_id) do
      validate_and_accept_transaction(s, p, o, validator_id, signature, state)
    else
      {{:error, :unknown_validator}, state}
    end
  end

  defp validate_and_accept_transaction(s, p, o, validator_id, signature, state) do
    with :ok <- validate_rdf_triple(s, p, o),
         :ok <- validate_transaction_size(s, p, o),
         :ok <- validate_not_duplicate(s, p, o),
         :ok <- Kylix.Ontology.validate_triple(s, p, o) do
      verify_and_accept_transaction(s, p, o, validator_id, signature, state)
    else
      {:error, reason} -> {{:error, reason}, state}
    end
  end

  defp validate_transaction_size(s, p, o) do
    if exceeds_max_size?(s, p, o) do
      {:error, :data_too_large}
    else
      :ok
    end
  end

  defp validate_not_duplicate(s, p, o) do
    case check_duplicate_direct(s, p, o) do
      {:ok, true} -> {:error, :duplicate_transaction}
      {:ok, false} -> :ok
      {:error, reason} -> {:error, reason}
    end
  end

  defp verify_and_accept_transaction(s, p, o, validator_id, signature, state) do
    timestamp = DateTime.utc_now()
    public_key = public_key_for(validator_id, state)
    payload = SignatureVerifier.transaction_payload(s, p, o, validator_id)
    tx_hash = SignatureVerifier.transaction_digest(s, p, o, validator_id)

    case SignatureVerifier.verify(payload, signature, public_key) do
      :ok ->
        accept_verified_transaction(
          s,
          p,
          o,
          validator_id,
          signature,
          timestamp,
          tx_hash,
          state
        )

      {:error, reason} ->
        Logger.warning("Invalid signature from validator #{validator_id}: #{reason}")
        {{:error, :invalid_signature}, state}
    end
  end

  defp public_key_for(validator_id, state) do
    Map.get(state.public_keys, validator_id)
  end

  defp accept_verified_transaction(s, p, o, validator_id, signature, timestamp, tx_hash, state) do
    tx_data = %{
      subject: s,
      predicate: p,
      object: o,
      validator: validator_id,
      signature: signature,
      timestamp: timestamp,
      hash: Base.encode16(tx_hash)
    }

    case Kylix.Storage.store(tx_data) do
      {:ok, tx_id} ->
        new_state = %{state | last_block_time: timestamp}
        broadcast_transaction(tx_id, tx_data)
        {{:ok, tx_id}, new_state}

      {:error, reason} ->
        {{:error, reason}, state}
    end
  end

  defp broadcast_transaction(tx_id, tx_data) do
    payload = %{
      id: tx_id,
      subject: tx_data.subject,
      predicate: tx_data.predicate,
      object: tx_data.object,
      validator: tx_data.validator,
      hash: tx_data.hash,
      timestamp: tx_data.timestamp
    }

    Phoenix.PubSub.broadcast(Kylix.PubSub, "kylix:transactions", {:transaction_accepted, payload})
  end

  defp broadcast_validators do
    Phoenix.PubSub.broadcast(Kylix.PubSub, "kylix:validators", :validators_changed)
  end

  # Check for duplicate transactions
  defp check_duplicate_direct(s, p, o) do
    case Kylix.Storage.query({s, p, o}) do
      {:ok, []} ->
        Logger.debug("Duplicate check matched 0 nodes")
        {:ok, false}

      {:ok, results} ->
        Logger.debug("Duplicate check matched #{length(results)} nodes")
        {:ok, true}

      {:error, reason} ->
        Logger.debug("Duplicate check failed: #{inspect(reason)}")
        {:error, reason}
    end
  end

  # Enhancement: Add function to check for large data to prevent DOS attacks
  defp exceeds_max_size?(s, p, o) do
    # 1MB limit per field
    max_size = 1_000_000
    byte_size(s) > max_size || byte_size(p) > max_size || byte_size(o) > max_size
  end

  # Enhancement: Add validation for RDF structure
  defp validate_rdf_triple(s, p, o) do
    # Check type and byte size before any grapheme traversal.
    with :ok <- validate_rdf_term(s, :invalid_subject),
         :ok <- validate_rdf_term(p, :invalid_predicate),
         :ok <- validate_rdf_term(o, :invalid_object) do
      validate_transaction_size(s, p, o)
    end
  end

  defp validate_rdf_term(term, error) do
    cond do
      not is_binary(term) -> {:error, error}
      byte_size(term) == 0 -> {:error, error}
      byte_size(term) > 1_000_000 -> {:error, :data_too_large}
      String.trim(term) == "" -> {:error, error}
      true -> :ok
    end
  end
end
