defmodule Kylix.BlockchainServer do
  @moduledoc """
  Accepts signed transactions and manages the validator roster.
  """

  use GenServer
  require Logger

  alias Kylix.Auth.SignatureVerifier

  @config_dir "config/validators"

  # Start the Blockchain Server with given options
  # The server will manage transactions and validator information
  @spec start_link(keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(opts \\ []) do
    validators = Keyword.get(opts, :validators, [])
    config_dir = Keyword.get(opts, :config_dir, @config_dir)

    GenServer.start_link(__MODULE__, [validators: validators, config_dir: config_dir],
      name: __MODULE__
    )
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
  # pubkey: public key of the new validator
  # known_by: existing validator that vouches for the new one
  # Returns {:ok, validator_id} if successful or an error tuple
  @spec add_validator(String.t(), String.t(), String.t()) ::
          {:ok, String.t()} | {:error, atom()}
  def add_validator(validator_id, pubkey, known_by) do
    GenServer.call(__MODULE__, {:add_validator, validator_id, pubkey, known_by})
  end

  @impl true
  def handle_call({:add_transaction, s, p, o, validator_id, signature}, _from, state) do
    {result, new_state} = do_add_transaction(s, p, o, validator_id, signature, state)
    {:reply, result, new_state}
  end

  @impl true
  def handle_call({:add_validator, validator_id, pubkey, known_by}, _from, state) do
    # Check if the known_by validator exists using MapSet for O(1) lookup
    if MapSet.member?(state.validator_set, known_by) do
      # Add the new validator to the list (for O(N) indexing later if needed)
      new_validators = [validator_id | state.validators]
      # Add to the validator set for O(1) membership checks
      new_validator_set = MapSet.put(state.validator_set, validator_id)
      # Add the public key
      new_public_keys = Map.put(state.public_keys, validator_id, pubkey)
      # Update state
      new_state = %{
        state
        | validators: new_validators,
          validator_set: new_validator_set,
          public_keys: new_public_keys
      }

      broadcast_validators()
      {:reply, {:ok, validator_id}, new_state}
    else
      {:reply, {:error, :unknown_validator}, state}
    end
  end

  @impl true
  def handle_call(:get_validators, _from, state) do
    {:reply, state.validators, state}
  end

  # Initialize the server state with transaction count and validators
  @impl true
  def init(opts) do
    validators = Keyword.get(opts, :validators, [])
    config_dir = Keyword.get(opts, :config_dir, @config_dir)

    File.mkdir_p!(config_dir)

    public_keys = SignatureVerifier.load_public_keys(config_dir)

    {:ok,
     %{
       validators: validators,
       validator_set: MapSet.new(validators),
       public_keys: public_keys,
       last_block_time: DateTime.utc_now()
     }}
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
    tx_hash = SignatureVerifier.hash_transaction(s, p, o, validator_id)

    case SignatureVerifier.verify(tx_hash, signature, public_key) do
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
      true -> :ok
    end
  end
end
