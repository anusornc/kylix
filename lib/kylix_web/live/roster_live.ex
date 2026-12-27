defmodule KylixWeb.RosterLive do
  @moduledoc """
  Validator roster and add-validator form.
  """

  use KylixWeb, :live_view

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      Phoenix.PubSub.subscribe(Kylix.PubSub, "kylix:validators")
    end

    {:ok, assign_roster(socket)}
  end

  @impl true
  def handle_info(:validators_changed, socket) do
    {:noreply, assign_roster(socket)}
  end

  @impl true
  def handle_event("add", %{"validator" => params}, socket) do
    validator_id = Map.get(params, "validator_id", "")
    pubkey = Map.get(params, "pubkey", "")
    known_by = Map.get(params, "known_by", "")

    case Kylix.add_validator(validator_id, pubkey, known_by) do
      {:ok, id} ->
        {:noreply,
         socket
         |> assign_roster()
         |> put_flash(:info, "Validator added: #{id}")}

      {:error, reason} ->
        {:noreply, put_flash(socket, :error, "Failed to add validator: #{reason}")}
    end
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div class="page-heading">
      <p class="eyebrow">Permissioned roster</p>
      <h1>Validators</h1>
      <p class="lede">
        Boot validators load from <code>config/validators/*.pub</code>. A new validator is accepted only when
        <code>known_by</code> is already on the roster.
      </p>
    </div>

    <div class="split">
      <div class="panel">
        <h2>Current roster</h2>
        <ul class="validator-list" id="validatorList">
          <li :if={@validators == []}>No validators on the roster.</li>
          <li :for={id <- @validators} id={"validator-#{id}"}>{id}</li>
        </ul>
      </div>

      <.form for={@form} id="validatorForm" phx-submit="add" class="panel form-panel">
        <h2>Add validator</h2>
        <div class="field">
          <label for="validator_validator_id">Validator ID</label>
          <input type="text" id="validator_validator_id" name="validator[validator_id]" required />
        </div>
        <div class="field">
          <label for="validator_pubkey">Public key</label>
          <textarea id="validator_pubkey" name="validator[pubkey]" rows="4" required></textarea>
        </div>
        <div class="field">
          <label for="validator_known_by">Known by</label>
          <input type="text" id="validator_known_by" name="validator[known_by]" required list="knownByOptions" />
          <datalist id="knownByOptions">
            <option :for={id <- @validators} value={id}>{id}</option>
          </datalist>
        </div>
        <div class="form-actions">
          <button type="submit" class="btn btn-primary">Add validator</button>
        </div>
      </.form>
    </div>
    """
  end

  defp assign_roster(socket) do
    validators = Kylix.get_validators()

    socket
    |> assign(:current_page, :roster)
    |> assign(:page_title, "Validators")
    |> assign(:validators, validators)
    |> assign(
      :form,
      to_form(%{"validator_id" => "", "pubkey" => "", "known_by" => ""}, as: :validator)
    )
  end
end
