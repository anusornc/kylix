defmodule KylixWeb.SubmitLive do
  @moduledoc """
  Submit a signed triple and show accept-time validation errors.
  """

  use KylixWeb, :live_view

  alias Kylix.Auth.SignatureVerifier

  @impl true
  def mount(_params, _session, socket) do
    {:ok,
     socket
     |> assign(:current_page, :submit)
     |> assign(:page_title, "Submit Transaction")
     |> assign(:validators, Kylix.get_validators())
     |> assign(:form, empty_form())
     |> assign(:result, nil)}
  end

  @impl true
  def handle_event("validate", %{"tx" => params}, socket) do
    {:noreply, assign(socket, :form, to_form(params, as: :tx))}
  end

  def handle_event("submit", %{"tx" => params}, socket) do
    result = submit_transaction(params)

    socket =
      socket
      |> assign(:result, result)
      |> assign(:form, to_form(params, as: :tx))
      |> assign(:validators, Kylix.get_validators())

    {:noreply, socket}
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div class="page-heading">
      <p class="eyebrow">Write path</p>
      <h1>Submit Transaction</h1>
      <p class="lede">
        Each transaction is a triple plus a validator id and signature. The node checks an RSA-SHA256
        signature over the canonical <code>kylix:tx:v1</code> payload against that validator’s public key.
      </p>
    </div>

    <div class="split">
      <.form for={@form} id="txForm" phx-change="validate" phx-submit="submit" class="panel form-panel">
        <div class="field">
          <label for="tx_subject">Subject</label>
          <input type="text" id="tx_subject" name="tx[subject]" value={@form[:subject].value} required />
        </div>
        <div class="field">
          <label for="tx_predicate">Predicate</label>
          <input type="text" id="tx_predicate" name="tx[predicate]" value={@form[:predicate].value} required />
          <p class="hint">
            PROV-O shape checks apply to <code>prov:wasGeneratedBy</code> and <code>prov:wasAttributedTo</code>.
            EPCIS predicates use <code>epcis:bizStep</code> and <code>epcis:disposition</code>, with CBV objects such as <code>cbv:BizStep-shipping</code> and <code>cbv:Disp-in_transit</code>.
          </p>
        </div>
        <div class="field">
          <label for="tx_object">Object</label>
          <input type="text" id="tx_object" name="tx[object]" value={@form[:object].value} required />
        </div>
        <div class="field">
          <label for="tx_validator_id">Validator ID</label>
          <select id="tx_validator_id" name="tx[validator_id]" required>
            <option :for={id <- @validators} value={id} selected={@form[:validator_id].value == id}>{id}</option>
          </select>
        </div>
        <div class="field">
          <label for="tx_signature">Signature</label>
          <textarea id="tx_signature" name="tx[signature]" rows="4" required>{@form[:signature].value}</textarea>
          <p class="hint">
            Paste standard Base64 of the raw RSA-SHA256 signature over the <code>kylix:tx:v1</code> payload.
            Invalid Base64 is rejected before accept-time checks.
          </p>
        </div>
        <div class="form-actions">
          <button type="submit" class="btn btn-primary">Submit Transaction</button>
        </div>
        <p :if={@result} id="txStatus" class={"status-banner #{status_class(@result)}"} role="status">
          {result_text(@result)}
        </p>
      </.form>

      <aside class="panel help-panel">
        <h2>Signing requirement</h2>
        <ol>
          <li>The validator id must already be on the roster.</li>
          <li>The signature must be Base64 of an RSA-SHA256 signature over the <code>kylix:tx:v1</code> payload.</li>
          <li>Each field is limited to 1 MB. Duplicate triples are rejected.</li>
        </ol>
        <p>
          The JSON API still returns HTTP 400 for a bad signature or malformed JSON, HTTP 413 for an oversized body,
          and HTTP 415 for an unsupported content type. Those statuses appear on <code>POST /transactions</code>.
        </p>
      </aside>
    </div>
    """
  end

  defp empty_form do
    to_form(
      %{
        "subject" => "",
        "predicate" => "",
        "object" => "",
        "validator_id" => "",
        "signature" => ""
      },
      as: :tx
    )
  end

  defp submit_transaction(params) do
    subject = Map.get(params, "subject", "")
    predicate = Map.get(params, "predicate", "")
    object = Map.get(params, "object", "")
    validator_id = Map.get(params, "validator_id", "")
    signature = Map.get(params, "signature", "")

    case SignatureVerifier.decode_signature_base64(signature) do
      {:ok, raw_signature} ->
        case Kylix.add_transaction(subject, predicate, object, validator_id, raw_signature) do
          {:ok, tx_id} -> {:ok, tx_id}
          {:error, reason} -> {:error, reason}
        end

      {:error, :invalid_base64} ->
        {:error, :invalid_signature}
    end
  end

  defp status_class({:ok, _}), do: "is-ok"
  defp status_class({:error, _}), do: "is-error"

  defp result_text({:ok, tx_id}), do: "Transaction accepted with id #{tx_id}"
  defp result_text({:error, reason}), do: "Transaction failed: #{reason}"
end
