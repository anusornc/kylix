defmodule KylixWeb.OverviewLive do
  @moduledoc """
  Live chain overview: counts, roster size, and a feed of accepted transactions.
  """

  use KylixWeb, :live_view

  alias Kylix.API.DashboardData

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      Phoenix.PubSub.subscribe(Kylix.PubSub, "kylix:transactions")
      Phoenix.PubSub.subscribe(Kylix.PubSub, "kylix:validators")
    end

    {:ok, assign_snapshot(socket)}
  end

  @impl true
  def handle_info({:transaction_accepted, tx}, socket) do
    latest = [normalize_tx(tx) | socket.assigns.latest] |> Enum.take(12)

    {:noreply,
     socket
     |> assign(:latest, latest)
     |> assign(:transaction_count, socket.assigns.transaction_count + 1)
     |> assign_graph_counts()}
  end

  def handle_info(:validators_changed, socket) do
    {:noreply, assign_snapshot(socket)}
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div class="page-heading">
      <p class="eyebrow">Chain overview</p>
      <h1>Provenance at a glance</h1>
      <p class="lede">
        Signed triples land on this node as a knowledge graph. Counts and the live feed update when a validator accepts a transaction.
      </p>
    </div>

    <div class="stat-grid" id="statGrid">
      <article class="stat-card">
        <h2>Transactions</h2>
        <p class="stat-value" id="statTxCount">{@transaction_count}</p>
        <p class="stat-note">Accepted signed triples</p>
      </article>
      <article class="stat-card">
        <h2>Validators</h2>
        <p class="stat-value" id="statValidatorCount">{@validator_count}</p>
        <p class="stat-note">Ids on the current roster</p>
      </article>
      <article class="stat-card">
        <h2>Graph nodes</h2>
        <p class="stat-value" id="statNodeCount">{@node_count}</p>
        <p class="stat-note">Distinct subjects and objects</p>
      </article>
    </div>

    <div class="panel">
      <div class="panel-head">
        <h2>Latest transactions</h2>
        <a class="text-link" href={~p"/lineage"}>Open lineage graph</a>
      </div>
      <div class="table-wrap">
        <table class="data-table" id="latestTable">
          <caption class="sr-only">Latest accepted transactions</caption>
          <thead>
            <tr>
              <th scope="col">Id</th>
              <th scope="col">Subject</th>
              <th scope="col">Predicate</th>
              <th scope="col">Object</th>
              <th scope="col">Validator</th>
              <th scope="col">Time</th>
            </tr>
          </thead>
          <tbody id="latestBody">
            <tr :if={@latest == []}>
              <td colspan="6">No transactions stored yet.</td>
            </tr>
            <tr :for={tx <- @latest} id={"tx-#{tx.id}"}>
              <td>{tx.id}</td>
              <td>{tx.subject}</td>
              <td>{tx.predicate}</td>
              <td>{tx.object}</td>
              <td>{tx.validator}</td>
              <td>{tx.timestamp}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>

    <div class="panel demo-panel">
      <h2>Demo graphs</h2>
      <p>
        Fig1 is a fifteen-fact PROV-O pipeline. The GS1 sample uses the EPCIS/CBV mapping: event ids, <code>epcis:bizStep</code>, <code>epcis:disposition</code>, and Digital Link identifiers.
      </p>
      <ul class="chip-list">
        <li>PROV-O: <code>prov:wasGeneratedBy</code>, <code>prov:used</code>, <code>prov:wasDerivedFrom</code></li>
        <li>EPCIS: <code>epcis:bizStep</code>, <code>epcis:disposition</code>, <code>epcis:epcList</code></li>
        <li>CBV: <code>cbv:BizStep-shipping</code>, <code>cbv:Disp-retail_sold</code></li>
      </ul>
    </div>
    """
  end

  defp assign_snapshot(socket) do
    stats = DashboardData.stats().data
    graph = DashboardData.graph().data

    socket
    |> assign(:current_page, :overview)
    |> assign(:transaction_count, stats.transaction_count)
    |> assign(:validator_count, stats.validator_count)
    |> assign(:node_count, graph.node_count)
    |> assign(:latest, stats.latest_transactions)
    |> assign(:page_title, "Overview")
  end

  defp assign_graph_counts(socket) do
    assign(socket, :node_count, DashboardData.graph().data.node_count)
  end

  defp normalize_tx(tx) do
    %{
      id: tx.id,
      subject: tx.subject,
      predicate: tx.predicate,
      object: tx.object,
      validator: tx.validator,
      timestamp: format_timestamp(tx.timestamp)
    }
  end

  defp format_timestamp(%DateTime{} = datetime), do: DateTime.to_iso8601(datetime)
  defp format_timestamp(value) when is_binary(value), do: value
  defp format_timestamp(_value), do: ""
end
