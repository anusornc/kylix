defmodule KylixWeb.LineageLive do
  @moduledoc """
  Interactive provenance graph that updates when transactions are accepted.
  """

  use KylixWeb, :live_view

  alias Kylix.API.DashboardData

  @impl true
  def mount(_params, _session, socket) do
    if connected?(socket) do
      Phoenix.PubSub.subscribe(Kylix.PubSub, "kylix:transactions")
    end

    {:ok, assign_graph(socket)}
  end

  @impl true
  def handle_info({:transaction_accepted, _tx}, socket) do
    {:noreply, assign_graph(socket)}
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div class="page-heading">
      <p class="eyebrow">Knowledge graph</p>
      <h1>Provenance graph</h1>
      <p class="lede">
        Every stored triple is an edge from subject to object, labelled by predicate.
        Search highlights matching nodes. The graph refreshes when a transaction is accepted.
      </p>
    </div>

    <div class="panel graph-panel">
      <div class="graph-toolbar">
        <div class="field grow">
          <label for="graphSearch">Search and highlight</label>
          <input type="search" id="graphSearch" placeholder="entity:fig1, shipping, agent:alice" autocomplete="off" />
        </div>
      </div>
      <p class="hint" id="graphSummary">{@node_count} nodes, {@edge_count} edges</p>
      <div
        id="lineage-graph"
        class="graph-canvas"
        phx-hook="LineageGraph"
        phx-update="ignore"
        data-graph={Jason.encode!(%{nodes: @nodes, edges: @edges})}
        role="img"
        aria-label="Provenance graph of subject to object edges labelled by predicate"
      >
      </div>
      <ul class="legend" aria-label="Node kinds">
        <li><span class="swatch kind-entity"></span> Entity</li>
        <li><span class="swatch kind-activity"></span> Activity</li>
        <li><span class="swatch kind-agent"></span> Agent</li>
        <li><span class="swatch kind-gs1"></span> GS1 identifier</li>
        <li><span class="swatch kind-resource"></span> Other</li>
      </ul>
    </div>
    """
  end

  defp assign_graph(socket) do
    graph = DashboardData.graph().data

    socket
    |> assign(:current_page, :lineage)
    |> assign(:page_title, "Lineage")
    |> assign(:nodes, graph.nodes)
    |> assign(:edges, graph.edges)
    |> assign(:node_count, graph.node_count)
    |> assign(:edge_count, graph.edge_count)
    |> push_event("graph:update", %{nodes: graph.nodes, edges: graph.edges})
  end
end
