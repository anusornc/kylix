defmodule KylixWeb.ConsoleLive do
  @moduledoc """
  Lineage query console with Fig1 and GS1 EPCIS/CBV examples.
  """

  use KylixWeb, :live_view

  alias Kylix.Query.SparqlEngine

  @examples [
    {"Fig1 generated-by",
     "SELECT ?activity\nWHERE { \"entity:fig1\" prov:wasGeneratedBy ?activity . }"},
    {"Fig1 used", "SELECT ?used\nWHERE { \"activity:plot\" prov:used ?used . }"},
    {"Fig1 derived-from chain",
     "SELECT ?e1 ?e2 ?raw\nWHERE {\n  \"entity:fig1\" prov:wasDerivedFrom ?e1 .\n  ?e1 prov:wasDerivedFrom ?e2 .\n  ?e2 prov:wasDerivedFrom ?raw .\n}"},
    {"Fig1 attributed-to",
     "SELECT ?agent\nWHERE { \"entity:fig1\" prov:wasAttributedTo ?agent . }"},
    {"Fig1 count",
     "SELECT (COUNT(?entity) AS ?n)\nWHERE { ?entity prov:wasAttributedTo \"agent:alice\" . }"},
    {"All triples", "SELECT ?s ?p ?o\nWHERE { ?s ?p ?o . }"},
    {"EPCIS bizStep",
     "SELECT ?step\nWHERE { \"https://example.org/kylix/demo/evt/01-commission-roast\" epcis:bizStep ?step . }"},
    {"EPCIS shipping events",
     "SELECT ?event\nWHERE { ?event epcis:bizStep cbv:BizStep-shipping . }"},
    {"EPCIS pack disposition",
     "SELECT ?event ?eventTime ?disposition\nWHERE {\n  ?event epcis:epcList \"https://id.gs1.org/01/08850001234025/21/CR-R-001\" .\n  ?event epcis:eventTime ?eventTime .\n  ?event epcis:disposition ?disposition .\n}"},
    {"EPCIS latest disposition",
     "SELECT ?event ?eventTime ?disposition\nWHERE {\n  ?event epcis:epcList <https://id.gs1.org/01/08850001234025/21/CR-R-001> .\n  ?event epcis:eventTime ?eventTime .\n  ?event epcis:disposition ?disposition .\n}\nORDER BY DESC(?eventTime)\nLIMIT 1"}
  ]

  @impl true
  def mount(_params, _session, socket) do
    {:ok,
     socket
     |> assign(:current_page, :console)
     |> assign(:page_title, "Query console")
     |> assign(:examples, @examples)
     |> assign(:query, elem(hd(@examples), 1))
     |> assign(:rows, nil)
     |> assign(:error, nil)}
  end

  @impl true
  def handle_event("pick", %{"query" => query}, socket) do
    {:noreply, assign(socket, query: query, rows: nil, error: nil)}
  end

  def handle_event("run", %{"query" => query}, socket) do
    {:noreply, run_query(socket, query)}
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div class="page-heading">
      <p class="eyebrow">Lineage suite</p>
      <h1>Query console</h1>
      <p class="lede">
        Ask lineage questions with SELECT patterns, optional COUNT, GROUP BY, ORDER BY, and LIMIT.
        Full IRIs in <code>&lt;...&gt;</code> and quoted strings match stored values exactly. Fig1 predicates use the <code>prov:</code> prefix.
      </p>
    </div>

    <div class="panel">
      <div class="example-row" role="group" aria-label="Example lineage queries">
        <button
          :for={{label, query} <- @examples}
          type="button"
          class="example-btn"
          phx-click="pick"
          phx-value-query={query}
        >
          {label}
        </button>
      </div>

      <form id="queryForm" phx-submit="run">
        <div class="field">
          <label for="lineageQuery">Lineage question</label>
          <textarea id="lineageQuery" name="query" rows="6" spellcheck="false">{@query}</textarea>
        </div>
        <div class="form-actions">
          <button type="submit" class="btn btn-primary" id="runQueryBtn">Run Query</button>
        </div>
      </form>

      <p :if={@error} id="queryStatus" class="status-banner is-error" role="status">{@error}</p>
      <p :if={@rows == []} id="queryStatus" class="status-banner" role="status">No results found.</p>

      <div :if={is_list(@rows) and @rows != []} id="queryResults" class="table-wrap" tabindex="0">
        <table class="data-table">
          <caption class="sr-only">Query results</caption>
          <thead>
            <tr>
              <th :for={header <- headers(@rows)} scope="col">{header}</th>
            </tr>
          </thead>
          <tbody>
            <tr :for={row <- @rows}>
              <td :for={header <- headers(@rows)}>{row[header]}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </div>
    """
  end

  defp run_query(socket, query) do
    query = String.trim(query || "")

    if query == "" do
      assign(socket, query: query, rows: nil, error: "Enter a lineage question first.")
    else
      case SparqlEngine.execute(query) do
        {:ok, rows} ->
          assign(socket, query: query, rows: rows, error: nil)

        {:error, reason} ->
          assign(socket, query: query, rows: nil, error: "Query failed: #{reason}")
      end
    end
  end

  defp headers([row | _]), do: Map.keys(row)
  defp headers(_), do: []
end
