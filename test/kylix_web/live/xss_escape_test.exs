defmodule KylixWeb.XssEscapeTest do
  use KylixWeb.ConnCase, async: false

  alias Kylix.Test.Attester

  @payload "<img src=x onerror=alert(1)>"
  @escaped "&lt;img src=x onerror=alert(1)&gt;"

  test "legacy EEx dashboard files stay removed" do
    refute Code.ensure_loaded?(Kylix.API.Dashboard)
    refute File.exists?(Path.expand("priv/templates/dashboard.html.eex"))
  end

  test "assets and priv templates do not assign innerHTML from stored data" do
    roots = ["assets", "priv"]

    files =
      roots
      |> Enum.flat_map(fn root ->
        Enum.flat_map(["js", "html", "heex", "eex", "css", "svg"], fn ext ->
          Path.wildcard(Path.join([root, "**", "*.#{ext}"]))
        end)
      end)

    Enum.each(files, fn path ->
      contents = File.read!(path)
      refute contents =~ "innerHTML", "#{path} writes innerHTML"
    end)
  end

  test "stored markup is escaped in the feed, graph data, and console", %{conn: conn} do
    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("xss_attester", public_key)

    signature = Attester.signature("entity:xss", "example:note", @payload, attester, private_key)

    assert {:ok, _tx_id} =
             Kylix.add_transaction(
               "entity:xss",
               "example:note",
               @payload,
               attester,
               signature
             )

    {:ok, _view, feed_html} = live(conn, ~p"/")
    assert feed_html =~ @escaped
    refute feed_html =~ @payload

    {:ok, graph_view, graph_html} = live(conn, ~p"/lineage")
    refute graph_html =~ @payload
    graph = graph_payload(graph_html)
    labels = Enum.map(graph["nodes"], & &1["label"])
    ids = Enum.map(graph["nodes"], & &1["id"])
    assert @payload in labels
    assert @payload in ids
    assert render(graph_view) =~ "data-graph"

    {:ok, console_view, _html} = live(conn, ~p"/console")

    results =
      console_view
      |> form("#queryForm", query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o . }")
      |> render_submit()

    assert results =~ @escaped
    refute results =~ @payload
  end

  defp graph_payload(html) do
    html
    |> LazyHTML.from_fragment()
    |> LazyHTML.query("#lineage-graph")
    |> LazyHTML.attribute("data-graph")
    |> List.first()
    |> Jason.decode!()
  end
end
