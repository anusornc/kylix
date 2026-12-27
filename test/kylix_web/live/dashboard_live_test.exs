defmodule KylixWeb.DashboardLiveTest do
  use KylixWeb.ConnCase, async: false

  alias Kylix.Auth.SignatureVerifier
  alias Kylix.Test.Attester
  alias Kylix.Test.BootValidator

  test "GET / renders the live overview", %{conn: conn} do
    {:ok, view, html} = live(conn, ~p"/")

    assert html =~ "Provenance at a glance"
    assert html =~ "Native semantic provenance"
    assert has_element?(view, "#statTxCount")
    assert render(view) =~ "No transactions stored yet."
  end

  test "GET /submit renders the submit form", %{conn: conn} do
    {:ok, view, html} = live(conn, ~p"/submit")

    assert html =~ "Submit Transaction"
    assert html =~ "Signing requirement"
    assert has_element?(view, "#txForm")
  end

  test "GET /console renders the query console", %{conn: conn} do
    {:ok, view, html} = live(conn, ~p"/console")

    assert html =~ "Query console"
    assert html =~ "Run Query"
    assert has_element?(view, "#lineageQuery")
    refute html =~ "SPARQL"
  end

  test "GET /lineage renders the graph hook", %{conn: conn} do
    {:ok, view, html} = live(conn, ~p"/lineage")

    assert html =~ "Provenance graph"
    assert has_element?(view, "#lineage-graph")
    assert has_element?(view, "#graphSearch")
  end

  test "GET /roster renders validators", %{conn: conn} do
    {:ok, view, html} = live(conn, ~p"/roster")

    assert html =~ "Validators"
    assert html =~ "Add validator"
    assert has_element?(view, "#validatorForm")
    assert render(view) =~ "integration_validator"
  end

  test "overview live-updates when a transaction is accepted", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/")

    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("live_attester", public_key)

    signature =
      Attester.signature(
        "entity:fig1",
        "prov:wasGeneratedBy",
        "activity:plot",
        attester,
        private_key
      )

    assert {:ok, _tx_id} =
             Kylix.add_transaction(
               "entity:fig1",
               "prov:wasGeneratedBy",
               "activity:plot",
               attester,
               signature
             )

    html = render(view)
    assert html =~ "entity:fig1"
    assert html =~ "activity:plot"
    assert html =~ ~s(id="statTxCount">1)
  end

  test "submit form reports an invalid signature", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/submit")

    html =
      view
      |> form("#txForm",
        tx: %{
          subject: "entity:fig1",
          predicate: "prov:wasGeneratedBy",
          object: "activity:plot",
          validator_id: "integration_validator",
          signature: "%%%not-base64%%%"
        }
      )
      |> render_submit()

    assert html =~ "Transaction failed"
  end

  test "query console runs a lineage question and shows errors", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/console")

    html =
      view
      |> form("#queryForm", query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o . }")
      |> render_submit()

    assert html =~ "No results found."

    html =
      view
      |> form("#queryForm",
        query: "PREFIX prov: <http://www.w3.org/ns/prov#> SELECT ?s WHERE { ?s ?p ?o . }"
      )
      |> render_submit()

    assert html =~ "Query failed"
    assert html =~ "not in the lineage suite"
  end

  test "query console rejects an empty question", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/console")

    html = view |> form("#queryForm", query: "   ") |> render_submit()
    assert html =~ "Enter a lineage question first."
  end

  test "submit form validates field changes", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/submit")

    html =
      view
      |> form("#txForm", tx: %{subject: "entity:draft"})
      |> render_change()

    assert html =~ "entity:draft"
  end

  test "roster live-updates after a validator is added", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/roster")
    {public_key, _private_key} = Attester.generate_keys()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)
    signature = BootValidator.endorse!("roster_live_validator", pem)

    html =
      view
      |> form("#validatorForm",
        validator: %{
          validator_id: "roster_live_validator",
          pubkey: pem,
          known_by: "integration_validator",
          signature: Base.encode64(signature)
        }
      )
      |> render_submit()

    assert html =~ "Validator added: roster_live_validator"
    assert render(view) =~ "roster_live_validator"
  end

  test "roster form rejects an unsigned or invalid endorsement", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/roster")
    {public_key, _private_key} = Attester.generate_keys()
    {:ok, pem} = SignatureVerifier.public_key_to_pem(public_key)

    html =
      view
      |> form("#validatorForm",
        validator: %{
          validator_id: "unsigned_roster_validator",
          pubkey: pem,
          known_by: "integration_validator",
          signature: "%%%not-base64%%%"
        }
      )
      |> render_submit()

    assert html =~ "Failed to add validator: invalid_signature"
    refute render(view) =~ "unsigned_roster_validator"

    html =
      view
      |> form("#validatorForm",
        validator: %{
          validator_id: "forged_roster_validator",
          pubkey: pem,
          known_by: "integration_validator",
          signature: Base.encode64(<<1, 2, 3, 4>>)
        }
      )
      |> render_submit()

    assert html =~ "Failed to add validator"
    refute render(view) =~ "forged_roster_validator"
  end

  test "query console example buttons fill the question", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/console")

    html = view |> element("button", "EPCIS bizStep") |> render_click()
    assert html =~ "epcis:bizStep"
  end

  test "roster form reports an unknown voucher", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/roster")

    html =
      view
      |> form("#validatorForm",
        validator: %{
          validator_id: "new_validator",
          pubkey: "not-a-key",
          known_by: "missing_validator",
          signature: Base.encode64(<<0>>)
        }
      )
      |> render_submit()

    assert html =~ "Failed to add validator"
  end

  test "lineage live-updates after a GS1 statement", %{conn: conn} do
    {:ok, view, _html} = live(conn, ~p"/lineage")

    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("graph_attester", public_key)

    signature =
      Attester.signature(
        "https://example.org/kylix/demo/evt/03-ship",
        "epcis:bizStep",
        "cbv:BizStep-shipping",
        attester,
        private_key
      )

    assert {:ok, _tx_id} =
             Kylix.add_transaction(
               "https://example.org/kylix/demo/evt/03-ship",
               "epcis:bizStep",
               "cbv:BizStep-shipping",
               attester,
               signature
             )

    html = render(view)
    assert html =~ "2 nodes, 1 edges"
  end
end
