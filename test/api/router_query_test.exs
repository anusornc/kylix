defmodule Kylix.API.RouterQueryTest do
  use ExUnit.Case, async: false
  import Plug.Test

  alias Kylix.API.Router

  alias Kylix.Eval.Fig1
  alias Kylix.Eval.Suite
  alias Kylix.Test.App
  alias Kylix.Test.Attester

  @opts Router.init([])

  setup do
    App.restart()

    {public_key, private_key} = Attester.generate_keys()
    attester = Attester.seed("fig1_attester", public_key)

    assert {:ok, 15} = Fig1.record(validator_id: attester, private_key: private_key)
    :ok
  end

  test "GET /query generated-by matches eval/expected after Fig1" do
    query = Suite.query("generated-by")
    expected = Suite.expected("generated-by")

    conn = conn(:get, "/query?" <> URI.encode_query(%{"q" => query}))
    conn = Router.call(conn, @opts)

    assert conn.state == :sent
    assert conn.status == 200

    response = Jason.decode!(conn.resp_body)
    assert response["status"] == "success"
    assert response["data"] == expected
  end

  test "GET /query out-of-subset q is a real execute/1 400" do
    query = """
    PREFIX prov: <http://www.w3.org/ns/prov#>
    SELECT ?activity
    WHERE { "entity:fig1" prov:wasGeneratedBy ?activity . }
    """

    conn = conn(:get, "/query?" <> URI.encode_query(%{"q" => query}))
    conn = Router.call(conn, @opts)

    assert conn.status == 400

    response = Jason.decode!(conn.resp_body)
    assert response["status"] == "error"
    assert response["message"] =~ "not in the lineage suite"
    refute response["message"] == "Query failed: syntax error"
  end

  test "GET /query returns 400 when a query resource cap is exceeded" do
    previous = Application.get_env(:kylix, :query_limits)
    Application.put_env(:kylix, :query_limits, Keyword.put(previous || [], :max_query_bytes, 16))

    on_exit(fn ->
      Application.put_env(:kylix, :query_limits, previous)
    end)

    query = ~s(SELECT ?activity WHERE { "entity:fig1" prov:wasGeneratedBy ?activity . })
    conn = conn(:get, "/query?" <> URI.encode_query(%{"q" => query}))
    conn = Router.call(conn, @opts)

    assert conn.status == 400
    response = Jason.decode!(conn.resp_body)
    assert response["status"] == "error"
    assert response["message"] =~ "query limit exceeded: query byte size"
  end
end
