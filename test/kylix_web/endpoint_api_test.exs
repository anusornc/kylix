defmodule KylixWeb.EndpointAPITest do
  use KylixWeb.ConnCase, async: false

  test "POST /transactions malformed JSON keeps the API 400 body", %{conn: conn} do
    conn =
      conn
      |> Plug.Conn.put_req_header("content-type", "application/json")
      |> post("/transactions", "{not json")

    assert conn.status == 400
    assert Jason.decode!(conn.resp_body) == %{"status" => "error", "message" => "Malformed JSON"}
  end

  test "GET /validators keeps the API success body", %{conn: conn} do
    conn = get(conn, "/validators")

    assert conn.status == 200
    body = Jason.decode!(conn.resp_body)
    assert body["status"] == "success"
    assert "integration_validator" in body["data"]
  end

  test "GET /query missing q keeps the API 400 body", %{conn: conn} do
    conn = get(conn, "/query")

    assert conn.status == 400

    assert Jason.decode!(conn.resp_body) == %{
             "status" => "error",
             "message" => "Missing required parameter 'q'"
           }
  end
end
