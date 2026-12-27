defmodule KylixWeb.NotFoundTest do
  use KylixWeb.ConnCase, async: false

  test "unmatched /api routes return the historical JSON 404", %{conn: conn} do
    conn = get(conn, "/api/unknown")

    assert conn.status == 404
    assert Jason.decode!(conn.resp_body) == %{"status" => "error", "message" => "Route not found"}
  end

  test "JSON Accept on an unmatched route returns the historical JSON 404", %{conn: conn} do
    conn =
      conn
      |> Plug.Conn.put_req_header("accept", "application/json")
      |> get("/no-such-page")

    assert conn.status == 404
    assert Jason.decode!(conn.resp_body) == %{"status" => "error", "message" => "Route not found"}
  end

  test "browser navigations keep an HTML 404", %{conn: conn} do
    conn =
      conn
      |> Plug.Conn.put_req_header("accept", "text/html")
      |> get("/no-such-page")

    assert conn.status == 404
    assert conn.resp_body =~ "Not Found"
    refute conn.resp_body =~ "Route not found"
  end

  test "GET /favicon.ico is served from static paths", %{conn: conn} do
    conn = get(conn, "/favicon.ico")
    assert conn.status == 200
    assert byte_size(conn.resp_body) > 0
  end

  test "GET /favicon.svg is served from static paths", %{conn: conn} do
    conn = get(conn, "/favicon.svg")
    assert conn.status == 200
    assert conn.resp_body =~ "<svg"
  end
end
