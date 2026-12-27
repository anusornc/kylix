defmodule KylixWeb.Unmatched do
  @moduledoc """
  404 responses for paths the LiveView router does not serve.

  `/api/*` and requests that ask for JSON keep the historical
  `{"status":"error","message":"Route not found"}` body. Browser navigations
  receive a plain HTML 404.
  """

  @behaviour Plug

  import Plug.Conn

  @json_body Jason.encode!(%{status: "error", message: "Route not found"})

  @impl Plug
  def init(opts), do: opts

  @impl Plug
  def call(conn, _opts) do
    if json_not_found?(conn) do
      conn
      |> put_resp_content_type("application/json")
      |> send_resp(404, @json_body)
    else
      conn
      |> put_resp_content_type("text/html")
      |> send_resp(404, "Not Found")
    end
  end

  defp json_not_found?(conn) do
    api_path?(conn.request_path) or json_accept?(conn)
  end

  defp api_path?("/api"), do: true
  defp api_path?("/api/" <> _rest), do: true
  defp api_path?(_path), do: false

  defp json_accept?(conn) do
    conn
    |> get_req_header("accept")
    |> Enum.any?(fn accept ->
      accept = String.downcase(accept)
      String.contains?(accept, "application/json") and not String.contains?(accept, "text/html")
    end)
  end
end
