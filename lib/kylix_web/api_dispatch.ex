defmodule KylixWeb.APIDispatch do
  @moduledoc """
  Forwards the existing JSON API paths to `Kylix.API.Router` so status codes and bodies stay unchanged.
  """

  @behaviour Plug

  alias Kylix.API.Router

  @api_paths ["/transactions", "/query", "/validators"]

  @impl Plug
  def init(opts), do: opts

  @impl Plug
  def call(%Plug.Conn{request_path: path} = conn, _opts) do
    if path in @api_paths do
      conn
      |> Router.call(Router.init([]))
      |> Plug.Conn.halt()
    else
      conn
    end
  end
end
