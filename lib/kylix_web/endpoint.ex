defmodule KylixWeb.Endpoint do
  @moduledoc """
  Phoenix Endpoint for the LiveView dashboard and the existing JSON API.
  """

  use Phoenix.Endpoint, otp_app: :kylix

  @session_options [
    store: :cookie,
    key: "_kylix_key",
    signing_salt: "kylixCookieSalt",
    same_site: "Lax"
  ]

  socket("/live", Phoenix.LiveView.Socket,
    websocket: [connect_info: [session: @session_options]],
    longpoll: [connect_info: [session: @session_options]]
  )

  plug(Plug.Static,
    at: "/",
    from: :kylix,
    gzip: false,
    only: KylixWeb.static_paths()
  )

  plug(Plug.RequestId)
  plug(Plug.Telemetry, event_prefix: [:phoenix, :endpoint])

  # API paths are handled by the existing Plug router before Phoenix parsers so
  # malformed JSON, 413, and 415 keep the router contract.
  plug(KylixWeb.APIDispatch)

  plug(Plug.Parsers,
    parsers: [:urlencoded, :multipart, :json],
    pass: ["*/*"],
    json_decoder: Jason
  )

  plug(Plug.MethodOverride)
  plug(Plug.Head)
  plug(Plug.Session, @session_options)
  plug(KylixWeb.Router)
end
