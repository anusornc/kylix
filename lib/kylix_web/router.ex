defmodule KylixWeb.Router do
  @moduledoc """
  Browser routes for the LiveView dashboard.
  """

  use KylixWeb, :router

  pipeline :browser do
    plug(:accepts, ["html"])
    plug(:fetch_session)
    plug(:fetch_live_flash)
    plug(:put_root_layout, html: {KylixWeb.Layouts, :root})
    plug(:protect_from_forgery)
    plug(:put_secure_browser_headers)
  end

  scope "/", KylixWeb do
    pipe_through(:browser)

    live_session :dashboard, layout: {KylixWeb.Layouts, :app} do
      live("/", OverviewLive, :index)
      live("/submit", SubmitLive, :index)
      live("/console", ConsoleLive, :index)
      live("/lineage", LineageLive, :index)
      live("/roster", RosterLive, :index)
    end
  end

  forward("/", KylixWeb.Unmatched)
end
