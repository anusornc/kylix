defmodule KylixWeb.ConnCase do
  @moduledoc """
  Test case for LiveView dashboard pages.
  """

  use ExUnit.CaseTemplate

  using do
    quote do
      @endpoint KylixWeb.Endpoint

      use KylixWeb, :verified_routes

      import Plug.Conn
      import Phoenix.ConnTest
      import Phoenix.LiveViewTest
      import KylixWeb.ConnCase
    end
  end

  setup _tags do
    _ = Application.stop(:kylix)
    {:ok, _} = Application.ensure_all_started(:kylix)
    start_supervised!(KylixWeb.Endpoint)
    {:ok, conn: Phoenix.ConnTest.build_conn()}
  end
end
