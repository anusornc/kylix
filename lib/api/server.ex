defmodule Kylix.API.Server do
  @moduledoc """
  HTTP server for the Kylix API and LiveView dashboard.
  """

  use GenServer
  require Logger

  @default_port 4000

  def start_link(opts \\ []) do
    port = Keyword.get(opts, :port, @default_port)
    GenServer.start_link(__MODULE__, port, name: __MODULE__)
  end

  @impl true
  def init(port) do
    Logger.info("Starting Kylix API server on port #{port}")
    configure_endpoint_port(port)

    children = [KylixWeb.Endpoint]
    opts = [strategy: :one_for_one, name: Kylix.API.Supervisor]
    Supervisor.start_link(children, opts)

    {:ok, %{port: port}}
  end

  def stop do
    case Process.whereis(Kylix.API.Supervisor) do
      nil -> {:error, :not_found}
      pid -> Supervisor.stop(pid, :normal)
    end
  end

  defp configure_endpoint_port(port) do
    endpoint = Application.get_env(:kylix, KylixWeb.Endpoint, [])
    http = Keyword.merge(Keyword.get(endpoint, :http, []), port: port)

    endpoint =
      endpoint
      |> Keyword.put(:http, http)
      |> Keyword.put(:server, true)

    Application.put_env(:kylix, KylixWeb.Endpoint, endpoint)
  end
end
