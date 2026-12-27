defmodule Kylix.API.Server do
  @moduledoc """
  Start and stop helpers for `KylixWeb.Endpoint`.

  Application boot supervises the Endpoint directly under `Kylix.Supervisor`.
  Tests and Mix tasks can still call `start_link/1` and `stop/0` to bind or
  release the HTTP listener.
  """

  @default_port 4000
  @restart_attempts 25

  @doc "Child spec that starts `KylixWeb.Endpoint` under `Kylix.Supervisor`."
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) do
    port = Keyword.get(opts, :port, default_port())
    configure_endpoint(port)

    %{
      id: KylixWeb.Endpoint,
      start: {__MODULE__, :start_supervised_endpoint, []},
      type: :supervisor,
      restart: :permanent
    }
  end

  @doc "Configure the Endpoint port and start `KylixWeb.Endpoint`."
  @spec start_link(keyword()) :: {:ok, pid()} | {:error, term()}
  def start_link(opts \\ []) do
    port = Keyword.get(opts, :port, default_port())
    configure_endpoint(port)
    start_supervised_endpoint()
  end

  @doc false
  @spec start_supervised_endpoint() :: {:ok, pid()} | {:error, term()}
  def start_supervised_endpoint do
    start_with_retry(@restart_attempts)
  end

  @doc "Stop the running Endpoint listener, if it is started."
  @spec stop() :: :ok | {:error, :not_found}
  def stop do
    case Process.whereis(KylixWeb.Endpoint) do
      nil ->
        {:error, :not_found}

      pid ->
        try do
          Supervisor.stop(pid, :normal)
        catch
          :exit, _reason -> {:error, :not_found}
        end
    end
  end

  @doc "Point `KylixWeb.Endpoint` at `port` and enable the HTTP server."
  @spec configure_endpoint(pos_integer()) :: :ok
  def configure_endpoint(port) when is_integer(port) and port > 0 do
    endpoint = Application.get_env(:kylix, KylixWeb.Endpoint, [])
    http = Keyword.merge(Keyword.get(endpoint, :http, []), port: port)

    endpoint =
      endpoint
      |> Keyword.put(:http, http)
      |> Keyword.put(:server, true)

    Application.put_env(:kylix, KylixWeb.Endpoint, endpoint)
  end

  defp start_with_retry(attempts) do
    case KylixWeb.Endpoint.start_link() do
      {:ok, pid} ->
        {:ok, pid}

      {:error, {:already_started, pid}} ->
        {:ok, pid}

      {:error, reason} ->
        if attempts > 0 and retryable_start?(reason) do
          Process.sleep(20)
          start_with_retry(attempts - 1)
        else
          {:error, reason}
        end
    end
  end

  defp retryable_start?({:shutdown, {:failed_to_start_child, _child, {:already_started, _pid}}}) do
    true
  end

  defp retryable_start?(_reason), do: false

  defp default_port do
    Application.get_env(:kylix, :api_port, @default_port)
  end
end
