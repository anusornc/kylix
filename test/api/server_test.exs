defmodule Kylix.API.ServerTest do
  use ExUnit.Case, async: false

  alias Kylix.API.Server
  alias Kylix.Test.App

  setup do
    original_endpoint = Application.get_env(:kylix, KylixWeb.Endpoint)
    original_api_port = Application.get_env(:kylix, :api_port)
    original_start_api = Application.get_env(:kylix, :start_api_server)

    stop_endpoint()

    on_exit(fn ->
      stop_endpoint()
      restore_env(:kylix, KylixWeb.Endpoint, original_endpoint)
      restore_env(:kylix, :api_port, original_api_port)
      restore_env(:kylix, :start_api_server, original_start_api)
      App.restart()
    end)

    :ok
  end

  defp restore_env(app, key, nil), do: Application.delete_env(app, key)
  defp restore_env(app, key, value), do: Application.put_env(app, key, value)

  defp stop_endpoint do
    Server.stop()
  catch
    _, _ -> :ok
  end

  test "start_link/1 starts the Endpoint with default port" do
    assert {:ok, pid} = Server.start_link()
    assert is_pid(pid)
    assert Process.whereis(KylixWeb.Endpoint) == pid
    assert Application.get_env(:kylix, KylixWeb.Endpoint)[:http][:port] == 4000
  end

  test "start_link/1 starts the Endpoint with custom port" do
    assert {:ok, pid} = Server.start_link(port: 4001)
    assert is_pid(pid)
    assert Process.whereis(KylixWeb.Endpoint) == pid
    assert Application.get_env(:kylix, KylixWeb.Endpoint)[:http][:port] == 4001
  end

  test "stop/0 shuts down the Endpoint listener" do
    {:ok, pid} = Server.start_link(port: 4003)
    assert Process.alive?(pid)

    assert :ok = Server.stop()
    refute Process.whereis(KylixWeb.Endpoint)
    assert {:error, :not_found} = Server.stop()
  end

  test "a port conflict fails Endpoint startup" do
    port = 4014
    {:ok, socket} = :gen_tcp.listen(port, [:binary, active: false, ip: {127, 0, 0, 1}])

    on_exit(fn ->
      :gen_tcp.close(socket)
    end)

    Process.flag(:trap_exit, true)
    Server.configure_endpoint(port)
    assert {:error, _reason} = KylixWeb.Endpoint.start_link()
    refute Process.whereis(KylixWeb.Endpoint)
  end

  test "Kylix.Supervisor restarts the Endpoint after a crash" do
    Application.put_env(:kylix, :start_api_server, true)
    Application.put_env(:kylix, :api_port, 4015)
    App.restart()

    children = Supervisor.which_children(Kylix.Supervisor)
    assert Enum.any?(children, fn {id, _pid, _type, _mods} -> id == KylixWeb.Endpoint end)
    refute Enum.any?(children, fn {id, _pid, _type, _mods} -> id == Kylix.API.Server end)

    pid = Process.whereis(KylixWeb.Endpoint)
    assert is_pid(pid)
    ref = Process.monitor(pid)
    Process.exit(pid, :kill)
    assert_receive {:DOWN, ^ref, :process, ^pid, _reason}, 1_000

    restarted = wait_for_endpoint(pid)
    assert is_pid(restarted)
    assert restarted != pid
    assert Process.whereis(Kylix.Supervisor)
  end

  test "Kylix.Supervisor fails to boot when the Endpoint port is taken" do
    port = 4016
    {:ok, socket} = :gen_tcp.listen(port, [:binary, active: false, ip: {127, 0, 0, 1}])

    on_exit(fn ->
      :gen_tcp.close(socket)
    end)

    _ = Application.stop(:kylix)
    Application.put_env(:kylix, :start_api_server, true)
    Application.put_env(:kylix, :api_port, port)

    assert {:error, _reason} = Application.ensure_all_started(:kylix)
  end

  defp wait_for_endpoint(old_pid, attempts \\ 50)

  defp wait_for_endpoint(_old_pid, 0), do: Process.whereis(KylixWeb.Endpoint)

  defp wait_for_endpoint(old_pid, attempts) do
    case Process.whereis(KylixWeb.Endpoint) do
      pid when is_pid(pid) and pid != old_pid ->
        pid

      _ ->
        Process.sleep(20)
        wait_for_endpoint(old_pid, attempts - 1)
    end
  end
end
