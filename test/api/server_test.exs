defmodule Kylix.API.ServerTest do
  use ExUnit.Case, async: false

  alias Kylix.API.Server

  setup do
    stop_server()

    on_exit(fn ->
      stop_server()
    end)

    :ok
  end

  defp stop_server do
    if pid = Process.whereis(Kylix.API.Server) do
      try do
        GenServer.stop(pid, :normal, 1000)
      catch
        :exit, _ -> :ok
      end
    end

    if pid = Process.whereis(Kylix.API.Supervisor) do
      try do
        Supervisor.stop(pid, :normal, 1000)
      catch
        :exit, _ -> :ok
      end
    end

    try do
      Server.stop()
    catch
      _, _ -> :ok
    end
  end

  test "start_link/1 starts the server with default port" do
    assert {:ok, pid} = Server.start_link()
    assert is_pid(pid)
    assert Process.whereis(Server) == pid
    assert Process.whereis(Kylix.API.Supervisor)

    assert :sys.get_state(pid) == %{port: 4000}
  end

  test "start_link/1 starts the server with custom port" do
    assert {:ok, pid} = Server.start_link(port: 4001)
    assert is_pid(pid)
    assert Process.whereis(Server) == pid
    assert Process.whereis(Kylix.API.Supervisor)

    assert :sys.get_state(pid) == %{port: 4001}
  end

  test "init/1 initializes state and starts Supervisor" do
    assert {:ok, %{port: 4002}} = Server.init(4002)

    sup_pid = Process.whereis(Kylix.API.Supervisor)
    assert is_pid(sup_pid)

    children = Supervisor.which_children(sup_pid)
    assert length(children) == 1
    [{KylixWeb.Endpoint, pid, :supervisor, [KylixWeb.Endpoint]}] = children
    assert is_pid(pid)
  end

  test "stop/0 shuts down the Endpoint listener" do
    {:ok, pid} = Server.start_link(port: 4003)

    _ = :sys.get_state(pid)

    res = Server.stop()
    assert res == :ok or res == {:error, :not_found}
  end
end
