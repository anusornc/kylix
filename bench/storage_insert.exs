# Insert-scaling benchmark for Kylix storage engines.
#
#   MIX_ENV=test mix run bench/storage_insert.exs
#
# Prints wall-clock milliseconds for 500 and 1,500 stores on the in-memory
# DAGEngine (the audit baseline) and on PersistentDAGEngine.

{:ok, _} = Application.ensure_all_started(:kylix)

defmodule Kylix.Bench.StorageInsert do
  @moduledoc false

  def run do
    IO.puts("Kylix storage insert scaling")
    IO.puts("engine,stores,ms,us_per_store,last_id")

    measure_engine("DAGEngine", &restart_app/0, &Kylix.Storage.DAGEngine.store/1)

    measure_engine(
      "PersistentDAGEngine",
      &start_disk!/0,
      &Kylix.Storage.PersistentDAGEngine.store/1
    )
  end

  defp measure_engine(name, reset, store) do
    _ = time_stores(reset, store, 50)

    for n <- [500, 1_500] do
      {ms, last_id} = time_stores(reset, store, n)
      us = ms * 1000 / n

      IO.puts(
        "#{name},#{n},#{:erlang.float_to_binary(ms, decimals: 2)},#{:erlang.float_to_binary(us, decimals: 1)},#{last_id}"
      )
    end
  end

  defp time_stores(reset, store, n) do
    reset.()

    {us, last_id} =
      :timer.tc(fn ->
        Enum.reduce(1..n, nil, fn i, _acc ->
          {:ok, id} = store.(%{subject: "s#{i}", predicate: "p", object: "o#{i}"})
          id
        end)
      end)

    {us / 1000, last_id}
  end

  defp restart_app do
    _ = Application.stop(:kylix)
    {:ok, _} = Application.ensure_all_started(:kylix)
    :ok
  end

  defp start_disk! do
    stop_disk!()
    tmp = Path.join(System.tmp_dir!(), "kylix-bench-#{System.unique_integer([:positive])}")
    File.mkdir_p!(tmp)
    {:ok, _} = Kylix.Storage.PersistentDAGEngine.start_link(db_path: tmp)
    :ok
  end

  defp stop_disk! do
    case Process.whereis(Kylix.Storage.PersistentDAGEngine) do
      nil ->
        :ok

      pid ->
        GenServer.stop(pid, :normal, 1_000)
        wait_until_stopped(50)
    end
  end

  defp wait_until_stopped(0), do: :ok

  defp wait_until_stopped(attempts) do
    if Process.whereis(Kylix.Storage.PersistentDAGEngine) do
      Process.sleep(10)
      wait_until_stopped(attempts - 1)
    else
      :ok
    end
  end
end

Kylix.Bench.StorageInsert.run()
