defmodule Kylix.Application do
  @moduledoc """
  OTP application callback for Kylix.
  """

  use Application

  def start(_type, _args) do
    config = load_config()

    setup_environment(config.db_path)
    validators = load_validators(config.validators_dir)

    opts = [strategy: :rest_for_one, name: Kylix.Supervisor]
    Supervisor.start_link(children(config, validators), opts)
  end

  defp load_config do
    %{
      db_path: Application.get_env(:kylix, :db_path, "data/dag_storage"),
      validators_dir: Application.get_env(:kylix, :validators_dir, "config/validators"),
      api_port: Application.get_env(:kylix, :api_port, 4000)
    }
  end

  defp setup_environment(db_path) do
    case Kylix.Storage.adapter_module() do
      Kylix.Storage.PersistentDAGEngine -> File.mkdir_p!(db_path)
      _ -> :ok
    end
  end

  defp load_validators(validators_dir) do
    if File.dir?(validators_dir) do
      Path.join(validators_dir, "*.pub")
      |> Path.wildcard()
      |> Enum.filter(&File.regular?/1)
      |> Enum.map(&Path.basename(&1, ".pub"))
    else
      []
    end
  end

  defp children(config, validators) do
    [
      persist_child(config),
      {Phoenix.PubSub, name: Kylix.PubSub},
      {Kylix.BlockchainServer, [validators: validators, config_dir: config.validators_dir]}
      | endpoint_children(config)
    ]
  end

  defp persist_child(config) do
    module = Kylix.Storage.adapter_module()

    case module do
      Kylix.Storage.PersistentDAGEngine -> {module, [db_path: config.db_path]}
      _ -> {module, []}
    end
  end

  defp endpoint_children(config) do
    if Application.get_env(:kylix, :start_api_server, true) do
      [{Kylix.API.Server, [port: config.api_port]}]
    else
      []
    end
  end
end
