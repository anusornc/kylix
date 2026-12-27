# config/dev.exs
import Config

config :kylix,
  db_path: "data/dev/dag_storage",
  validators_dir: "config/validators",
  clientwallet: "config/client_wallets"

config :kylix, KylixWeb.Endpoint,
  http: [ip: {127, 0, 0, 1}, port: 4000],
  check_origin: false,
  code_reloader: false,
  debug_errors: true,
  watchers: [
    esbuild: {Esbuild, :install_and_run, [:default, ~w(--sourcemap=inline --watch)]},
    tailwind: {Tailwind, :install_and_run, [:default, ~w(--watch)]}
  ]

# Development logging configuration
config :logger, :console,
  format: "[$level] $message\n",
  level: :debug
