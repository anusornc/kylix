import Config

config :kylix,
  db_path: "data/dag_storage",
  validators_dir: System.get_env("VALIDATORS_DIR", "config/validators")

config :kylix, KylixWeb.Endpoint,
  cache_static_manifest: "priv/static/cache_manifest.json",
  server: false

# Production logging
config :logger, level: :info
