# config/test.exs
import Config

config :kylix,
  persist_adapter: :memory,
  db_path: "data/test/dag_storage",
  validators_dir: "config/validators",
  clientwallet: "config/client_wallets",
  start_api_server: false

config :kylix, KylixWeb.Endpoint,
  http: [ip: {127, 0, 0, 1}, port: 4002],
  secret_key_base: "ybTRX64F88lb72Smi6K3XuUS0CfL0FDfOtTu7m6AEZ8usjDMuAU16EZ4CsDP/4vw",
  server: false

# Quiet logging in tests
config :logger, level: :warning

config :phoenix, :plug_init_mode, :runtime
