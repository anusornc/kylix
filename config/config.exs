# config/config.exs

import Config

config :kylix,
  persist_adapter: :disk,
  ontology_profiles: [:prov_o, :epcis_cbv, :gs1_web],
  query_limits: [
    max_query_bytes: 16_384,
    max_triple_patterns: 32,
    max_rows: 10_000
  ]

config :kylix, KylixWeb.Endpoint,
  adapter: Bandit.PhoenixAdapter,
  url: [host: "localhost"],
  render_errors: [
    formats: [html: KylixWeb.ErrorHTML, json: KylixWeb.ErrorJSON],
    layout: false
  ],
  pubsub_server: Kylix.PubSub,
  live_view: [signing_salt: "kylixLiveViewSalt"],
  secret_key_base: "ybTRX64F88lb72Smi6K3XuUS0CfL0FDfOtTu7m6AEZ8usjDMuAU16EZ4CsDP/4vw",
  http: [ip: {127, 0, 0, 1}, port: 4000],
  server: true

config :esbuild,
  version: "0.25.5",
  default: [
    args:
      ~w(js/app.js --bundle --target=es2017 --outdir=../priv/static/assets --external:/fonts/* --external:/images/*),
    cd: Path.expand("../assets", __DIR__),
    env: %{"NODE_PATH" => Path.expand("../deps", __DIR__)}
  ]

config :tailwind,
  version: "4.1.12",
  default: [
    args: ~w(
      --input=css/app.css
      --output=../priv/static/assets/app.css
    ),
    cd: Path.expand("../assets", __DIR__)
  ]

config :phoenix, :json_library, Jason

# Import environment specific config
import_config "#{config_env()}.exs"
