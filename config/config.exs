# config/config.exs

import Config

config :kylix,
  persist_adapter: :disk,
  ontology_profiles: [:prov_o, :epcis_cbv, :gs1_web]

# Import environment specific config
import_config "#{config_env()}.exs"
