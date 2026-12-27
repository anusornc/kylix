# Architecture

Kylix is a single-node Elixir/OTP application. The HTTP API accepts signed triples and lineage-suite queries. Persistence writes go through `store/1` on the storage facade.

## Data flow

```mermaid
flowchart LR
  Client["HTTP client"] --> Endpoint["KylixWeb.Endpoint"]
  Browser["LiveView dashboard"] --> Endpoint
  Endpoint -->|"/transactions, /query, /validators"| Router["Kylix.API.Router"]
  Endpoint --> Live["KylixWeb.*Live"]
  Router -->|"POST /transactions"| Server["Kylix.BlockchainServer"]
  Router -->|"GET /query"| Sparql["Kylix.Query.SparqlEngine.execute/1"]
  Server --> Validators["validator roster"]
  Server --> Ontology["Kylix.Ontology profiles"]
  Server --> Sig["Kylix.Auth.SignatureVerifier"]
  Server -->|"store/1"| Storage["Kylix.Storage"]
  Server -->|"PubSub"| Live
  Sparql -->|"query/1"| Storage
  Storage --> Memory["Kylix.Storage.DAGEngine"]
  Storage --> Disk["Kylix.Storage.PersistentDAGEngine"]
```

1. `KylixWeb.Endpoint` (Bandit) serves the LiveView dashboard and forwards `/transactions`, `/query`, and `/validators` to `Kylix.API.Router`. The Plug router still parses JSON on `POST /transactions` and `POST /validators`, and reads the `q` parameter on `GET /query`. `GET /validators` is also routed there. The Plug router no longer serves HTML at `GET /`; the LiveView overview is the only dashboard at that path. A body that is not valid JSON on those POST routes returns HTTP 400 with `{"status":"error","message":"Malformed JSON"}`. A body over the 1MB JSON parser limit returns HTTP 413 with `{"status":"error","message":"Request body too large"}`. An unsupported content type, including `text/plain`, `application/x-www-form-urlencoded`, or a missing `content-type` with a body, returns HTTP 415 with `{"status":"error","message":"Unsupported media type"}`.
2. A transaction is handed to `Kylix.BlockchainServer.add_transaction/5`. The server checks that `validator_id` is on the in-memory roster, then validates the triple (non-empty, non-whitespace strings, 1 MB field limit, duplicate `{subject, predicate, object}`, and the active ontology profiles).
3. `Kylix.Auth.SignatureVerifier` verifies an RSA-SHA256 signature over the canonical `kylix:tx:v1` payload (see README) against the validator public key held in server state. HTTP `signature` fields are standard Base64 of the raw RSA signature.
4. On success the server calls storage `store/1` with the statement plus validator, signature, timestamp, and hash, then broadcasts `{:transaction_accepted, payload}` on `Kylix.PubSub` topic `kylix:transactions`.
5. The storage facade selects the adapter from `:persist_adapter`:
   - `:memory` → `DAGEngine` (ETS tables plus subject/predicate/object indexes)
   - `:disk` → `PersistentDAGEngine` (in-memory map and subject/predicate/object indexes mirrored to disk)
6. `GET /query` calls `Kylix.Query.SparqlEngine.execute/1`. That function accepts only the lineage-suite subset, evaluates basic graph patterns through storage `query/1`, and can apply `COUNT` and `GROUP BY`.

`POST /validators` calls `Kylix.add_validator/4`. The new validator is accepted only when `known_by` is already on the roster and the request carries a valid RSA-SHA256 endorsement from that validator over the canonical `kylix:validator:v2` payload of the new id, PEM public key, and `known_by`. Existing ids and duplicate public keys are rejected. The PEM is written atomically to `validators_dir/<id>.pub` and reloaded on boot. A successful add broadcasts `:validators_changed` on topic `kylix:validators`.

The LiveView pages are overview (`/`), submit (`/submit`), query console (`/console`), lineage graph (`/lineage`), and validators (`/roster`). Front-end assets are built with `mix assets.build` (Tailwind and esbuild Hex packages).

## Startup

`Kylix.Application.start/2`:

1. Reads `:db_path` (default `"data/dag_storage"`), `:validators_dir` (default `"config/validators"`), and `:api_port` (default `4000`).
2. Creates `:db_path` when the disk adapter is selected.
3. `BlockchainServer` loads the boot roster from `validators_dir/*.pub`. Only regular files whose PEM public keys decode successfully contribute a validator id equal to the filename without `.pub`. Directories that happen to end in `.pub` are ignored.
4. Starts a `:rest_for_one` supervisor named `Kylix.Supervisor` with:
   - the selected storage adapter (`PersistentDAGEngine` receives `db_path`)
   - `Phoenix.PubSub` named `Kylix.PubSub`
   - `Kylix.BlockchainServer`, which PEM-decodes `validators_dir/*.pub` with `SignatureVerifier.load_public_keys/1` and builds the roster from those decoded keys
   - `Kylix.API.Server` when `Application.get_env(:kylix, :start_api_server, true)` is true. That server starts `KylixWeb.Endpoint` on `:api_port`.

`config/config.exs` sets `persist_adapter: :disk` and `ontology_profiles: [:prov_o, :epcis_cbv, :gs1_web]`. `config/test.exs` sets `persist_adapter: :memory` and `start_api_server: false`. `config/dev.exs` sets `db_path: "data/dev/dag_storage"`.

## Ontology profiles

`Kylix.Ontology.validate_triple/3` runs every profile named in `:ontology_profiles`. Each profile ignores predicates it does not own.

- `Kylix.Ontology.ProvO` keeps the original checks: `prov:wasGeneratedBy` requires an `entity:` subject and an `activity:` object; `prov:wasAttributedTo` requires an `entity:` subject and an `agent:` object. Failures return `{:error, :invalid_provenance_relationship}`. Other `prov:` predicates are accepted.
- `Kylix.Ontology.EpcisCbv` checks EPCIS 2.0 / CBV 2.0 fields when those predicates are present: `rdf:type` of an `epcis:` class must be one of `ObjectEvent`, `AggregationEvent`, `TransactionEvent`, `TransformationEvent`, or `AssociationEvent`; `epcis:bizStep` and `epcis:disposition` (and `persistentDisposition`) must be CBV 2.0 code-list members; `epcis:action` must be `ADD`, `OBSERVE`, or `DELETE`; `epcis:eventTime` and `epcis:eventTimeZoneOffset` must match the EPCIS string shapes; `epcis:bizTransactionType` and `epcis:sourceOrDestinationType` must be CBV 2.0 members; required identifier links must be non-blank. Failures return `{:error, :invalid_epcis_relationship}`.
- `Kylix.Ontology.Gs1Web` checks that `gs1:gtin` is 8, 12, 13, or 14 digits and that `gs1:globalLocationNumber` is 13 digits, and that both carry a valid GS1 mod-10 check digit. Failures return `{:error, :invalid_gs1_relationship}`.

Unknown predicates stay accepted. `Kylix.Ontology.EpcisMapping.to_triples/1` maps a simplified EPCIS event map onto these compact CURIEs; see `eval/epcis/README.md`.

## On-disk layout

With the disk adapter, each stored node is one file:

```
#{db_path}/nodes/#{id}.bin
```

`id` is a decimal string from a monotonic `next_id` counter restored on load. The file body is `:erlang.term_to_binary/1` of the stored map. Writes go to `#{id}.bin.tmp`, are fsynced, then renamed to `#{id}.bin`. On boot, `PersistentDAGEngine` reads every `*.bin` file in `nodes/` with `:erlang.binary_to_term/2` (`:safe`) and rebuilds the in-memory map and indexes. Truncated or corrupt `.bin` files are quarantined under `#{db_path}/quarantine/` and skipped so startup can continue. Leftover `*.tmp` files are ignored.

In development that directory is `data/dev/dag_storage/nodes/`. In production the default is `data/dag_storage/nodes/`. `/data/` is gitignored.

## Query subset

`SparqlEngine.execute/1` is the only public function on the query engine. It accepts `SELECT` queries whose `WHERE` clause is one or more triple patterns. Variables are `?name`, literals are double-quoted strings, and compact names may use the `prov:`, `epcis:`, `cbv:`, `gs1:`, or `rdf:` prefixes. Local names for all five prefixes may contain hyphens (`cbv:BizStep-commissioning`). `COUNT` and `GROUP BY` are allowed. Constructs outside that lineage suite (`PREFIX`, `FILTER`, `OPTIONAL`, `UNION`, property paths, `SELECT *`, and the other forms listed in the engine) return `{:error, reason}` with a message that includes `"not in the lineage suite"`. A query that is in the subset but fails to parse returns `"Parse error: ..."` or `"Failed to parse entire query. Stopped at: ..."`.
