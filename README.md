# Kylix

[![CI](https://github.com/anusornc/kylix/actions/workflows/ci.yml/badge.svg)](https://github.com/anusornc/kylix/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

Kylix is a permissioned blockchain with an embedded ontology and knowledge graph for data traceability. Each accepted transaction is a signed triple (`subject`, `predicate`, `object`). Ontology profiles shape-check selected predicates: PROV-O for `prov:wasGeneratedBy` and `prov:wasAttributedTo`, EPCIS 2.0 / CBV 2.0 for event type, `bizStep`, `disposition`, and related fields, and the GS1 Web Vocabulary for `gs1:gtin` and `gs1:globalLocationNumber`, including GS1 mod-10 check digits. Unknown predicates stay accepted. The node stores those statements and answers lineage and EPCIS traceability questions over the resulting graph.

`Kylix.Query.SparqlEngine.execute/1` implements the lineage-suite subset used by the Fig1 and Chiang Rai evaluations: `SELECT` with triple patterns, optional `COUNT`, optional `GROUP BY`, optional `ORDER BY` on one selected variable (`ASC`/`DESC`), and optional `LIMIT n`. Keywords are case-insensitive. Compact names may use the `prov:`, `epcis:`, `cbv:`, `gs1:`, or `rdf:` prefixes. Full IRIs in `<...>` match stored strings exactly; prefixes are not expanded. Query evaluation enforces configurable `:query_limits` on byte size, triple-pattern count, and row count. Fig1 predicates include `prov:wasGeneratedBy`, `prov:used`, `prov:wasDerivedFrom`, `prov:wasAttributedTo`, and `prov:wasAssociatedWith`.

## Requirements

- Elixir 1.18
- Erlang/OTP 27

## Quick start

```bash
mix deps.get
mix assets.build
mix test
```

The test suite needs a boot validator named `integration_validator`. `config/validators/` is gitignored, so `test/test_helper.exs` copies `test/fixtures/validators/integration_validator.pub` into place when a local file is missing. No real keys are required to run tests.

Plant a boot validator, build assets, then start the node. The HTTP API and LiveView dashboard listen on port 4000. The dashboard is served at [http://localhost:4000/](http://localhost:4000/).

```bash
mkdir -p config/validators
cp test/fixtures/validators/integration_validator.pub config/validators/integration_validator.pub
mix assets.build
mix run --no-halt
```

In another terminal, list the boot roster:

```bash
curl -sS http://localhost:4000/validators
```

`POST /transactions` requires `subject`, `predicate`, `object`, `validator_id`, and `signature`. The signature must be an RSA signature over `Kylix.Auth.SignatureVerifier.hash_transaction/4` for a validator on the roster. RSA signatures are binary, so a dummy JSON string is rejected:

```bash
curl -sS -X POST http://localhost:4000/transactions \
  -H 'content-type: application/json' \
  -d '{"subject":"entity:readme","predicate":"prov:wasGeneratedBy","object":"activity:demo","validator_id":"integration_validator","signature":"not-a-real-signature"}'
```

On a node whose disk store does not already contain that statement, the response is HTTP 400:

```json
{"message":"Transaction failed: invalid_signature","status":"error"}
```

Malformed JSON on `POST /transactions` or `POST /validators` also returns HTTP 400:

```bash
curl -sS -X POST http://localhost:4000/transactions \
  -H 'content-type: application/json' \
  -d '{not json'
```

```json
{"message":"Malformed JSON","status":"error"}
```

A request body over the 1MB JSON parser limit on those POST routes returns HTTP 413:

```json
{"message":"Request body too large","status":"error"}
```

An unsupported content type on those POST routes, including `text/plain`, `application/x-www-form-urlencoded`, or a missing `content-type` with a body, returns HTTP 415:

```json
{"message":"Unsupported media type","status":"error"}
```

On a fresh node, a lineage query returns an empty result list:

```bash
curl -sS -G http://localhost:4000/query \
  --data-urlencode 'q=SELECT ?activity WHERE { "entity:fig1" prov:wasGeneratedBy ?activity . }'
```

```json
{"data":[],"status":"success"}
```

To record a signed statement, stop the `mix run --no-halt` node first (Ctrl+C twice) so port 4000 is free. Then start an interactive node and keep the RSA signature in the BEAM:

```bash
iex -S mix
```

```elixir
{:ok, {pub, priv}} = Kylix.Auth.SignatureVerifier.generate_test_key_pair()
{:ok, "demo"} = Kylix.add_validator("demo", pub, "integration_validator")

hash = Kylix.Auth.SignatureVerifier.hash_transaction(
  "entity:fig1",
  "prov:wasGeneratedBy",
  "activity:plot",
  "demo"
)
sig = Kylix.Auth.SignatureVerifier.sign(hash, priv)
{:ok, _tx_id} = Kylix.add_transaction("entity:fig1", "prov:wasGeneratedBy", "activity:plot", "demo", sig)
```

Then the same `GET /query` returns:

```json
{"data":[{"activity":"activity:plot"}],"status":"success"}
```

`GET /query` takes the query in the `q` parameter. Queries outside the lineage suite are rejected. The HTTP server rejects a request line longer than Bandit's default 10,000-byte limit with HTTP 414; there is no `POST /query` endpoint. Development writes persist under `data/dev/dag_storage/nodes/*.bin`.

## Dashboard

The node serves a Phoenix LiveView dashboard. Assets are built with Mix only (`mix assets.build` / `mix assets.deploy`); npm is not required.

| Path | Purpose |
| --- | --- |
| `GET /` | Overview with live chain stats and a live feed of accepted transactions |
| `GET /submit` | Submit a signed triple and show accept-time errors |
| `GET /console` | Lineage query console with Fig1 and GS1 EPCIS/CBV examples |
| `GET /lineage` | Interactive subject → object graph labelled by predicate, updated live |
| `GET /roster` | Validator list and add-validator form |

`POST /transactions`, `GET /query?q=`, `GET /validators`, and `POST /validators` keep the same paths, methods, status codes, and JSON bodies. Malformed JSON still returns HTTP 400 `{"status":"error","message":"Malformed JSON"}`.

When `Kylix.BlockchainServer` accepts a transaction it broadcasts on `Kylix.PubSub`, and the overview and lineage pages update. The lineage graph uses vendored Cytoscape.js (`assets/vendor/cytoscape.min.js`, MIT license in `assets/vendor/CYTOSCAPE_LICENSE`). Theme follows `prefers-color-scheme` and can be toggled.

## Fig1 lineage evaluation

The Fig1 fixture is fifteen unsigned PROV-O facts (signed by the runner when recorded) in `eval/fig1-transactions.json`. The runner records them, executes the seven lineage queries in `eval/queries/`, and diffs the bindings against `eval/expected/`.

```bash
eval/run_kylix.sh
```

That script runs `MIX_ENV=test mix eval.kylix`. On success it prints the Fig1 correctness table (Kylix bindings filled; the Fabric on-chain column is `not answerable`) and then the EPCIS table. See `eval/fabric/README.md` for the Fabric baseline.

## Chiang Rai EPCIS evaluation

`eval/epcis/chiang-rai.json` is a farm-to-retail sample: commissioning of green coffee and tea at a Chiang Rai farm, roasting as a TransformationEvent, packing, shipping, receiving, unpacking, stocking, and retail sale. Identifiers are GS1 Digital Link URIs. `Kylix.Ontology.EpcisMapping` maps each event to triples as documented in `eval/epcis/README.md`. The same `mix eval.kylix` task records the valid events, checks that the fixture's invalid events and triples are rejected, runs the four queries in `eval/epcis/queries/`, and diffs `eval/epcis/expected/`.

Active ontology profiles default to `[:prov_o, :epcis_cbv, :gs1_web]` (`config :kylix, :ontology_profiles`).

## GS1 EPCIS/CBV sample

`eval/gs1-epcis-cbv.json` is a canonical EPCIS/CBV sample aligned with the mapping in `eval/epcis/README.md`: event identifiers, `rdf:type epcis:ObjectEvent`, `epcis:bizStep` / `epcis:disposition`, CBV objects `cbv:BizStep-*` / `cbv:Disp-*`, and GS1 Digital Link URIs. Each fact is accepted by the active ontology profiles. Example:

```bash
curl -sS -G http://localhost:4000/query \
  --data-urlencode 'q=SELECT ?step WHERE { "https://example.org/kylix/demo/evt/01-commission-roast" epcis:bizStep ?step . }'
```

The query console includes the same examples.

## Architecture

Module layout, startup, and the on-disk `nodes/*.bin` layout are described in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

This project is licensed under the Apache License 2.0. See [LICENSE](LICENSE).
