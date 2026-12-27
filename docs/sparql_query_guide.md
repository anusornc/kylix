# Kylix SPARQL Query Guide

Kylix stores each accepted transaction as a triple (`subject`, `predicate`, `object`) and answers lineage questions through `Kylix.Query.SparqlEngine.execute/1` and `GET /query?q=...`.

The engine implements a lineage-suite subset of SPARQL. It is not a full SPARQL 1.1 processor.

## Supported subset

A query has this shape:

```sparql
SELECT ?var (COUNT(?var) AS ?n)
WHERE {
  ?s ?p ?o .
}
GROUP BY ?var
ORDER BY DESC(?n)
LIMIT 10
```

`GROUP BY`, `ORDER BY`, and `LIMIT` are optional. Keywords are case-insensitive, so `select`, `Select`, and `SELECT` are the same.

### Triple patterns

Each pattern is subject, predicate, object. A term is one of:

- a variable: `?name` (ASCII or Unicode letters, digits, and `_`)
- a double-quoted literal: `"Chiang Rai coffee"`
- a compact name with a built-in prefix: `prov:`, `epcis:`, `cbv:`, `gs1:`, or `rdf:`
- a full IRI: `<https://id.gs1.org/01/08850001234025/21/CR-R-001>`

Local names may contain hyphens (`cbv:BizStep-commissioning`) and Unicode letters (`cbv:สินค้า`).

### Literals and escapes

Quoted literals may contain spaces and keyword-like words. `"Limit Edition Coffee"`, `"distinct batch"`, `"two  spaces"`, `"กาแฟ"`, and the empty literal `""` are ordinary strings. Whitespace inside a literal is preserved.

Supported SPARQL string escapes:

- `\"` `\'` `\\`
- `\n` `\t` `\r` `\b` `\f`
- `\uXXXX` and `\UXXXXXXXX`

Unescaped `"` ends the literal. Keyword rejection looks at tokens outside literals and IRIs, so a literal never triggers `LIMIT is not in the lineage suite`.

### IRI and CURIE comparison

Storage keeps the strings that were written. The query engine compares those strings exactly:

| Query term | Compared as | Matches stored value |
| --- | --- | --- |
| `prov:wasGeneratedBy` | `prov:wasGeneratedBy` | `prov:wasGeneratedBy` |
| `<http://www.w3.org/ns/prov#wasGeneratedBy>` | `http://www.w3.org/ns/prov#wasGeneratedBy` | `http://www.w3.org/ns/prov#wasGeneratedBy` |
| `"https://id.gs1.org/01/08850001234025/21/CR-R-001"` | the unescaped literal | the same URI string |
| `<https://id.gs1.org/01/08850001234025/21/CR-R-001>` | the IRI text | the same URI string |

`<IRI>` and a quoted URI match the same stored string when that string is the IRI text. Prefixes are not expanded. `prov:wasGeneratedBy` does not match `<http://www.w3.org/ns/prov#wasGeneratedBy>`, and the reverse is also true. `PREFIX` declarations are outside the subset.

Fig1 fixtures store compact names such as `entity:fig1` and `prov:wasGeneratedBy`. The Chiang Rai EPCIS fixture stores event IDs and GS1 Digital Link values as full URI strings, and stores predicates and CBV codes as CURIEs (`epcis:epcList`, `cbv:Disp-retail_sold`).

### COUNT and GROUP BY

```sparql
SELECT ?entity (COUNT(?entity) AS ?n)
WHERE { ?entity prov:wasAttributedTo "agent:alice" . }
GROUP BY ?entity
```

`COUNT` is the only aggregate. When a query uses `COUNT`, every projected variable that is not a `COUNT` alias must appear in `GROUP BY`. `SELECT ?s (COUNT(?o) AS ?c) WHERE { ... }` without `GROUP BY ?s` is rejected instead of returning `nil` for `?s`.

### ORDER BY and LIMIT

`ORDER BY` takes one selected variable, with optional `ASC` or `DESC`. Bare `ORDER BY ?eventTime` is ascending.

```sparql
SELECT ?event ?eventTime ?disposition
WHERE {
  ?event epcis:epcList <https://id.gs1.org/01/08850001234025/21/CR-R-001> .
  ?event epcis:eventTime ?eventTime .
  ?event epcis:disposition ?disposition .
}
ORDER BY DESC(?eventTime)
LIMIT 1
```

That query returns the latest disposition for the traced pack. `LIMIT n` keeps the first `n` rows after ordering. `n` is a non-negative integer (`0` is allowed).

## Rejected constructs

These forms return an error whose message includes `not in the lineage suite`:

- `PREFIX` and `BASE`
- `SELECT *` and `DISTINCT`
- `FILTER`, `OPTIONAL`, `UNION`, `HAVING`
- property paths (`+`, `*`, `/`)
- `OFFSET`
- `SUM`, `AVG`, `MIN`, `MAX`, `GROUP_CONCAT`
- updates: `INSERT`, `DELETE`, `DROP`, `LOAD`, `CLEAR`
- `CONSTRUCT`, `DESCRIBE`, `ASK`

`ORDER BY` on a variable that is not selected is also rejected. `LIMIT` requires a non-negative integer.

## Query resource caps

`config :kylix, :query_limits` sets three caps:

- `max_query_bytes` (default 16384)
- `max_triple_patterns` (default 32)
- `max_rows` (default 10000), applied to intermediate join rows and to the result

Exceeding a cap returns `{:error, "query limit exceeded: ..."}`. `GET /query` maps that error to HTTP 400. The row cap is checked while joins run, so a Cartesian product stops as soon as the intermediate count exceeds `max_rows`.

## Querying over HTTP

```bash
curl -sS -G http://localhost:4000/query \
  --data-urlencode 'q=SELECT ?activity WHERE { "entity:fig1" prov:wasGeneratedBy ?activity . }'
```

A successful response is `{"status":"success","data":[...]}`. A rejected or unparsable query returns HTTP 400 with `{"status":"error","message":"Query failed: ..."}`.

`GET /query` puts the query in the request line. Cowboy rejects a request line longer than its default 8,000-byte limit with an empty HTTP 414 before the engine's 16,384-byte cap can run. There is no `POST /query` endpoint. Keep HTTP queries short enough for that request-line limit; `SparqlEngine.execute/1` still applies `max_query_bytes` to queries that reach the engine.

The Fig1 queries live in `eval/queries/`. The Chiang Rai EPCIS queries live in `eval/epcis/queries/`.

## Additional resources

- [SPARQL 1.1 Query Language Specification](https://www.w3.org/TR/sparql11-query/)
- [RDF Primer](https://www.w3.org/TR/rdf11-primer/)
- [docs/ARCHITECTURE.md](ARCHITECTURE.md)
