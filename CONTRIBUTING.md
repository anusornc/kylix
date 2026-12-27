# Contributing

## Dev setup

1. Install Elixir 1.18 and Erlang/OTP 27.
2. Clone the repository and fetch dependencies:

```bash
mix deps.get
mix assets.build
```

3. Run the test suite:

```bash
mix test
```

`config/validators/` is gitignored. Tests generate a real RSA `integration_validator` key pair when a usable PEM is missing.

## Local CI checks

Run the same checks as `.github/workflows/ci.yml`:

```bash
mix hex.audit
mix assets.build
mix compile --warnings-as-errors
mix format --check-formatted
mix credo --strict
mix dialyzer
mix test
mix test --cover
```

`mix test --cover` fails when total coverage is below the threshold in `mix.exs` (currently 90%). Measured coverage after rebasing onto `main` (`3291c1b`) was 91.01%.

## Pull requests

1. Branch from `main`.
2. Keep library behavior changes separate from docs-only or tooling-only work when you can.
3. Run the local CI checks above.
4. Open a pull request against `main` and wait for CI.
5. Do not bump the Mix version or create tags unless a maintainer asks for a release.
