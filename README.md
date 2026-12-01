<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Every Steampipe Plugin's Tables in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-steampipe/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-steampipe/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-steampipe/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-steampipe?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/steampipe/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-steampipe</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

[Steampipe](https://steampipe.io) has hundreds of plugins that turn cloud and SaaS
APIs (AWS, GitHub, Kubernetes, Slack, CSV files, RSS, DNS, ...) into SQL tables. This
worker hosts those plugins **directly**: it starts each plugin binary and speaks its
gRPC plugin protocol (hashicorp/go-plugin + the steampipe-plugin-sdk `WrapperPlugin`
service) itself. There is no Steampipe CLI and no embedded Postgres; the plugin's
tables become DuckDB tables.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/steampipe/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'steampipe' AS steampipe (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-steampipe'
);

-- A few rows of fixture_greeting
SELECT name, message
FROM steampipe.fixture.fixture_greeting
WHERE name = 'example'
LIMIT 10;

-- A few rows of fixture_item
SELECT id, name, category FROM steampipe.fixture.fixture_item LIMIT 10;

-- A few rows of fixture_lookup
SELECT id, name, category
FROM steampipe.fixture.fixture_lookup
WHERE id = 1
LIMIT 10;
```

## Credentials

Put credentials in a DuckDB secret. Its `CONFIG` is the same HCL (or JSON) you would
write in a Steampipe `connection` block, and it is merged over the ATTACH `config` at
query time (an attribute set in both is taken from the secret):

```sql
CREATE SECRET github (TYPE steampipe, PLUGIN 'github', CONFIG 'token = "ghp_..."',
                      SCOPE 'steampipe://github');
SELECT name, stargazers_count FROM sp.github.github_my_repository ORDER BY 2 DESC LIMIT 5;
```

- The worker looks the secret up in scope `steampipe://<schema>`, so give each plugin's
  secret that scope when you have more than one.
- `PLUGIN` names the schema or plugin the secret configures; a secret naming another
  plugin is ignored, so credentials never reach the wrong plugin.
- `CONFIG` is redacted in `duckdb_secrets()` and never stored in scan state or logs.

## Documentation

- **[Orchard: Query Every Steampipe Plugin's Tables](https://query.farm/products/orchard/connectors/steampipe/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/steampipe/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
