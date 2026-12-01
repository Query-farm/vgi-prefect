<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Prefect Flows, Runs and Logs in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-prefect/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-prefect/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-prefect/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-prefect?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/prefect/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-prefect</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

The Prefect 3 REST API as SQL tables, for **Prefect Cloud** workspaces and **self-hosted Prefect
servers**. You can query flows, deployments and their schedules, flow runs, task runs, run logs,
work pools, queues and workers, concurrency limits, automations, the event feed, artifacts, blocks
(names only) and variables (masked). It also provides `unified.runs` and `unified.task_runs`,
which have the same shape as the Airflow, Dagster and other Query.Farm orchestrator workers.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/prefect/">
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

ATTACH 'prefect' AS prefect (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-prefect@v0.2.0 vgi-prefect-worker'
);

-- Failed or crashed runs of one flow in November 2026 (flow, state types
-- and the range reach the API)
SELECT name, state_name, start_time, state_message
FROM prefect.main.flow_runs
WHERE flow_name = 'broken-import' AND state_type IN (
  'FAILED',
  'CRASHED'
) AND start_time >= TIMESTAMPTZ '2026-11-01'
ORDER BY start_time;

-- Task runs that needed a retry
SELECT name, run_count, max_retries, state_name
FROM prefect.main.task_runs
WHERE run_count > 1
ORDER BY name;

-- Deployments per work pool and whether they are paused
SELECT work_pool_name, flow_name, name, paused, status
FROM prefect.main.deployments
ORDER BY work_pool_name, flow_name, name;
```

## Credentials

Every table reads the session's `prefect` secret:

| Field | Meaning |
|---|---|
| `API_URL` (required) | The value `PREFECT_API_URL` would have. For Prefect Cloud: `https://api.prefect.cloud/api/accounts/<a>/workspaces/<w>`. For a server: `http://host:4200/api`. |
| `API_KEY` | Prefect Cloud API key (user or service account), sent as a bearer token. |
| `AUTH_STRING` | For a server started with `PREFECT_SERVER_API_AUTH_STRING`: the same `user:password`, sent as HTTP basic auth. |
| `UI_URL` | Base URL for the `url` columns. The default is derived from `API_URL`: `https://app.prefect.cloud/account/<a>/workspace/<w>` for Cloud, or `API_URL` without `/api` for a server. |
| `PAGE_SIZE` | Objects requested per page, from 1 to 200 (default 200, Prefect's maximum). Events always use 50 or fewer. |
| `TIMEOUT` | Per-request timeout in seconds (default 30). |

```sql
-- Self-hosted server, no auth
CREATE SECRET pf (TYPE prefect, API_URL 'http://localhost:4200/api');
-- Self-hosted server with basic auth
CREATE SECRET pf (TYPE prefect, API_URL 'https://prefect.internal/api', AUTH_STRING 'admin:...');
```

`API_KEY` and `AUTH_STRING` are marked `redact`, so `duckdb_secrets()` hides them. They are never
written to the scan cursor or to logs.

## Documentation

- **[Orchard: Query Prefect Flows, Runs and Logs](https://query.farm/products/orchard/connectors/prefect/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/prefect/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make check      # ruff, mypy, pydoclint, pytest, SQL tests over stdio/launch/http, vgi-lint
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
