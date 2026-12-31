+++
title = "Run dbt-snowflake models locally"
description = "Point dbt-snowflake at a loopback server and check your profile, models and tests before using a warehouse."
weight = 5
[extra]
label = "dbt"
+++

The dbt-snowflake adapter can connect to SnowDuck through the local HTTP server. This tests compiled SQL and the adapter's catalog queries. Keep a separate profile for live warehouse runs.

## Start the server

Install the [server extra](@/docs/installation.md) and start SnowDuck.

```bash
python -m pip install 'snowduck[server]'
snowduck
```

In another terminal, create the database for your profile.

```bash
curl -fsS http://127.0.0.1:8000/api/v2/statements \
  -H 'Content-Type: application/json' \
  -d '{"statement":"CREATE DATABASE IF NOT EXISTS DEV_DB"}'
```

## Set up a local profile

Install `dbt-snowflake` in your dbt environment. Use the following entry in `profiles.yml` and set the profile name in `dbt_project.yml` to `snowduck_local`.

```yaml
snowduck_local:
  target: local
  outputs:
    local:
      type: snowflake
      account: test
      user: test
      password: test
      host: 127.0.0.1
      port: 8000
      protocol: http
      database: DEV_DB
      warehouse: WH
      schema: PUBLIC
      threads: 1
```

The adapter appends the port, so put only the hostname in `host`. Use dummy credentials and keep this HTTP target on loopback.

## Build and inspect

```bash
dbt debug --target local
dbt build --target local
dbt docs generate --target local
```

For a failure, look at the compiled SQL under `target/run/`. Test that statement in isolation, using the same database and schema. In-memory fixtures disappear when the server stops. Use [file-backed storage](@/docs/storage.md) to keep them across restarts.

## Check an incremental model twice

Start with two keys. Build the model, then change a value for one key and add a third. Run `dbt build --target local` again and check that all three rows appear exactly once. Regenerate the catalog after the second build.

Check column types in `target/catalog.json` when your model reads [typed fixtures](@/docs/testing.md#which-fixture-types-survive-a-round-trip).
