# Phase 7 local development

The PostgreSQL setup starts with an empty pool and preserves its state in a local database volume. The existing SQLite command remains the default. This setup uses local resources.

## Start two coordinators and one endpoint

With Docker Compose and port 8099 available, run these commands in a shell from the repository root. Keep that shell open to use the generated owner token.

```sh
export POSTGRES_PASSWORD="$(openssl rand -hex 24)"
export SPAREGRID_OWNER_TOKEN="$(openssl rand -hex 24)"
export SPAREGRID_URL=http://127.0.0.1:8099
docker compose -f compose.postgres.yaml up -d --build
curl --fail "$SPAREGRID_URL/ready"
python3 compute_api.py invite
```

Open the URL for the owner dashboard. Pair workers against that same URL. The proxy sends each request to one coordinator. If an upstream connection drops, the caller sees a transport failure and applies its existing retry rules. A readiness response confirms at least one coordinator can reach the expected PostgreSQL schema. Shut down the local services with `docker compose -f compose.postgres.yaml down`. Retain the same PostgreSQL password when reusing the volume.

## Verification commands

```sh
python3 tools/run_tests.py
python3 -m venv /tmp/sparegrid-postgres-venv
/tmp/sparegrid-postgres-venv/bin/pip install -r requirements-postgres.txt
/tmp/sparegrid-postgres-venv/bin/python tools/run_postgres_tests.py
SPAREGRID_TEST_NO_AUDIT=1 /tmp/sparegrid-postgres-venv/bin/python tools/run_postgres_tests.py
```

The PostgreSQL runner needs `initdb` and `pg_ctl` on PATH and the ability to bind local sockets. It initializes a private disposable cluster, starts two coordinator processes and the proxy, and shuts them down afterward. It does not use the Compose database, AWS, or an existing owner credential. The first PostgreSQL command runs the transactional checker over committed history. The second confirms that the stock path works with no audit triggers installed.

For a future fault campaign, install the PostgreSQL audit triggers on a fresh throwaway database with `python postgres_queue.py --history` and set `SPAREGRID_POSTGRES_HISTORY=1` on both coordinators. Export with `PostgresQueue(dsn, history=True).export_history()` and pass the records to `tools.check_history.check`. This records committed effects. Rejected requests and replay replies need separate client or proxy observations. The existing serialized request and concurrent SQLite history modes remain SQLite-only.

This is a local development topology. The proxy and database are shared dependencies, and the endpoint binds to loopback. Preserve the split between integration tests and the later fault-injection smoke campaign.
