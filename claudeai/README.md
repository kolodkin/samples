Setup Scripts
---

Provisions a local (apt-based, no Docker) ClickHouse server with the same connection contract CI uses, for `clickhouse-low-card-snow-id`. Idempotent; uses `sudo` when not run as root.

```bash
claudeai/setup_clickhouse
CH_PASSWORD=secret claudeai/setup_clickhouse
```

| host | ports | user | password |
|---|---|---|---|
| `localhost` | 8123 (HTTP), 9000 (native) | `default` | `benchmark` (`CH_PASSWORD`) |

Matches the service container in `.github/workflows/clickhouse-low-card-snow-id.yml`. Verify:

```bash
clickhouse client --password benchmark -q 'SELECT version()'
```

aaiclick projects need no server: they run on embedded chdb + SQLite via `aaiclick local start`.
