# db-gateway

Supatype Cloud's public PostgreSQL gateway at `db.supatype.io`, and Kafka gateway at `kafka.supatype.io`, derived from
Xata's Apache-2.0 Go SQL gateway (`xataio/xata`, `services/gateway`) and rewritten
for Supatype Cloud's CloudNativePG architecture.

## What it does

- Terminates TLS on `db.supatype.io` (5432 session, 6432 transaction) and
  requires a PROXY protocol header from the Hetzner load balancer.
- Routes statelessly from the login `<rolePrefix>_role.<tenantId>` to the
  environment's backend:
  - session: `postgres.project-<tenantId>.svc.cluster.local:5432`
  - transaction: `pgbouncer.project-<tenantId>.svc.cluster.local:6432`
- Rewrites the startup username to `<rolePrefix>_role` and validates the
  database name, reserved roles, and disallowed startup parameters
  (`replication`, `options`).
- Proxies the PostgreSQL wire protocol end to end; SCRAM authentication and
  passwords stay between the client and the project Postgres/PgBouncer.
- Routes CancelRequest (including plaintext `psql` cancels) through a
  gateway-owned map of BackendKeyData to backend address. Set
  `SUPATYPE_GATEWAY_CANCEL_REDIS_URL` to share the map across replicas; without
  it the gateway uses an in-memory map suitable for one replica.
- Exposes `/healthz`, `/readyz`, and Prometheus `/metrics` on the health port
  (default 8089).

## Kafka (Topics)

With `SUPATYPE_GATEWAY_KAFKA_LISTEN_ADDRESS` set, the gateway also serves Kafka
clients at `kafka.supatype.io:9092` for every project's pg_topics listener:

- Kafka clients connect with `SASL_SSL` and `PLAIN`, logging in as
  `<rolePrefix>_role.<tenantId>` with the project role's password.
- The gateway answers `ApiVersions` and `SaslHandshake` itself, takes the
  tenant from the PLAIN user name in `SaslAuthenticate` (the same rules as the
  Postgres listeners: the role must be the tenant's own `<rolePrefix>_role`),
  and only then dials `postgres.project-<tenantId>.svc.cluster.local:9092`
  over TLS. There it checks the listener offers every API version the gateway
  already promised the client, sends `SaslHandshake` and the client's
  `SaslAuthenticate` with the user name rewritten to `<rolePrefix>_role`, and
  hands the project's answer back unchanged.
- After login it forwards bytes. Requests are read frame by frame: a frame over
  `SUPATYPE_GATEWAY_KAFKA_MAX_FRAME_BYTES`, or a second `SaslHandshake` or
  `SaslAuthenticate`, closes the connection before it reaches the project.
- Before login, frames are capped at 64 KiB and the client has 10 seconds, as
  pg_topics itself allows. A refused login gets `SASL_AUTHENTICATION_FAILED`
  with a message that names no backend.
- Each project's pg_topics advertises `kafka.supatype.io:9092`, so Metadata and
  FindCoordinator send the client back through the gateway, where it logs in
  again and is routed to the same project.
- The hop to pg_topics is TLS without certificate verification: pg_topics
  serves the project's CloudNativePG certificate, whose CA exists only in the
  project's namespace. It is the same in-cluster hop the Postgres listeners use
  in plain text.

`scripts/kafka-e2e.sh` starts a supatype/postgres container with the listener
on for `TestKafkaGatewayEndToEnd`, which drives franz-go through the gateway.

## Configuration

| Environment variable | Default | Meaning |
| --- | --- | --- |
| `SUPATYPE_GATEWAY_SESSION_LISTEN_ADDRESS` | `:5432` | Direct Postgres listener |
| `SUPATYPE_GATEWAY_TRANSACTION_LISTEN_ADDRESS` | `:6432` | CNPG Pooler listener |
| `SUPATYPE_GATEWAY_HEALTH_LISTEN_ADDRESS` | `:8089` | Health and metrics HTTP listener |
| `SUPATYPE_GATEWAY_TLS_CERT_PATH` | required | PEM certificate path |
| `SUPATYPE_GATEWAY_TLS_KEY_PATH` | required | PEM private key path |
| `SUPATYPE_GATEWAY_REQUIRE_PROXY_HEADER` | `true` | Require PROXY v1/v2 header on both listeners |
| `SUPATYPE_GATEWAY_DRAINING_TIME` | `5m` | Graceful shutdown drain window |
| `SUPATYPE_GATEWAY_CLIENT_TCP_USER_TIMEOUT` | `0` | Linux TCP_USER_TIMEOUT for client sockets |
| `SUPATYPE_GATEWAY_BACKEND_DIAL_TIMEOUT` | `5s` | Backend dial timeout |
| `SUPATYPE_GATEWAY_CANCEL_TTL` | `24h` | Cancel-key map TTL |
| `SUPATYPE_GATEWAY_CANCEL_REDIS_URL` | empty | Shared Valkey/Redis URL for cancel map |
| `SUPATYPE_GATEWAY_TENANT_NAMESPACE_PREFIX` | `project-` | Project namespace prefix |
| `SUPATYPE_GATEWAY_BACKEND_DOMAIN_SUFFIX` | `svc.cluster.local` | Cluster service suffix |
| `SUPATYPE_GATEWAY_MAX_CONNECTIONS` | `10000` | Global accept cap |
| `SUPATYPE_GATEWAY_KAFKA_LISTEN_ADDRESS` | empty (off) | Kafka listener, `:9092` in Cloud |
| `SUPATYPE_GATEWAY_KAFKA_TLS_CERT_PATH` | empty | Kafka host's PEM certificate; empty uses the Postgres one |
| `SUPATYPE_GATEWAY_KAFKA_TLS_KEY_PATH` | empty | Kafka host's PEM private key |
| `SUPATYPE_GATEWAY_KAFKA_BACKEND_PORT` | `9092` | pg_topics listener port on each project database |
| `SUPATYPE_GATEWAY_KAFKA_MAX_FRAME_BYTES` | `1114112` | Largest request after login (pg_topics' 1 MiB plus 64 KiB) |

## Build and test

```sh
go test ./...
go build ./cmd/db-gateway
docker build -t ghcr.io/supatype/db-gateway:dev .
```

## License

Apache-2.0. See `LICENSE` and `NOTICE` for attribution to Xata's original
`services/gateway` implementation.
