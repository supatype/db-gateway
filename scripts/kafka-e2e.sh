#!/usr/bin/env bash
# Starts a supatype/postgres container with pg_topics' Kafka listener on, set
# up the way Cloud provisions a project, for TestKafkaGatewayEndToEnd:
#
#   scripts/kafka-e2e.sh up      # start and configure the container
#   DB_GATEWAY_KAFKA_IT_BACKEND=127.0.0.1:29093 DB_GATEWAY_KAFKA_IT_PASSWORD=kafka-e2e-pw \
#     go test -run TestKafkaGatewayEndToEnd -count=1 -v .
#   scripts/kafka-e2e.sh down    # remove the container
#
# The listener listens on 29092 inside the container and advertises
# localhost:29092, which is where the test runs the gateway, so Metadata sends
# the client back through the gateway as kafka.<tenantDomain> does in Cloud.
# The gateway reaches the listener on host port 29093.
set -euo pipefail

NAME=dbgw-kafka-e2e
IMAGE=${IMAGE:-supatype/postgres:18-20.4.1}
DB=abc123
ROLE=abc123_role
PASSWORD=kafka-e2e-pw

psql_su() { docker exec -i "$NAME" psql -v ON_ERROR_STOP=1 -U supatype_admin -d "$DB" "$@"; }

up() {
	docker run -d --name "$NAME" -e POSTGRES_PASSWORD=unused-superuser-pw -e POSTGRES_DB="$DB" \
		-p 127.0.0.1:29093:29092 "$IMAGE" >/dev/null
	for _ in $(seq 1 90); do
		if docker exec "$NAME" pg_isready -U supatype_admin -d "$DB" -h 127.0.0.1 >/dev/null 2>&1 &&
			psql_su -tAc 'select 1' >/dev/null 2>&1; then
			break
		fi
		sleep 1
	done
	# The listener's own certificate, as Cloud uses the project's server certificate.
	docker exec "$NAME" sh -c 'cd "$PGDATA" &&
		openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 \
			-subj /CN=postgres -keyout kafka.key -out kafka.crt 2>/dev/null &&
		chown postgres:postgres kafka.key kafka.crt && chmod 600 kafka.key'
	# The listener logs in to Postgres over 127.0.0.1 and refuses a trust login.
	docker exec "$NAME" sh -c 'hba=$(psql -U supatype_admin -d postgres -tAc "show hba_file") &&
		{ echo "host all all 127.0.0.1/32 scram-sha-256"; cat "$hba"; } > /tmp/hba && cat /tmp/hba > "$hba"'
	psql_su <<SQL
CREATE EXTENSION IF NOT EXISTS pg_topics;
CREATE ROLE $ROLE LOGIN PASSWORD '$PASSWORD';
-- As Cloud's project role has (Cloud-Database-Gateway.md).
GRANT CONNECT, CREATE ON DATABASE $DB TO $ROLE;
CREATE SCHEMA shop AUTHORIZATION $ROLE;
SET ROLE $ROLE;
SELECT topic.create_topic('shop.orders_q', 4);
RESET ROLE;
ALTER SYSTEM SET pg_topics.port = 29092;
ALTER SYSTEM SET pg_topics.advertised_host = 'localhost';
ALTER SYSTEM SET pg_topics.tls_cert_file = 'kafka.crt';
ALTER SYSTEM SET pg_topics.tls_key_file = 'kafka.key';
SELECT pg_reload_conf();
SQL
	psql_su -tAc 'select pg_terminate_backend(pid) from topic.listener_status' >/dev/null || true
	for _ in $(seq 1 30); do
		if [ "$(psql_su -tAc 'select count(*) from topic.listener_status')" -ge 1 ] 2>/dev/null &&
			docker exec "$NAME" sh -c 'cat /proc/net/tcp | grep -qi ":71A4 "'; then
			echo "pg_topics listening on 29092 in $NAME"
			return 0
		fi
		sleep 1
	done
	echo "the pg_topics listener did not come up" >&2
	docker logs --tail 40 "$NAME" >&2
	return 1
}

down() { docker rm -f "$NAME" >/dev/null 2>&1 || true; }

case "${1:-}" in
up) up ;;
down) down ;;
*) echo "usage: $0 up|down" >&2; exit 2 ;;
esac
