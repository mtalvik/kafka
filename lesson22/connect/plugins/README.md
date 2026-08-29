# plugins/ — Confluent JDBC connector (§3)

The Debezium Connect image bundles the Debezium source connectors, but **not** the Confluent
JDBC sink and **not** the PostgreSQL JDBC driver. Both must be unpacked here; this directory
is mounted to the worker's plugin path (`/kafka/connect/community`).

Populate on the `kafka` EC2 host (has network egress), then `docker compose restart connect`:

```bash
cd ~/kafka-repo/lesson22/connect/plugins

# Confluent JDBC connector (Confluent Community License, from Confluent Hub):
curl -sSLO https://d1i4a15mxbxib1.cloudfront.net/api/plugins/confluentinc/kafka-connect-jdbc/versions/10.8.0/confluentinc-kafka-connect-jdbc-10.8.0.zip
unzip -q confluentinc-kafka-connect-jdbc-10.8.0.zip

# PostgreSQL JDBC driver into the connector's lib/ (verify current version):
curl -sSL -o confluentinc-kafka-connect-jdbc-10.8.0/lib/postgresql.jar \
  https://jdbc.postgresql.org/download/postgresql-42.7.4.jar
```

Verify the plugin is loaded:

```bash
curl -s localhost:8083/connector-plugins | jq -r '.[].class' | grep -i jdbc
# expect: io.confluent.connect.jdbc.JdbcSinkConnector
```

If that grep is empty, the POST in §3 returns 500 with "Failed to find any class that
implements Connector … io.confluent.connect.jdbc.JdbcSinkConnector" — that is the §3.0b
prediction in the lab. Pin exact versions before class; both URLs drift.
