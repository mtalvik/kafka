-- inventory schema + customers table for the CDC tier.
CREATE SCHEMA IF NOT EXISTS inventory;

CREATE TABLE inventory.customers (
    id          int PRIMARY KEY,
    first_name  text,
    last_name   text,
    email       text
);

INSERT INTO inventory.customers (id, first_name, last_name, email) VALUES
    (1001, 'Anne',  'Kask',   'anne@example.com'),
    (1002, 'Mart',  'Tamm',   'mart@example.com'),
    (1003, 'Liis',  'Saar',   'liis@example.com');

-- Debezium needs a LOGIN role with the REPLICATION attribute on Postgres. Table ownership
-- does NOT grant it. This Postgres role is separate from the Kafka SASL principal (connect).
CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD 'debezium';
GRANT USAGE ON SCHEMA inventory TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA inventory TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA inventory GRANT SELECT ON TABLES TO debezium;

-- Pre-create the publication so the connector does not need CREATE on the database.
-- Connector config sets publication.name=dbz_publication and plugin.name=pgoutput.
CREATE PUBLICATION dbz_publication FOR TABLE inventory.customers;
