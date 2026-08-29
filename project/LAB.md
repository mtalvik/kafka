# Project — Kafka cluster build

Three-broker KRaft cluster with SASL_SSL on both the client and controller
listeners, ACL authorization, and production replication defaults. This is the
substrate for everything else in the project: Terraform-managed topics, the
Streams application, Connect, and the observability stack all assume this
cluster exists.

Everything here runs on AWS. Commands are prefixed with the host they run on.

## What this cluster does differently from the course labs

| | Course labs | This cluster |
|---|---|---|
| Brokers | 1 | 3, combined mode |
| Controller quorum | 1 voter | 3 voters |
| `default.replication.factor` | 1 | 3 |
| `min.insync.replicas` | 1 | 2 |
| Controller listener | PLAINTEXT | SASL_SSL |
| `super.users` | includes `User:ANONYMOUS` | no anonymous principal |

The last row matters. On a single node with a PLAINTEXT controller listener,
`User:ANONYMOUS` had to be a superuser or the broker could not talk to its own
controller. With the controller listener on SASL_SSL there is no anonymous
principal anywhere in the cluster.

## Prerequisites

- AWS account with credentials in CloudShell
- `project/aws-lab.sh` from this repo

## Part 1 — Provision

From CloudShell:

```bash
cd ~/otus-kafka
./aws-lab.sh up
```

Five instances come up in `eu-north-1a`: `kafka1`, `kafka2`, `kafka3`, `apps`,
`observe`.

Capture the private network layout:

```bash
./aws-lab.sh hosts
./aws-lab.sh quorum
```

Keep both outputs. The first goes into `/etc/hosts` on every node, the second
into `server.properties` on the brokers.

> **Private IPs change across stop/start.** After every `aws-lab.sh start`,
> re-run `hosts` and `quorum` and update the configs. If you skip this, the
> brokers come up and silently fail to form a quorum — the logs will look like
> a network problem.

Apply the hosts file on each node:

```bash
./aws-lab.sh ssh kafka1 'sudo tee -a /etc/hosts' <<'EOF'
172.31.x.x  kafka1
172.31.x.x  kafka2
172.31.x.x  kafka3
172.31.x.x  apps
172.31.x.x  observe
EOF
```

Repeat for `kafka2`, `kafka3`, `apps`, `observe`, substituting the real
addresses from `aws-lab.sh hosts`.

**Self-check.** From `kafka1`: `ping -c1 kafka2` and `ping -c1 kafka3` resolve
and reply.

## Part 2 — Install Kafka on the three brokers

On each of `kafka1`, `kafka2`, `kafka3`:

```bash
sudo apt-get update && sudo apt-get install -y openjdk-21-jre-headless
cd ~
curl -fsSLO https://downloads.apache.org/kafka/4.3.0/kafka_2.13-4.3.0.tgz
tar xzf kafka_2.13-4.3.0.tgz
mv kafka_2.13-4.3.0 kafka
```

Set the heap. A t3.small has 2 GB total; 1 GB for the JVM leaves room for the
page cache, which is where Kafka actually gets its read throughput.

```bash
echo 'export KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"' >> ~/.bashrc
source ~/.bashrc
```

**Self-check.** `~/kafka/bin/kafka-topics.sh --version` prints `4.3.0`.

## Part 3 — PKI

One CA for the whole cluster. Every broker gets its own keystore; every
certificate carries a SAN for both the hostname and the private IP, because
clients and inter-broker connections reach the same broker by different names.

Generate the CA once, on `kafka1`:

```bash
mkdir -p ~/pki && cd ~/pki

openssl req -new -x509 -days 365 -nodes \
  -keyout ca-key.pem -out ca-cert.pem \
  -subj "/CN=kafka-project-ca"
```

Then for each broker — run this three times on `kafka1`, changing `HOST` and
`IP` each time:

```bash
HOST=kafka1
IP=172.31.x.x
STOREPASS=changeit

keytool -genkey -noprompt \
  -alias "$HOST" \
  -keystore "${HOST}.keystore.jks" \
  -keyalg RSA -keysize 2048 -validity 365 \
  -dname "CN=${HOST}" \
  -ext "SAN=DNS:${HOST},IP:${IP}" \
  -storepass "$STOREPASS" -keypass "$STOREPASS"

keytool -certreq -alias "$HOST" \
  -keystore "${HOST}.keystore.jks" \
  -file "${HOST}.csr" \
  -ext "SAN=DNS:${HOST},IP:${IP}" \
  -storepass "$STOREPASS"

openssl x509 -req -CA ca-cert.pem -CAkey ca-key.pem -CAcreateserial \
  -in "${HOST}.csr" -out "${HOST}-signed.pem" -days 365 \
  -extfile <(printf "subjectAltName=DNS:%s,IP:%s" "$HOST" "$IP")

keytool -import -noprompt -alias CARoot \
  -keystore "${HOST}.keystore.jks" -file ca-cert.pem -storepass "$STOREPASS"

keytool -import -noprompt -alias "$HOST" \
  -keystore "${HOST}.keystore.jks" -file "${HOST}-signed.pem" -storepass "$STOREPASS"
```

One truststore, shared by brokers and clients — it only needs the CA:

```bash
keytool -import -noprompt -alias CARoot \
  -keystore truststore.jks -file ca-cert.pem -storepass changeit
```

Distribute:

```bash
mkdir -p ~/kafka/ssl && cp kafka1.keystore.jks truststore.jks ~/kafka/ssl/
scp kafka2.keystore.jks truststore.jks kafka2:~/
scp kafka3.keystore.jks truststore.jks kafka3:~/
```

On `kafka2` and `kafka3`: `mkdir -p ~/kafka/ssl && mv ~/*.jks ~/kafka/ssl/`.

**Self-check.** On each broker:

```bash
keytool -list -keystore ~/kafka/ssl/$(hostname).keystore.jks -storepass changeit | grep PrivateKeyEntry
```

Expected: one `PrivateKeyEntry` for the broker's own alias.

**Predict before you run.** The keystore also contains a `trustedCertEntry` for
`CARoot`. Why does the broker need the CA in its *keystore* and not only in the
truststore? (Answer at the end of this document.)

## Part 4 — Broker configuration

On each broker, write `~/kafka/config/project.properties`. Only three values
differ per host: `node.id`, `advertised.listeners`, and the keystore filename.

```properties
# --- identity and quorum ---
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@kafka1:9093,2@kafka2:9093,3@kafka3:9093

# --- listeners ---
listeners=BROKER://:9092,CONTROLLER://:9093
advertised.listeners=BROKER://kafka1:9092
inter.broker.listener.name=BROKER
controller.listener.names=CONTROLLER
listener.security.protocol.map=BROKER:SASL_SSL,CONTROLLER:SASL_SSL

# --- TLS ---
ssl.keystore.location=/home/ubuntu/kafka/ssl/kafka1.keystore.jks
ssl.keystore.password=changeit
ssl.key.password=changeit
ssl.truststore.location=/home/ubuntu/kafka/ssl/truststore.jks
ssl.truststore.password=changeit
ssl.client.auth=none
ssl.endpoint.identification.algorithm=https

# --- SASL ---
sasl.enabled.mechanisms=PLAIN
sasl.mechanism.inter.broker.protocol=PLAIN
sasl.mechanism.controller.protocol=PLAIN

listener.name.broker.plain.sasl.jaas.config=\
  org.apache.kafka.common.security.plain.PlainLoginModule required \
  username="broker" password="broker-pass" \
  user_broker="broker-pass" \
  user_admin="admin-pass" \
  user_ingest="ingest-pass" \
  user_streams="streams-pass" \
  user_sink="sink-pass";

listener.name.controller.plain.sasl.jaas.config=\
  org.apache.kafka.common.security.plain.PlainLoginModule required \
  username="controller" password="controller-pass" \
  user_controller="controller-pass";

# --- authorization ---
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users=User:admin;User:broker;User:controller
allow.everyone.if.no.acl.found=false

# --- replication defaults ---
num.partitions=3
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2

# --- storage ---
log.dirs=/home/ubuntu/kafka/data
```

Notes on the choices:

- The controller listener carries its own JAAS block with a single principal.
  Controllers only talk to each other and to brokers, so it has exactly one
  user. This is what removes the need for `User:ANONYMOUS` in `super.users`.
- `ssl.client.auth=none` — authentication is SASL, TLS provides encryption and
  server identity. Setting it to `required` adds mTLS on top and means every
  client needs its own signed keystore. Worth doing as a later hardening step;
  don't do both at once while you are still debugging the quorum.
- `ssl.endpoint.identification.algorithm=https` is why the SANs in Part 3
  matter. With it set, a client connecting to `kafka2` rejects a certificate
  whose SAN doesn't list `kafka2`.
- `min.insync.replicas=2` with `RF=3` means the cluster tolerates one broker
  down and still accepts `acks=all` writes. Two down and producers block —
  that is the correct behaviour, and it is the demo in Part 7.

## Part 5 — Format storage and start

Generate the cluster id **once**, on `kafka1`:

```bash
~/kafka/bin/kafka-storage.sh random-uuid
```

> Use that same string on all three brokers. Three different ids produce three
> single-node clusters that cannot see each other, and the symptom looks like a
> network fault rather than a configuration error.

On each broker:

```bash
CLUSTER_ID=<the-uuid-from-kafka1>
~/kafka/bin/kafka-storage.sh format \
  -t "$CLUSTER_ID" \
  -c ~/kafka/config/project.properties
```

Install a unit file on each broker so restarts are one command:

```bash
sudo tee /etc/systemd/system/kafka.service > /dev/null <<'EOF'
[Unit]
Description=Apache Kafka
After=network-online.target
Wants=network-online.target

[Service]
User=ubuntu
Environment="KAFKA_HEAP_OPTS=-Xmx1G -Xms1G"
ExecStart=/home/ubuntu/kafka/bin/kafka-server-start.sh /home/ubuntu/kafka/config/project.properties
ExecStop=/home/ubuntu/kafka/bin/kafka-server-stop.sh
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable --now kafka
```

Start all three within a minute of each other. A broker started alone logs
quorum election retries until the other two appear — expected, not an error.

**Self-check.** On any broker:

```bash
sudo journalctl -u kafka -n 20 --no-pager | grep -i "Kafka Server started"
```

## Part 6 — Verify the cluster

Admin client config, at `~/kafka/config/admin.properties` on each broker:

```properties
bootstrap.servers=kafka1:9092,kafka2:9092,kafka3:9092
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule \
  required username="admin" password="admin-pass";
ssl.truststore.location=/home/ubuntu/kafka/ssl/truststore.jks
ssl.truststore.password=changeit
```

Quorum health:

```bash
~/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server kafka1:9092 \
  --command-config ~/kafka/config/admin.properties \
  describe --status
```

Expected: one `LeaderId`, `CurrentVoters` listing 1, 2, 3, empty
`CurrentObservers`.

Cluster membership:

```bash
~/kafka/bin/kafka-broker-api-versions.sh \
  --bootstrap-server kafka1:9092 \
  --command-config ~/kafka/config/admin.properties | grep -c "id:"
```

Expected: three brokers.

**Self-check.** A client with no credentials is rejected:

```bash
~/kafka/bin/kafka-topics.sh --bootstrap-server kafka1:9092 --list
```

Expected: a timeout or TLS handshake failure, not a topic list. A successful
listing means the listener is not enforcing SASL_SSL.

## Part 7 — Prove replication works

Create a replicated topic:

```bash
~/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:9092 \
  --command-config ~/kafka/config/admin.properties \
  --create --topic cluster-check \
  --partitions 3 --replication-factor 3
```

Inspect the placement:

```bash
~/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka1:9092 \
  --command-config ~/kafka/config/admin.properties \
  --describe --topic cluster-check
```

Each partition shows `Replicas: 1,2,3` in some order and `Isr: 1,2,3`.

**Predict before you run.** Stop the broker that leads partition 0. What should
`--describe` show afterwards, and will a producer with `acks=all` still succeed?

Now do it. On the leader of partition 0:

```bash
sudo systemctl stop kafka
```

From a surviving broker, describe again: the partition has a new leader, `Isr`
is down to two, and `acks=all` writes still succeed because
`min.insync.replicas=2` is satisfied. Bring it back:

```bash
sudo systemctl start kafka
```

Within a few seconds `Isr` returns to three.

This is the most convincing demo in the defence and it is impossible on a
single broker. Record it.

## Deliverables from this stage

- `project/aws-lab.sh` — provisioning
- broker configs committed as `project/config/kafka{1,2,3}.properties` with
  passwords replaced by placeholders
- `project/config/admin.properties.example`
- terminal captures of the quorum status and the broker-failure test

## What comes next

1. Terraform pointed at the cluster; all topics and ACLs declared there, no
   `kafka-topics.sh --create` outside this document
2. Schema Registry on `observe`, `kafkastore.topic.replication.factor=3`
3. JMX exporter on all three brokers, Prometheus and Grafana on `observe`
4. Streams application on `apps`, principal `streams`

## Answer to the Part 3 question

The broker's keystore holds the CA certificate so it can present the full chain
to a connecting peer. Without that link, a client that trusts the CA still
cannot build a path from the broker's leaf certificate up to the CA it trusts,
and the handshake fails with an unknown-CA error even though the CA sits in the
client's truststore.
