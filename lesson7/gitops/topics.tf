# Topics managed by Terraform.
#
# - orders, payments, user-profiles: lesson 7 GitOps demo topics
# - logs: hw2 pipeline topic (Filebeat → Kafka → Vector → OpenSearch)
# - producer-lab: lesson 8 Producer API examples (Ex1–Ex5)

resource "kafka_topic" "orders" {
  name               = "orders"
  partitions         = 3
  replication_factor = 1

  config = {
    "cleanup.policy"   = "delete"
    "retention.ms"     = "604800000"
    "compression.type" = "producer"
  }
}

resource "kafka_topic" "payments" {
  name               = "payments"
  partitions         = 3
  replication_factor = 1

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "604800000"
  }
}

resource "kafka_topic" "user_profiles" {
  name               = "user-profiles"
  partitions         = 1
  replication_factor = 1

  config = {
    "cleanup.policy" = "compact"
    "segment.ms"     = "60000"
  }
}

# hw2 pipeline topic. Owned by Terraform from lesson 7 onward.
resource "kafka_topic" "logs" {
  name               = "logs"
  partitions         = 3
  replication_factor = 1

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "86400000" # 1 day — log data, short retention
  }

  lifecycle {
    prevent_destroy = true
  }
}

# lesson 8 Producer API lab topic. 3 partitions so key-based partitioning
# (Ex4) and sticky partitioner behavior (Ex1) are observable.
resource "kafka_topic" "producer_lab" {
  name               = "producer-lab"
  partitions         = 3
  replication_factor = 1

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "3600000" # 1 hour — lab data, throwaway
  }
}

# ---------------------------------------------------------------------------
# lesson 10 Transactions / Exactly Once lab topics.
#   tx-a, tx-b : Ex5 atomic multi-topic write; Ex7/Ex8 reuse tx-a
#   tx-inbound, tx-outbound : Ex6 read-process-write (EOS loop)
# Single partition each — visibility and ordering are the point here,
# not parallelism.
# ---------------------------------------------------------------------------

resource "kafka_topic" "tx_a" {
  name               = "tx-a"
  partitions         = 1
  replication_factor = 1

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "3600000"
  }
}

resource "kafka_topic" "tx_b" {
  name               = "tx-b"
  partitions         = 1
  replication_factor = 1

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "3600000"
  }
}

resource "kafka_topic" "tx_inbound" {
  name               = "tx-inbound"
  partitions         = 1
  replication_factor = 1

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "3600000"
  }
}

resource "kafka_topic" "tx_outbound" {
  name               = "tx-outbound"
  partitions         = 1
  replication_factor = 1

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "3600000"
  }
}

# ---------------------------------------------------------------------------
# lesson 14 Kafka Streams DSL lab topics.
#
# Two partitions on the inputs so the repartition step in the aggregation
# and join exercises is observable rather than a no-op. companies and
# customers back GlobalKTables: compacted, because a table is a
# latest-value-per-key view and must survive retention.
# ---------------------------------------------------------------------------

resource "kafka_topic" "streams_dsl_lab" {
  for_each = toset([
    "stock-ticks",
    "stock-transactions",
    "top-shares",
    "windowed-counts",
    "transaction-summary",
    "enriched-summary",
  ])

  name               = each.key
  partitions         = 2
  replication_factor = 1

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "3600000" # 1 hour - lab data, throwaway
  }
}

resource "kafka_topic" "streams_dsl_lookup" {
  for_each = toset(["companies", "customers"])

  name               = each.key
  partitions         = 2
  replication_factor = 1

  config = {
    "cleanup.policy" = "compact"
    "segment.ms"     = "60000"
  }
}

# ---------------------------------------------------------------------------
# lesson 15 Kafka Streams lab topics.
#
#   src-topic / out-topic          : Ex1 upper-case topology
#   purchases                      : shared input for Ex2-Ex4. TWO partitions
#                                    on purpose - Ex4 produces a correct
#                                    per-customer total only because it
#                                    repartitions by customerId first.
#   purchases-masked / rewards /
#   patterns / expensive-purchases /
#   cafe-sales / electronics-sales : Ex2 and Ex3 sinks
#   electronics-events /
#   cafe-events / coupons          : Ex5 windowed join
#   events                         : Ex6 session-window homework
#
# Streams also creates internal topics at runtime (changelog, repartition),
# prefixed with the application.id. Those are NOT declared here - the app
# creates them, which is why the principal needs Create on that prefix in
# acls.tf.
# ---------------------------------------------------------------------------

resource "kafka_topic" "streams_lab" {
  for_each = {
    "src-topic"           = 1
    "out-topic"           = 1
    "purchases"           = 2
    "purchases-masked"    = 1
    "rewards"             = 1
    "patterns"            = 1
    "expensive-purchases" = 1
    "cafe-sales"          = 1
    "electronics-sales"   = 1
    "electronics-events"  = 1
    "cafe-events"         = 1
    "coupons"             = 1
    # 3 partitions: hw4 feeds several keys by hand and the point is that they
    # hash to different partitions, so the app does real per-key work rather
    # than reading one ordered log. lesson15 Ex6 is unaffected.
    "events"              = 3
  }

  name               = each.key
  partitions         = each.value
  replication_factor = 1

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "3600000" # 1 hour - lab data, throwaway
  }
}

# ---------------------------------------------------------------------------
# lesson 16 Kafka Streams lab topics - transactions, Processor API,
# Interactive Queries.
#
#   eos-input / eos-output   : Ex1 exactly_once_v2 on/off. TWO partitions so
#                              the topology has more than one task and the
#                              producer-per-thread behaviour of v2 is
#                              actually being exercised, not assumed.
#   papi-input / papi-output : Ex2 hand-built Topology (addSource /
#                              addProcessor / addSink). Single partition -
#                              the point is graph shape, not parallelism.
#   sensor-readings /
#   sensor-alerts            : Ex3 stateful processor + wall-clock
#                              Punctuator. Two input partitions so the
#                              punctuator runs per task and students see two
#                              independent sweeps.
#   iq-events                : Ex5 Interactive Queries. THREE partitions on
#                              purpose - with two application instances the
#                              assignment is uneven, so some keys are always
#                              remote and queryMetadataForKey has to do real
#                              routing rather than always answering locally.
#
# Ex4 (process() inside a DSL chain) reuses "purchases" from lesson 15
# rather than adding another topic.
#
# As in lessons 14-15, changelog and repartition topics are NOT declared
# here - Streams creates them at runtime under the application.id prefix,
# which is why acls.tf grants Create on "lesson16-".
# ---------------------------------------------------------------------------

resource "kafka_topic" "streams_papi_lab" {
  for_each = {
    "eos-input"       = 2
    "eos-output"      = 2
    "papi-input"      = 1
    "papi-output"     = 1
    "sensor-readings" = 2
    "sensor-alerts"   = 1
    "iq-events"       = 3
  }

  name               = each.key
  partitions         = each.value
  replication_factor = 1

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "3600000" # 1 hour - lab data, throwaway
  }
}

# ---------------------------------------------------------------------------
# lesson 17 Event-Driven Architecture lab topics (Spring for Apache Kafka).
#
# Naming breaks with earlier lessons on purpose: dotted, domain-shaped names
# ("lesson17.order.created") instead of flat lab names. In EDA the topic name
# IS the published contract - "<context>.<aggregate>.<fact>" is what other
# teams read to decide whether to subscribe. Worth the inconsistency.
#
# Every name is past tense. A topic called lesson17.reserve.inventory would
# be a command queue wearing an event topic's clothes, which is the
# "Event as RPC" antipattern from the lecture.
#
# TWO partitions each. One would hide the thing that matters most here:
# events are keyed by orderId, so all events for one order land on one
# partition and stay ordered relative to each other, while different orders
# process in parallel. With a single partition students cannot tell ordering
# guarantees from accidental serialisation.
#
#   order.created                  : orders publishes; payments, inventory,
#                                    audit and the Streams router all consume
#                                    independently (Pub/Sub - one write, four
#                                    consumer groups)
#   payment.authorized|rejected    : payments publishes its decision as a
#   inventory.reserved|rejected    : inventory does the same. Business
#                                    failure is a FACT on its own topic, not
#                                    an exception - that is why rejected has
#                                    a topic at all
#   order.confirmed|cancelled      : saga publishes the terminal decision
#                                    after correlating the two above
#   order.high-value|regular       : Kafka Streams router sinks
# ---------------------------------------------------------------------------

resource "kafka_topic" "eda_lab" {
  for_each = toset([
    "lesson17.order.created",
    "lesson17.payment.authorized",
    "lesson17.payment.rejected",
    "lesson17.inventory.reserved",
    "lesson17.inventory.rejected",
    "lesson17.order.confirmed",
    "lesson17.order.cancelled",
    "lesson17.order.high-value",
    "lesson17.order.regular",
  ])

  name               = each.key
  partitions         = 2
  replication_factor = 1

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "3600000" # 1 hour - lab data, throwaway
  }
}

# Dead letter topics.
#
# DeadLetterPublishingRecoverer resolves the destination as
# "<source topic>.dlt" for whichever topic the failing listener was reading -
# not just order.created. A listener on payment.authorized that throws needs
# lesson17.payment.authorized.dlt to already exist, because bob has no
# Cluster Create and auto-create is off. Declaring only the one DLT the demo
# happens to exercise leaves the others as a trap for the first student who
# breaks a different listener.
#
# Partition count MUST match the source topic. The recoverer copies
# record.partition() into the destination, so a 1-partition DLT behind a
# 2-partition source fails the send with an unknown partition.
#
# Longer retention than the sources: a DLT nobody reads within the hour is a
# DLT that silently discarded the evidence.

resource "kafka_topic" "eda_lab_dlt" {
  for_each = toset([
    "lesson17.order.created.dlt",
    "lesson17.payment.authorized.dlt",
    "lesson17.payment.rejected.dlt",
    "lesson17.inventory.reserved.dlt",
    "lesson17.inventory.rejected.dlt",
    "lesson17.order.confirmed.dlt",
    "lesson17.order.cancelled.dlt",
  ])

  name               = each.key
  partitions         = 2
  replication_factor = 1

  config = {
    "cleanup.policy" = "delete"
    "retention.ms"   = "86400000" # 1 day - failures outlive the lab session
  }
}
