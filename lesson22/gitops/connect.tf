# lesson22 — Kafka Connect topics + ACLs
# Additive to lesson7/gitops. Reuses the existing Mongey/kafka provider config there.
# Terraform owns topics/ACLs exclusively — no CLI creation in the lab.
#
# Connect worker authenticates as User:bob (existing principal, bob-pass).
# Idempotent producer (default since Kafka 3.0) needs only topic-level Write in 4.x — no
# separate cluster IdempotentWrite ACL required.

locals {
  # Internal worker topics — all compacted, RF=1 on the single-node broker.
  connect_internal_topics = {
    "connect-configs" = { partitions = 1, config = { "cleanup.policy" = "compact" } }
    "connect-offsets" = { partitions = 1, config = { "cleanup.policy" = "compact" } }
    "connect-status"  = { partitions = 1, config = { "cleanup.policy" = "compact" } }
  }

  # Data topics: CDC output, unwrapped output, sink DLQ.
  connect_data_topics = {
    "postgres.inventory.customers"      = { partitions = 1, config = {} }
    "postgres.inventory.customers.flat" = { partitions = 1, config = {} }
    "dlq_jdbc_sink"                     = { partitions = 1, config = {} }
  }

  connect_all_topics = merge(local.connect_internal_topics, local.connect_data_topics)

  connect_principal = "User:bob"
  connect_topic_ops = ["Read", "Write", "Describe"]

  # setproduct → one ACL per (topic, operation) pair.
  connect_topic_acls = {
    for pair in setproduct(keys(local.connect_all_topics), local.connect_topic_ops) :
    "${pair[0]}:${pair[1]}" => { topic = pair[0], operation = pair[1] }
  }
}

resource "kafka_topic" "connect" {
  for_each           = local.connect_all_topics
  name               = each.key
  replication_factor = 1
  partitions         = each.value.partitions
  config             = each.value.config
}

resource "kafka_acl" "connect_topics" {
  for_each                     = local.connect_topic_acls
  resource_name                = each.value.topic
  resource_type                = "Topic"
  resource_pattern_type_filter = "Literal"
  acl_principal                = local.connect_principal
  acl_host                     = "*"
  acl_operation                = each.value.operation
  acl_permission_type          = "Allow"
}

# Worker group.id (connect-lab) and per-sink consumer groups (connect-<name>) both start
# with "connect-" → one Prefixed Group Read covers them.
resource "kafka_acl" "connect_group" {
  resource_name                = "connect-"
  resource_type                = "Group"
  resource_pattern_type_filter = "Prefixed"
  acl_principal                = local.connect_principal
  acl_host                     = "*"
  acl_operation                = "Read"
  acl_permission_type          = "Allow"
}
