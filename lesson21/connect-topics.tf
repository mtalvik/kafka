# Lisa need lesson7/gitops topic-määratlustesse (for_each map'i).
# Connecti kolm olekuteemat + demo teema. RF=1 üksik-node'il.
# Olekuteemad on compact, konkreetsete partitsioonide arvudega — need pole suvalised:
#   config  = 1 partitsioon (nõue), offset = 25, status = 5.
# admin.auto-create on off, seega Connect ei tekita neid ise — Terraform omab.

locals {
  connect_topics = {
    "connect-configs" = {
      partitions         = 1
      replication_factor = 1
      config = {
        "cleanup.policy" = "compact"
      }
    }
    "connect-offsets" = {
      partitions         = 25
      replication_factor = 1
      config = {
        "cleanup.policy" = "compact"
      }
    }
    "connect-status" = {
      partitions         = 5
      replication_factor = 1
      config = {
        "cleanup.policy" = "compact"
      }
    }
    "data" = {
      partitions         = 1
      replication_factor = 1
      config = {}
    }
  }
}

# ACL-id: bob vajab neile teemadele READ + WRITE, olekuteemadele ka
# consumer-grupile connect-demo READ. Lisa need oma setproduct locals'isse,
# ma ei kirjuta neid üle, sest sinu ACL-muster on gitops'is juba paigas.
