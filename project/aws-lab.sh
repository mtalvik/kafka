#!/usr/bin/env bash
# Provision the 5-node Kafka cluster for the final project.
#
# Hosts:
#   kafka1   t3.small,  20 GB   Apache Kafka 4.3 (KRaft combined: controller + broker)
#   kafka2   t3.small,  20 GB   Apache Kafka 4.3 (KRaft combined: controller + broker)
#   kafka3   t3.small,  20 GB   Apache Kafka 4.3 (KRaft combined: controller + broker)
#   apps     t3.medium, 20 GB   Kafka Streams, Kafka Connect, Spring consumer, Gradle
#   observe  t3.large,  40 GB   OpenSearch, Prometheus, Grafana, Kafbat UI, Schema Registry
#
# All instances are pinned to a single availability zone so that broker
# replication traffic stays intra-AZ (lower latency, no cross-AZ transfer cost).
#
# Differences from the hw2 lab script:
#   - five hosts instead of three; three of them are brokers
#   - explicit subnet so every node lands in the same AZ
#   - extra ports: 3000 (Grafana), 8081 (Schema Registry), 8083 (Connect REST),
#     9090 (Prometheus), 9404 (JMX exporter)
#   - `quorum` subcommand prints the controller.quorum.voters string
#   - `hosts` subcommand prints /etc/hosts lines for the private network
#
# Usage: see `aws-lab.sh help`

set -euo pipefail

# ----------------------------------------------------------------------------
# Configuration
# ----------------------------------------------------------------------------

PROJECT="otus-kafka-project"
REGION="${AWS_REGION:-eu-north-1}"
AZ="${AWS_AZ:-eu-north-1a}"
KEY_NAME="${PROJECT}-key"
SG_NAME="${PROJECT}-sg"
HOSTS=(kafka1 kafka2 kafka3 apps observe)
BROKERS=(kafka1 kafka2 kafka3)
KEY_PATH="${HOME}/.ssh/${KEY_NAME}.pem"
UBUNTU_OWNER_ID="099720109477"
PORTS=(22 3000 5601 8080 8081 8083 9090 9092 9093 9404)

# KRaft node ids are assigned by position in BROKERS: kafka1=1, kafka2=2, kafka3=3
CONTROLLER_PORT=9093

host_type() {
  case "$1" in
    apps)    echo "t3.medium" ;;
    observe) echo "t3.large" ;;
    *)       echo "t3.small" ;;
  esac
}

host_disk() {
  case "$1" in
    observe) echo 40 ;;
    *)       echo 20 ;;
  esac
}

node_id() {
  local host="$1" i
  for i in "${!BROKERS[@]}"; do
    [[ "${BROKERS[$i]}" == "$host" ]] && { echo $((i + 1)); return; }
  done
  echo ""
}

# ----------------------------------------------------------------------------
# Output helpers
# ----------------------------------------------------------------------------

log()  { printf '%s\n' "$*"; }
err()  { printf 'error: %s\n' "$*" >&2; }
die()  { err "$*"; exit 1; }

is_cloudshell() {
  [[ -n "${AWS_EXECUTION_ENV:-}" ]] && [[ "${AWS_EXECUTION_ENV}" == *CloudShell* ]]
}

usage() {
  cat <<EOF
Usage: $(basename "$0") <command> [args]

Commands:
  up                    Provision security group, key pair, and all instances
  info                  Print current state
  quorum                Print controller.quorum.voters for server.properties
  hosts                 Print /etc/hosts lines for the private network
  ssh <host> [cmd]      SSH into kafka1|kafka2|kafka3|apps|observe
  scp <src> <host:dst>  Copy file to host
  stop                  Stop instances (storage preserved, EBS still billed)
  start                 Start instances
  down                  Terminate instances and delete security group + key
  add-ip <ip>           Authorize an additional IP on all configured ports

Environment:
  AWS_REGION   default: eu-north-1
  AWS_AZ       default: eu-north-1a
  MY_IP        override IP detection
EOF
}

# ----------------------------------------------------------------------------
# AWS lookups
# ----------------------------------------------------------------------------

get_account_id() {
  aws sts get-caller-identity --query Account --output text
}

get_default_vpc() {
  aws ec2 describe-vpcs --filters Name=isDefault,Values=true \
    --query 'Vpcs[0].VpcId' --output text
}

get_subnet_in_az() {
  aws ec2 describe-subnets \
    --filters "Name=vpc-id,Values=$1" "Name=availability-zone,Values=${AZ}" \
    --query 'Subnets[0].SubnetId' --output text
}

get_latest_ubuntu_ami() {
  aws ec2 describe-images \
    --owners "$UBUNTU_OWNER_ID" \
    --filters \
      'Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*' \
      'Name=state,Values=available' \
      'Name=architecture,Values=x86_64' \
    --query 'sort_by(Images, &CreationDate) | [-1].ImageId' --output text
}

get_my_ip() {
  if [[ -n "${MY_IP:-}" ]]; then
    echo "$MY_IP"
  else
    curl -fsS https://checkip.amazonaws.com | tr -d '[:space:]'
  fi
}

get_sg_id() {
  aws ec2 describe-security-groups \
    --filters "Name=group-name,Values=${SG_NAME}" \
    --query 'SecurityGroups[0].GroupId' --output text 2>/dev/null || echo None
}

get_instance_id() {
  aws ec2 describe-instances \
    --filters \
      "Name=tag:Name,Values=${PROJECT}-$1" \
      'Name=instance-state-name,Values=pending,running,stopping,stopped' \
    --query 'Reservations[].Instances[].InstanceId' --output text
}

get_all_instance_ids() {
  aws ec2 describe-instances \
    --filters \
      "Name=tag:Project,Values=${PROJECT}" \
      'Name=instance-state-name,Values=pending,running,stopping,stopped' \
    --query 'Reservations[].Instances[].InstanceId' --output text
}

get_public_dns() {
  aws ec2 describe-instances \
    --filters \
      "Name=tag:Name,Values=${PROJECT}-$1" \
      'Name=instance-state-name,Values=running' \
    --query 'Reservations[].Instances[].PublicDnsName' --output text
}

get_private_ip() {
  aws ec2 describe-instances \
    --filters \
      "Name=tag:Name,Values=${PROJECT}-$1" \
      'Name=instance-state-name,Values=running' \
    --query 'Reservations[].Instances[].PrivateIpAddress' --output text
}

# ----------------------------------------------------------------------------
# Security group ingress
# ----------------------------------------------------------------------------

authorize_ports_for_ip() {
  local sg_id="$1" ip="$2" port
  for port in "${PORTS[@]}"; do
    aws ec2 authorize-security-group-ingress \
      --group-id "$sg_id" --protocol tcp --port "$port" \
      --cidr "${ip}/32" 2>/dev/null || true
  done
}

# Brokers replicate to each other and Prometheus scrapes them; allowing the
# group to talk to itself on all ports covers 9092, 9093 and 9404 at once.
authorize_self_reference() {
  aws ec2 authorize-security-group-ingress \
    --group-id "$1" --source-group "$1" --protocol all 2>/dev/null || true
}

ensure_my_ip_authorized() {
  local sg_id ip
  sg_id=$(get_sg_id)
  [[ -z "$sg_id" || "$sg_id" == None ]] && return
  ip=$(get_my_ip)
  authorize_ports_for_ip "$sg_id" "$ip" >/dev/null
}

# ----------------------------------------------------------------------------
# Commands
# ----------------------------------------------------------------------------

cmd_up() {
  log "account=$(get_account_id) region=${REGION} az=${AZ}"

  local vpc_id subnet_id ami_id my_ip sg_id
  vpc_id=$(get_default_vpc)
  [[ "$vpc_id" == None ]] && die "no default VPC in ${REGION}"

  subnet_id=$(get_subnet_in_az "$vpc_id")
  [[ -z "$subnet_id" || "$subnet_id" == None ]] && die "no subnet in ${AZ}"

  ami_id=$(get_latest_ubuntu_ami)
  my_ip=$(get_my_ip)

  log "vpc=${vpc_id} subnet=${subnet_id} ami=${ami_id} operator_ip=${my_ip}"

  # Key pair
  if ! aws ec2 describe-key-pairs --key-names "$KEY_NAME" >/dev/null 2>&1; then
    mkdir -p "$(dirname "$KEY_PATH")"
    aws ec2 create-key-pair --key-name "$KEY_NAME" \
      --query KeyMaterial --output text > "$KEY_PATH"
    chmod 600 "$KEY_PATH"
    log "created key pair: ${KEY_NAME} (${KEY_PATH})"
  fi

  # Security group
  sg_id=$(get_sg_id)
  if [[ "$sg_id" == None || -z "$sg_id" ]]; then
    sg_id=$(aws ec2 create-security-group \
      --group-name "$SG_NAME" \
      --description "Kafka final project cluster" \
      --vpc-id "$vpc_id" \
      --query GroupId --output text)
    aws ec2 create-tags --resources "$sg_id" \
      --tags "Key=Project,Value=${PROJECT}" "Key=Name,Value=${SG_NAME}"
    log "created security group: ${sg_id}"
  fi

  authorize_ports_for_ip "$sg_id" "$my_ip"
  authorize_self_reference "$sg_id"

  # Instances
  local host name type disk existing iid nid
  for host in "${HOSTS[@]}"; do
    name="${PROJECT}-${host}"
    type=$(host_type "$host")
    disk=$(host_disk "$host")
    nid=$(node_id "$host")
    existing=$(get_instance_id "$host")

    if [[ -n "$existing" ]]; then
      log "exists: ${name} (${existing}, ${type}, ${disk}GB)"
      continue
    fi

    iid=$(aws ec2 run-instances \
      --image-id "$ami_id" \
      --instance-type "$type" \
      --key-name "$KEY_NAME" \
      --security-group-ids "$sg_id" \
      --subnet-id "$subnet_id" \
      --block-device-mappings "[{\"DeviceName\":\"/dev/sda1\",\"Ebs\":{\"VolumeSize\":${disk},\"VolumeType\":\"gp3\",\"DeleteOnTermination\":true}}]" \
      --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=${name}},{Key=Project,Value=${PROJECT}},{Key=Role,Value=${host}},{Key=NodeId,Value=${nid:-none}}]" \
      --query 'Instances[0].InstanceId' --output text)
    log "launched: ${name} (${iid}, ${type}, ${disk}GB, node.id=${nid:-n/a})"
  done

  local all_ids
  all_ids=$(get_all_instance_ids)
  if [[ -n "$all_ids" ]]; then
    # shellcheck disable=SC2086
    aws ec2 wait instance-running --instance-ids $all_ids
  fi

  cmd_info

  if is_cloudshell; then
    cat <<EOF

Note: when run from CloudShell, the security group is opened for
CloudShell's egress IP. To access from another network, run:

  $(basename "$0") add-ip <ip>
EOF
  fi
}

cmd_info() {
  echo
  aws ec2 describe-instances \
    --filters \
      "Name=tag:Project,Values=${PROJECT}" \
      'Name=instance-state-name,Values=pending,running,stopping,stopped' \
    --query "Reservations[].Instances[].{\
Name:Tags[?Key=='Name']|[0].Value,\
State:State.Name,\
Type:InstanceType,\
PublicDNS:PublicDnsName,\
PrivateIP:PrivateIpAddress,\
AZ:Placement.AvailabilityZone}" \
    --output table

  local host dns ip
  echo
  echo "SSH:"
  for host in "${HOSTS[@]}"; do
    dns=$(get_public_dns "$host" 2>/dev/null || true)
    [[ -n "$dns" && "$dns" != None ]] && \
      printf '  %-8s ssh -i %s ubuntu@%s\n' "$host" "$KEY_PATH" "$dns"
  done

  echo
  echo "Private IPs:"
  for host in "${HOSTS[@]}"; do
    ip=$(get_private_ip "$host" 2>/dev/null || true)
    [[ -n "$ip" && "$ip" != None ]] && \
      printf '  %-8s %s\n' "$host" "$ip"
  done

  echo
  dns=$(get_public_dns observe 2>/dev/null || true)
  if [[ -n "$dns" && "$dns" != None ]]; then
    echo "URLs:"
    echo "  Grafana                http://${dns}:3000"
    echo "  Prometheus             http://${dns}:9090"
    echo "  OpenSearch Dashboards  http://${dns}:5601"
    echo "  Kafbat UI              http://${dns}:8080"
    echo "  Schema Registry        http://${dns}:8081"
  fi
  dns=$(get_public_dns apps 2>/dev/null || true)
  if [[ -n "$dns" && "$dns" != None ]]; then
    echo "  Kafka Connect REST     http://${dns}:8083"
  fi
}

# controller.quorum.voters=1@ip1:9093,2@ip2:9093,3@ip3:9093
cmd_quorum() {
  local host ip nid out=""
  for host in "${BROKERS[@]}"; do
    ip=$(get_private_ip "$host")
    [[ -z "$ip" || "$ip" == None ]] && die "host ${host} not running"
    nid=$(node_id "$host")
    out+="${nid}@${ip}:${CONTROLLER_PORT},"
  done
  echo "controller.quorum.voters=${out%,}"
}

# /etc/hosts lines so broker configs can use names instead of raw IPs
cmd_hosts() {
  local host ip
  for host in "${HOSTS[@]}"; do
    ip=$(get_private_ip "$host" 2>/dev/null || true)
    [[ -n "$ip" && "$ip" != None ]] && printf '%s  %s\n' "$ip" "$host"
  done
}

cmd_ssh() {
  local host="${1:-}"
  shift || true
  [[ -z "$host" ]] && die "usage: ssh <kafka1|kafka2|kafka3|apps|observe> [command]"
  ensure_my_ip_authorized
  local dns
  dns=$(get_public_dns "$host")
  [[ -z "$dns" || "$dns" == None ]] && die "host ${host} not running"
  if (( $# > 0 )); then
    ssh -i "$KEY_PATH" -o StrictHostKeyChecking=accept-new "ubuntu@${dns}" "$@"
  else
    ssh -i "$KEY_PATH" -o StrictHostKeyChecking=accept-new "ubuntu@${dns}"
  fi
}

cmd_scp() {
  local src="${1:-}" dst="${2:-}"
  [[ -z "$src" || -z "$dst" ]] && die "usage: scp <local-src> <host:remote-dst>"
  ensure_my_ip_authorized
  local host="${dst%%:*}" path="${dst#*:}" dns
  dns=$(get_public_dns "$host")
  [[ -z "$dns" || "$dns" == None ]] && die "host ${host} not running"
  scp -i "$KEY_PATH" -o StrictHostKeyChecking=accept-new "$src" "ubuntu@${dns}:${path}"
}

cmd_stop() {
  local ids
  ids=$(get_all_instance_ids)
  [[ -z "$ids" ]] && { log "nothing to stop"; return; }
  # shellcheck disable=SC2086
  aws ec2 stop-instances --instance-ids $ids >/dev/null
  log "stopping: $ids"
  log "note: private IPs change on restart - re-run 'quorum' and 'hosts' after 'start'"
}

cmd_start() {
  local ids
  ids=$(get_all_instance_ids)
  [[ -z "$ids" ]] && { log "no instances; run 'up' first"; return; }
  # shellcheck disable=SC2086
  aws ec2 start-instances --instance-ids $ids >/dev/null
  # shellcheck disable=SC2086
  aws ec2 wait instance-running --instance-ids $ids
  ensure_my_ip_authorized
  cmd_info
}

cmd_down() {
  printf "destroy all %s resources in account %s? type 'destroy' to confirm: " \
    "$PROJECT" "$(get_account_id)"
  read -r confirm
  [[ "$confirm" == destroy ]] || { log "aborted"; exit 0; }

  local ids sg_id
  ids=$(get_all_instance_ids)
  if [[ -n "$ids" ]]; then
    # shellcheck disable=SC2086
    aws ec2 terminate-instances --instance-ids $ids >/dev/null
    # shellcheck disable=SC2086
    aws ec2 wait instance-terminated --instance-ids $ids
    log "terminated: $ids"
  fi

  sg_id=$(get_sg_id)
  if [[ -n "$sg_id" && "$sg_id" != None ]]; then
    local i
    for i in 1 2 3 4 5; do
      aws ec2 delete-security-group --group-id "$sg_id" 2>/dev/null && \
        { log "deleted sg: ${sg_id}"; break; } || sleep 5
    done
  fi

  aws ec2 describe-key-pairs --key-names "$KEY_NAME" >/dev/null 2>&1 && \
    aws ec2 delete-key-pair --key-name "$KEY_NAME" && log "deleted key pair"

  [[ -f "$KEY_PATH" ]] && log "local key retained: ${KEY_PATH}"
}

cmd_add_ip() {
  local ip="${1:-}"
  [[ -z "$ip" ]] && die "usage: add-ip <ip-address>"
  [[ "$ip" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ ]] || die "invalid IP: ${ip}"

  local sg_id
  sg_id=$(get_sg_id)
  [[ -z "$sg_id" || "$sg_id" == None ]] && die "security group ${SG_NAME} not found"
  authorize_ports_for_ip "$sg_id" "$ip"
  log "authorized: ${ip}"
}

# ----------------------------------------------------------------------------
# Dispatch
# ----------------------------------------------------------------------------

cmd="${1:-}"; shift || true
case "$cmd" in
  up)              cmd_up "$@" ;;
  info)            cmd_info "$@" ;;
  quorum)          cmd_quorum "$@" ;;
  hosts)           cmd_hosts "$@" ;;
  ssh)             cmd_ssh "$@" ;;
  scp)             cmd_scp "$@" ;;
  stop)            cmd_stop "$@" ;;
  start)           cmd_start "$@" ;;
  down)            cmd_down "$@" ;;
  add-ip)          cmd_add_ip "$@" ;;
  ''|-h|--help|help) usage ;;
  *)               err "unknown command: ${cmd}"; usage; exit 2 ;;
esac
