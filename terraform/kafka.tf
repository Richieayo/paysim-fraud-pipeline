provider "docker" {} # host comes from DOCKER_HOST in .env

resource "docker_network" "paysim" {
  name = "paysim"
}

resource "docker_image" "kafka" {
  name         = "apache/kafka:3.9.1"
  keep_locally = true # destroy keeps the image, so rebuilds don't re-download it
}

resource "docker_container" "kafka" {
  name     = "kafka"
  hostname = "kafka"
  image    = docker_image.kafka.image_id
  restart  = "unless-stopped"

  networks_advanced {
    name    = docker_network.paysim.name
    aliases = ["kafka"]
  }

  ports {
    internal = 9092
    external = var.kafka_external_port
  }

  # Single-node KRaft: this one process is both broker and controller (no ZooKeeper)
  env = [
    "KAFKA_NODE_ID=1",
    "KAFKA_PROCESS_ROLES=broker,controller",
    "KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093",
    "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
    "KAFKA_LISTENERS=INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093",
    "KAFKA_ADVERTISED_LISTENERS=INTERNAL://kafka:19092,EXTERNAL://${var.kafka_advertised_host}:${var.kafka_external_port}",
    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT",
    "KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL",
    "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
    "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
    "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
    "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
    "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false",
  ]

  # Docker itself checks the broker answers; runs inside the container, so no host-shell quoting
  healthcheck {
    test         = ["CMD-SHELL", "/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list"]
    interval     = "5s"
    timeout      = "15s"
    start_period = "10s"
    retries      = 20
  }

  # Terraform doesn't mark the container created until it is healthy
  wait         = true
  wait_timeout = 180
}

locals {
  kafka_topics = {
    "paysim.transactions" = 3 # partitions; keyed by account, so one account always lands in one partition
  }
}

# Broker is guaranteed healthy by now, so this is a plain command: no loop, no nested quotes
resource "terraform_data" "kafka_topics" {
  for_each         = local.kafka_topics
  triggers_replace = [docker_container.kafka.id]

  provisioner "local-exec" {
    command = "docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --topic ${each.key} --partitions ${each.value} --replication-factor 1"
  }
}

output "kafka_bootstrap_external" {
  value = "${var.kafka_advertised_host}:${var.kafka_external_port}"
}