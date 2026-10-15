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
}

output "kafka_bootstrap_external" {
  value = "${var.kafka_advertised_host}:${var.kafka_external_port}"
}