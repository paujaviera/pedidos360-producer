#!/usr/bin/env bash
# Crea los topicos del proyecto de forma replicable (alternativa al microservicio admin).
# Uso: ./crear-topicos.sh
set -euo pipefail
CONTAINER="${CONTAINER:-kafka1}"
BROKER="${BROKER:-kafka1:29092,kafka2:29093,kafka3:29094}"

crear() {
  docker exec "$CONTAINER" kafka-topics --bootstrap-server "$BROKER" --create --if-not-exists "$@"
}

# Flujo de eventos de pedidos: se conserva 7 dias
crear --topic pedidos.eventos --partitions 3 --replication-factor 3 \
      --config cleanup.policy=delete --config retention.ms=604800000 \
      --config min.insync.replicas=2

# Ultimo estado por pedido (key = id): compactado
crear --topic pedidos.estado --partitions 3 --replication-factor 3 \
      --config cleanup.policy=compact --config min.cleanable.dirty.ratio=0.1 \
      --config segment.ms=60000 --config delete.retention.ms=100 \
      --config min.insync.replicas=2

# Mensajes que no se pudieron procesar: 30 dias
crear --topic pedidos.dlt --partitions 3 --replication-factor 3 \
      --config cleanup.policy=delete --config retention.ms=2592000000 \
      --config min.insync.replicas=2

echo "--- Topicos ---"
docker exec "$CONTAINER" kafka-topics --bootstrap-server "$BROKER" --describe
