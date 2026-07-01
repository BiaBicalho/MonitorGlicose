#!/bin/bash
set -e

KAFKA_VERSION="3.7.0"
KAFKA_DIR="kafka_${KAFKA_VERSION}"
KAFKA_TGZ="${KAFKA_DIR}.tgz"
KAFKA_URL="https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/kafka_2.13-${KAFKA_VERSION}.tgz"
KAFKA_HOME="$(pwd)/setup/${KAFKA_DIR}"

echo "================================================"
echo "  KAFKA ${KAFKA_VERSION} — Modo KRaft"
echo "================================================"

if [ ! -d "$KAFKA_HOME" ]; then
    echo ""
    echo "[1/4] Baixando Kafka ${KAFKA_VERSION}..."
    curl -L "$KAFKA_URL" -o "setup/${KAFKA_TGZ}"
    echo "[2/4] Extraindo..."
    tar -xzf "setup/${KAFKA_TGZ}" -C setup/
    mv "setup/kafka_2.13-${KAFKA_VERSION}" "$KAFKA_HOME"
    rm "setup/${KAFKA_TGZ}"
    echo "      Kafka extraído em: $KAFKA_HOME"
else
    echo "[1/4] Kafka já baixado. Pulando download."
    echo "[2/4] Pulando extração."
fi

echo ""
echo "[3/4] Configurando KRaft..."

CLUSTER_ID=$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)
echo "      Cluster ID gerado: $CLUSTER_ID"

"$KAFKA_HOME/bin/kafka-storage.sh" format \
    -t "$CLUSTER_ID" \
    -c "$KAFKA_HOME/config/kraft/server.properties" \
    --ignore-formatted

echo "[4/4] Iniciando Kafka broker..."
echo ""
echo "  Tópico 'glicose-stream' será criado automaticamente."
echo "  Para parar o Kafka: Ctrl+C"
echo ""
echo "================================================"

"$KAFKA_HOME/bin/kafka-server-start.sh" \
    "$KAFKA_HOME/config/kraft/server.properties"