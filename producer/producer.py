"""
producer.py
-----------
Lê o dataset do Kaggle, enriquece cada leitura com os campos de contexto em tempo real (timestamp, estado fisiológico, atividade física e ingestão de carboidratos) e publica continuamente no Kafka.

Também salva um CSV com a última geração de dados enriquecidos em data/dados_atualizados.csv — útil para inspeção e para alimentar o treino do modelo com uma amostra realista do que o sistema processa.

Execute com o Kafka já rodando:
    python producer/producer.py
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BOOTSTRAP = "localhost:9092"
TOPICO          = "glicose-stream"
INTERVALO_SEG   = 1.0

DATA_PATH       = "data/diabetes.csv"
CSV_ATUALIZADO  = "data/dados_atualizados.csv"

N_PACIENTES = 200

ESTADOS = ["jejum", "pos_refeicao", "exercicio", "repouso"]

ATIVIDADE_POR_ESTADO = {
    "jejum":        (0,   20),
    "pos_refeicao": (0,   30),
    "exercicio":    (60, 150),
    "repouso":      (0,   10),
}

CARBO_POR_ESTADO = {
    "jejum":        (0,   5),
    "pos_refeicao": (30, 120),
    "exercicio":    (10,  40),
    "repouso":      (0,  15),
}

VARIACAO_GLICOSE = {
    "jejum":        (-10,  5),
    "pos_refeicao": ( 10, 40),
    "exercicio":    (-20,  5),
    "repouso":      ( -5,  5),
}


def conectar_kafka(retries=10, espera=3):
    for i in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            )
            print(f"✅ Conectado ao Kafka ({KAFKA_BOOTSTRAP})")
            return producer

        except NoBrokersAvailable:
            print(f"⏳ Kafka não disponível. Tentativa {i}/{retries}...")
            time.sleep(espera)

    raise ConnectionError("❌ Não foi possível conectar ao Kafka.")


def enriquecer(row, patient_id):
    """
    Gera uma NOVA leitura simulada a partir da linha original do dataset.
    Chamada a cada ciclo — por isso o estado e a variação de glicose
    mudam toda vez, simulando leituras reais ao longo do tempo.
    """
    estado = random.choice(ESTADOS)

    vmin, vmax = VARIACAO_GLICOSE[estado]
    glicose = max(
        50.0,
        float(row["blood_glucose_level"]) + random.uniform(vmin, vmax)
    )

    amin, amax = ATIVIDADE_POR_ESTADO[estado]
    cmin, cmax = CARBO_POR_ESTADO[estado]

    return {
        "patient_id":             patient_id,
        "timestamp":              datetime.now(timezone.utc).isoformat(),
        "gender":                 str(row["gender"]),
        "age":                    int(row["age"]),
        "hypertension":           int(row["hypertension"]),
        "heart_disease":          int(row["heart_disease"]),
        "smoking_history":        str(row["smoking_history"]),
        "bmi":                    round(float(row["bmi"]), 1),
        "HbA1c_level":            float(row["HbA1c_level"]),
        "blood_glucose_level":    round(glicose, 1),
        "diabetes":               int(row["diabetes"]),
        "estado":                 estado,
        "atividade_fisica":       round(random.uniform(amin, amax), 1),
        "ingestao_carboidratos":  round(random.uniform(cmin, cmax), 1),
    }


def gerar_csv_atualizado(registros):
    """
    Salva a leitura mais recente de cada paciente em CSV.
    Sobrescrito a cada ciclo — serve como um snapshot do
    estado atual do sistema, não como histórico completo
    (o histórico completo fica no Kafka).
    """
    df_atualizado = pd.DataFrame(registros)
    df_atualizado.to_csv(CSV_ATUALIZADO, index=False)
    return df_atualizado


def main():
    print("=" * 55)
    print("  PRODUCER — MONITORAMENTO DE GLICOSE")
    print("=" * 55)

    df = pd.read_csv(DATA_PATH)

    amostra = (
        df.sample(n=N_PACIENTES, random_state=42)
        .reset_index(drop=True)
    )

    ids = {
        i: f"PAC-{str(uuid.uuid4())[:8].upper()}"
        for i in range(N_PACIENTES)
    }

    print(f"\n📂 Dataset carregado | 👥 Simulando {N_PACIENTES} pacientes")

    producer = conectar_kafka()

    print(f"\n📡 Publicando em '{TOPICO}' — Ctrl+C para parar\n")
    print(f"{'Timestamp':<26} {'Paciente':<14} {'Glicose':>8}  {'Estado':<14} Risco")
    print("─" * 72)

    enviados = 0
    try:
        while True:
            # A cada ciclo, gera uma NOVA leitura simulada para cada paciente
            # (cada chamada de enriquecer() sorteia um novo estado e uma
            # nova variação de glicose — por isso os dados mudam a cada loop)
            registros = []
            for i, row in amostra.iterrows():
                reg = enriquecer(row, ids[i])
                registros.append(reg)
                producer.send(TOPICO, value=reg)

                g = reg["blood_glucose_level"]
                h = reg["HbA1c_level"]
                if g >= 126 or h >= 6.5:
                    risco = "🔴 CRÍTICO"
                elif g >= 100 or h >= 5.7:
                    risco = "🟡 ATENÇÃO"
                else:
                    risco = "🟢 NORMAL"

                enviados += 1
                print(
                    f"{reg['timestamp'][:25]:<26} "
                    f"{reg['patient_id']:<14} "
                    f"{g:>7.1f}   "
                    f"{reg['estado']:<14} "
                    f"{risco}"
                )

            producer.flush()

            # Salva o snapshot mais recente em CSV
            gerar_csv_atualizado(registros)

            print(f"\n  ↑ {enviados} mensagens enviadas | CSV atualizado em '{CSV_ATUALIZADO}'")
            print(f"  Próximo ciclo em {INTERVALO_SEG}s\n")
            time.sleep(INTERVALO_SEG)

    except KeyboardInterrupt:
        print(f"\n⏹  Encerrado. Total: {enviados} mensagens enviadas.")
        producer.close()


if __name__ == "__main__":
    main()