"""
streaming.py
------------
Spark Structured Streaming consumindo o Kafka e aplicando o RandomForest
do pyspark.ml (MLlib)

O modelo é um PipelineModel treinado previamente por
ml/train_model_spark.py. Ele é carregado UMA VEZ aqui, fora do
foreachBatch, e reaplicado a cada micro-batch via .transform() —
direto no DataFrame Spark, sem conversão para Pandas durante a
classificação em si.

Execute com o Kafka e o producer já rodando:
    python spark/streaming.py
"""

import json
import os
import sys
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    FloatType, IntegerType, StringType,
    StructField, StructType
)
from pyspark.ml import PipelineModel

KAFKA_BOOTSTRAP = "localhost:9092"
TOPICO          = "glicose-stream"
MODEL_PATH      = "ml/spark_rf_model"
ALERTAS_PATH    = "data/alertas.json"

LABELS = {0: "Normal", 1: "Atenção", 2: "Crítico"}
EMOJIS = {0: "🟢", 1: "🟡", 2: "🔴"}

# Schema atualizado — inclui o campo "diabetes" que o producer agora envia
SCHEMA = StructType([
    StructField("patient_id",             StringType(),  True),
    StructField("timestamp",              StringType(),  True),
    StructField("age",                    IntegerType(), True),
    StructField("gender",                 StringType(),  True),
    StructField("bmi",                    FloatType(),   True),
    StructField("hypertension",           IntegerType(), True),
    StructField("heart_disease",          IntegerType(), True),
    StructField("smoking_history",        StringType(),  True),
    StructField("HbA1c_level",            FloatType(),   True),
    StructField("blood_glucose_level",    FloatType(),   True),
    StructField("diabetes",               IntegerType(), True),
    StructField("estado",                 StringType(),  True),
    StructField("atividade_fisica",       FloatType(),   True),
    StructField("ingestao_carboidratos",  FloatType(),   True),
])


def verificar_modelo():
    if not os.path.exists(MODEL_PATH):
        print(f"❌ Modelo não encontrado em: {MODEL_PATH}")
        print("   Execute primeiro: python ml/train_model_spark.py")
        sys.exit(1)


def criar_spark():
    return (
        SparkSession.builder
        .appName("MonitoramentoGlicose")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.streaming.checkpointLocation", "/tmp/glicose_checkpoint")
        .getOrCreate()
    )


def processar_batch(modelo):
    """
    Closure que processa cada micro-batch.
    modelo é um PipelineModel já treinado (StringIndexer + VectorAssembler
    + RandomForestClassifier). Aqui chamamos só .transform() — nunca .fit().
    """
    def _processar(df_batch, epoch_id):
        if df_batch.rdd.isEmpty():
            return

        # Aplica o pipeline completo direto no DataFrame Spark
        predicoes = modelo.transform(df_batch)

        resultado = predicoes.select(
            "patient_id", "blood_glucose_level", "HbA1c_level",
            "estado", "prediction", "probability"
        )

        # Conversão para Pandas só agora, com o DataFrame já pequeno
        # (um único micro-batch) — apenas para exibição e salvamento.
        pdf = resultado.toPandas()
        pdf["risco_label"] = pdf["prediction"].astype(int).map(LABELS)
        pdf["confianca"] = pdf.apply(
            lambda r: round(float(r["probability"][int(r["prediction"])]) * 100, 1),
            axis=1
        )

        print(f"\n{'─'*68}")
        print(f"  BATCH #{epoch_id} | {len(pdf)} leituras | {datetime.now().strftime('%H:%M:%S')}")
        print(f"  Modelo: RandomForestClassifier (pyspark.ml)")
        print(f"{'─'*68}")
        print(f"  {'Paciente':<14} {'Glicose':>8} {'HbA1c':>7} {'Estado':<14} {'Classificação'}")
        print(f"  {'─'*60}")

        alertas_novos = []
        for _, r in pdf.iterrows():
            risco_id = int(r["prediction"])
            emoji = EMOJIS[risco_id]
            print(
                f"  {r['patient_id']:<14}"
                f"{r['blood_glucose_level']:>8.1f}"
                f"{r['HbA1c_level']:>7.1f}  "
                f"{r['estado']:<14}"
                f"{emoji} {r['risco_label']} ({r['confianca']}%)"
            )

            if risco_id >= 1:
                alertas_novos.append({
                    "timestamp":  datetime.now().isoformat(),
                    "patient_id": r["patient_id"],
                    "glicose":    float(r["blood_glucose_level"]),
                    "HbA1c":      float(r["HbA1c_level"]),
                    "estado":     r["estado"],
                    "risco":      r["risco_label"],
                    "confianca":  float(r["confianca"]),
                })

        total   = len(pdf)
        normais = (pdf["prediction"] == 0).sum()
        atencao = (pdf["prediction"] == 1).sum()
        critico = (pdf["prediction"] == 2).sum()
        print(f"\n  📊 🟢 Normal: {normais} | 🟡 Atenção: {atencao} | 🔴 Crítico: {critico}")

        if alertas_novos:
            existentes = []
            if os.path.exists(ALERTAS_PATH):
                try:
                    with open(ALERTAS_PATH) as f:
                        existentes = json.load(f)
                except Exception:
                    existentes = []

            existentes = (existentes + alertas_novos)[-500:]
            with open(ALERTAS_PATH, "w") as f:
                json.dump(existentes, f, indent=2)

            print(f"  ⚠️  {len(alertas_novos)} alerta(s) salvo(s)")

    return _processar


def main():
    print("=" * 55)
    print("  SPARK STREAMING — MONITORAMENTO DE GLICOSE")
    print("  Modelo: RandomForestClassifier (pyspark.ml / MLlib)")
    print("=" * 55)

    verificar_modelo()

    spark = criar_spark()
    spark.sparkContext.setLogLevel("ERROR")
    print("\n✅ Spark iniciado (local)")

    modelo = PipelineModel.load(MODEL_PATH)
    print(f"✅ Modelo RandomForest carregado de '{MODEL_PATH}'\n")

    stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPICO)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
        .select(from_json(col("value").cast("string"), SCHEMA).alias("d"))
        .select("d.*")
        .filter(col("blood_glucose_level").isNotNull())
        .filter(col("HbA1c_level").isNotNull())
    )

    print(f"📡 Consumindo '{TOPICO}' — aguardando mensagens do producer...\n")
    print("   (Na primeira execução o Spark baixa ~200MB de dependências do Kafka)\n")

    query = (
        stream.writeStream
        .foreachBatch(processar_batch(modelo))
        .trigger(processingTime="5 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()