"""
train_model_spark.py
---------------------
Treina um RandomForestClassifier usando o pyspark.ml (MLlib) — o algoritmo
sugerido pelo professor, nativo do Spark.

Diferença importante em relação a um RandomForest do scikit-learn:
o pyspark.ml trabalha com DataFrames Spark, não com Pandas/NumPy.
O modelo é treinado UMA VEZ aqui, de forma offline, e salvo em disco.
O streaming.py apenas CARREGA esse modelo treinado — ele nunca treina
de novo durante o processamento em tempo real.

Mapeamento de risco (3 classes), critérios da ADA:
  0 → Normal   (glicose < 100 mg/dL  E  HbA1c < 5.7%)
  1 → Atenção  (glicose 100–125      OU HbA1c 5.7–6.4%)
  2 → Crítico  (glicose ≥ 126        OU HbA1c ≥ 6.5%)

Execute antes de rodar o producer e o spark/streaming.py:
    python ml/train_model_spark.py
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, udf
from pyspark.sql.types import IntegerType
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import MulticlassClassificationEvaluator

DATA_PATH  = "data/diabetes.csv"
MODEL_PATH = "ml/spark_rf_model"   # Spark salva modelos como diretório, não arquivo único


def criar_spark():
    return (
        SparkSession.builder
        .appName("TreinoRandomForestGlicose")
        .master("local[*]")
        .getOrCreate()
    )


def main():
    print("=" * 55)
    print("  TREINAMENTO — RANDOM FOREST (pyspark.ml / MLlib)")
    print("=" * 55)

    if not os.path.exists(DATA_PATH):
        raise FileNotFoundError(
            f"\nDataset não encontrado em '{DATA_PATH}'.\n"
            "Baixe 'diabetes_prediction_dataset.csv' do Kaggle e salve em data/diabetes.csv"
        )

    spark = criar_spark()
    spark.sparkContext.setLogLevel("ERROR")

    #  1. Carregar dados
    df = spark.read.csv(DATA_PATH, header=True, inferSchema=True)
    print(f"\n[1/6] Dataset carregado: {df.count():,} registros")
    print(f"      Colunas: {df.columns}")

    # 2. Criar a coluna de risco (3 classes) com base nos critérios da ADA
    df = df.withColumn(
        "risco",
        when(col("diabetes") == 1, 2)                          # Crítico
        .when(
            (col("blood_glucose_level") >= 100) |
            (col("HbA1c_level") >= 5.7),
            1                                                   # Atenção
        )
        .otherwise(0)                                           # Normal
        .cast(IntegerType())
    )


    print("\n[2/6] Distribuição das classes:")
    df.groupBy("risco").count().orderBy("risco").show()

    # 3. Indexar variáveis categóricas
    # StringIndexer transforma texto (ex: "Female", "Male") em números,
    # que é o formato que o RandomForest do Spark exige.
    gender_indexer  = StringIndexer(inputCol="gender",          outputCol="gender_idx",  handleInvalid="keep")
    smoking_indexer = StringIndexer(inputCol="smoking_history",  outputCol="smoking_idx", handleInvalid="keep")

    #  4. Montar o vetor de features 
    # O Spark ML exige que todas as features estejam combinadas em uma
    # única coluna de vetor — diferente do scikit-learn, que aceita uma
    # tabela com várias colunas separadas.
    feature_cols = [
        "age", "bmi", "HbA1c_level", "blood_glucose_level", "hypertension", "heart_disease", "gender_idx", "smoking_idx"
    ]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features", handleInvalid="skip")

    #  5. Definir o RandomForest 
    rf = RandomForestClassifier(
        labelCol="risco",
        featuresCol="features",
        numTrees=100,
        maxDepth=10,
        seed=42
    )

    #  6. Montar o Pipeline 
    # O Pipeline encadeia todas as etapas (indexação → vetor → modelo)
    # em um único objeto. Isso facilita salvar e reutilizar tudo junto.
    pipeline = Pipeline(stages=[gender_indexer, smoking_indexer, assembler, rf])

    print("\n[3/6] Dividindo treino (80%) e teste (20%)...")
    train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)

    print("[4/6] Treinando o pipeline (StringIndexer + VectorAssembler + RandomForest)...")
    modelo = pipeline.fit(train_df)
    print("      Treinamento concluído.")

    #  7. Avaliar o modelo 
    print("\n[5/6] Avaliando no conjunto de teste...")
    predicoes = modelo.transform(test_df)

    evaluator_acc = MulticlassClassificationEvaluator(
        labelCol="risco", predictionCol="prediction", metricName="accuracy"
    )
    evaluator_f1 = MulticlassClassificationEvaluator(
        labelCol="risco", predictionCol="prediction", metricName="f1"
    )

    acc = evaluator_acc.evaluate(predicoes)
    f1  = evaluator_f1.evaluate(predicoes)

    print(f"      Acurácia: {acc:.4f}")
    print(f"      F1-score: {f1:.4f}")

    print("\n      Matriz de confusão (contagem por classe real x prevista):")
    predicoes.groupBy("risco", "prediction").count().orderBy("risco", "prediction").show()

    #  8. Salvar o modelo 
    print(f"\n[6/6] Salvando pipeline treinado em '{MODEL_PATH}'...")
    modelo.write().overwrite().save(MODEL_PATH)

    print(f"\n✅ Modelo salvo em: {MODEL_PATH}")
    print("   (é uma pasta, não um arquivo único — assim o Spark organiza os modelos)")
    print("\nPróximo passo: execute o producer e depois o spark/streaming.py")

    spark.stop()


if __name__ == "__main__":
    main()