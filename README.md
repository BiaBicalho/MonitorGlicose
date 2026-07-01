# 🩺 Monitoramento de Glicose em Tempo Real
**Sistemas Distribuídos — Trabalho Final**

Alunas: Ayla Rodrigues | Beatriz Azevedo

Sistema de Monitoramento de Glicose produzido durante a disciplina de Sistemas Distribuídos

---

## Arquitetura

```
Dataset Kaggle
     │
     ▼
[producer.py] ──► Kafka (KRaft) ──► [streaming.py — Spark]
                                              │
                                         Modelo ML
                                      (Random Forest)
                                              │
                                       alertas.json
                                              │
                                      [dashboard.py]
                                        Streamlit
```

---

## Pré-requisitos

- Python 3.10+
- Java 11+ (`java -version` para verificar)

---

## Setup — fazer uma única vez

### 1. Instalar dependências Python
```bash
pip install -r requirements.txt
```

### 2. Baixar o dataset
- Acesse: https://www.kaggle.com/datasets/iammustafatz/diabetes-prediction-dataset
- Baixe `diabetes_prediction_dataset.csv`
- Salve como `data/diabetes.csv`

### 3. Treinar o modelo
```bash
python ml/train_model.py
```
Gera: `ml/model.pkl`, `ml/scaler.pkl`, `ml/features.pkl`

### 4. Dar permissão ao script do Kafka
```bash
chmod +x setup/kafka_start.sh
```

---

## Executar o projeto — 4 terminais

### Terminal 1 — Kafka
```bash
./setup/kafka_start.sh
```
Na primeira vez baixa o Kafka (~100MB). Aguarde a mensagem:
`Kafka Server started`

### Terminal 2 — Producer
```bash
python producer/producer.py
```

### Terminal 3 — Spark Streaming
```bash
python spark/streaming.py
```
Na primeira execução baixa dependências do Kafka (~200MB). Acontece só uma vez.

### Terminal 4 — Dashboard
```bash
streamlit run dashboard/dashboard.py
```
Acesse: **http://localhost:8501**

---

## Classes de risco (critérios ADA)

| Classe | Glicose | HbA1c |
|--------|---------|-------|
| 🟢 Normal  | < 100 mg/dL | < 5.7% |
| 🟡 Atenção | 100–125 mg/dL | 5.7–6.4% |
| 🔴 Crítico | ≥ 126 mg/dL | ≥ 6.5% |

---

## Estrutura do projeto

```
projeto/
├── setup/
│   └── kafka_start.sh        # Baixa e sobe o Kafka (KRaft, sem Zookeeper)
├── data/
│   ├── diabetes.csv          # Dataset do Kaggle (adicionar manualmente)
│   └── alertas.json          # Gerado automaticamente pelo Spark
├── ml/
│   └── train_model.py        # Treina o Random Forest
├── producer/
│   └── producer.py           # Simula leituras e publica no Kafka
├── spark/
│   └── streaming.py          # Consome Kafka, classifica e gera alertas
├── dashboard/
│   └── dashboard.py          # Visualização em tempo real (Streamlit)
└── requirements.txt
```
