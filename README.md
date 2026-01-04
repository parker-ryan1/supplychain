# Supply Chain Optimization Project

This project uses Poetry for dependency management.

## Prerequisites

- Python 3.11+
- Docker & Docker Compose
- Poetry

## Setup

1. **Install dependencies:**
   ```bash
   poetry install --no-root
   ```

2. **Start Infrastructure:**
   ```bash
   docker-compose up -d
   ```

3. **Train Model:**
   ```bash
   cd ml/training
   poetry run python train.py
   ```
   This will generate `demand_model.onnx` and `demand_model.onnx.data`.

4. **Prepare API Service:**
   Copy the model files to the API directory:
   ```bash
   # From root
   cp ml/training/demand_model.onnx services/api/
   cp ml/training/demand_model.onnx.data services/api/
   ```

## Running Services

### API Service
```bash
cd services/api
# Set Kafka bootstrap servers if running outside docker network (e.g. localhost)
export KAFKA_BOOTSTRAP_SERVERS='localhost:29092'  # Linux/Mac
$env:KAFKA_BOOTSTRAP_SERVERS='localhost:29092'   # PowerShell

poetry run python -m uvicorn main:app --host 0.0.0.0 --port 8000
```

### Producer Service
```bash
cd services/producer
export KAFKA_BOOTSTRAP_SERVERS='localhost:29092'
$env:KAFKA_BOOTSTRAP_SERVERS='localhost:29092'

poetry run python main.py
```

## Access
- API Health: http://localhost:8000/health
- MLflow: http://localhost:5000
- Airflow: http://localhost:8080
