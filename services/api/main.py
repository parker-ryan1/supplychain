import asyncio
import json
import os
import onnxruntime as ort
import numpy as np
import pandas as pd
from fastapi import FastAPI, BackgroundTasks
from aiokafka import AIOKafkaConsumer
from pydantic import BaseModel
from typing import List, Optional
from prometheus_fastapi_instrumentator import Instrumentator
from evidently import Report
from evidently.presets import DataDriftPreset

app = FastAPI(title="Supply Chain Optimization API")

# Instrumentation
Instrumentator().instrument(app).expose(app)

# Config
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
TOPIC_ORDERS = 'supply-chain.orders'
MODEL_PATH = os.getenv("MODEL_PATH", "demand_model.onnx")

# Global variables
ort_session = None
consumer = None

class DemandRequest(BaseModel):
    history: List[float]

class RouteRequest(BaseModel):
    origin: str
    destinations: List[str]

@app.on_event("startup")
async def startup_event():
    global ort_session, consumer
    
    # 1. Load ONNX Model
    if os.path.exists(MODEL_PATH):
        ort_session = ort.InferenceSession(MODEL_PATH)
        print(f"Loaded model from {MODEL_PATH}")
    else:
        print(f"Warning: Model not found at {MODEL_PATH}. Inference will fail.")

    # 2. Start Kafka Consumer (Background)
    loop = asyncio.get_event_loop()
    loop.create_task(consume_orders())

async def consume_orders():
    global consumer
    consumer = AIOKafkaConsumer(
        TOPIC_ORDERS,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id="optimization-service"
    )
    # Retry loop
    while True:
        try:
            await consumer.start()
            break
        except Exception as e:
            print(f"Kafka connection failed: {e}. Retrying...")
            await asyncio.sleep(5)
            
    try:
        async for msg in consumer:
            order = json.loads(msg.value)
            print(f"Received Order: {order.get('sku')} - Triggering real-time optimization...")
            # Here we would run inference if the order contained historical data
            # or fetch features from a Feature Store (Redis)
    finally:
        await consumer.stop()

@app.post("/predict/demand")
async def predict_demand(request: DemandRequest):
    if not ort_session:
        return {"error": "Model not loaded"}
    
    # Preprocess
    # Model expects input shape (1, 10, 1) -> (batch, seq_len, features)
    input_seq = np.array(request.history).astype(np.float32)
    if len(input_seq) < 10:
         return {"error": "Need at least 10 data points"}
    
    input_seq = input_seq[-10:].reshape(1, 10, 1)
    
    # Inference
    ort_inputs = {ort_session.get_inputs()[0].name: input_seq}
    ort_outs = ort_session.run(None, ort_inputs)
    
    return {"predicted_demand": float(ort_outs[0][0][0])}

@app.post("/optimize/route")
async def optimize_route(request: RouteRequest):
    # Mock Optimization Logic
    # In reality, this would use OR-Tools or a Graph Neural Network
    optimized_order = sorted(request.destinations) 
    return {
        "origin": request.origin,
        "optimized_route": optimized_order,
        "estimated_time_mins": len(optimized_order) * 15
    }

@app.get("/monitoring/drift")
async def get_drift_report():
    # Mocking data for demonstration
    # In reality, you'd compare reference_data (training) vs current_data (production logs)
    reference_data = pd.DataFrame({'demand': np.random.normal(100, 10, 100)})
    current_data = pd.DataFrame({'demand': np.random.normal(110, 15, 100)}) # Drifted

    report = Report(metrics=[DataDriftPreset()])
    report.run(reference_data=reference_data, current_data=current_data)
    
    return report.as_dict()

@app.get("/health")
def health_check():
    return {"status": "healthy"}

