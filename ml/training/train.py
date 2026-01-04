import os
import torch
import pytorch_lightning as pl
import pandas as pd
import numpy as np
import mlflow
import mlflow.pytorch
from torch.utils.data import DataLoader, TensorDataset
from model import DemandForecaster

# Configuration
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
DATA_PATH = os.getenv("DATA_PATH", "../../data/processing/training_data.parquet") # Path relative to script execution or docker volume

def load_data(path):
    # In a real scenario, we would have created sequence windows in Spark
    # For this mock, we generate random sequences if file doesn't exist
    if os.path.exists(path):
        print(f"Loading data from {path}")
        df = pd.read_parquet(path)
        # simplistic conversion to sequences
        data = df['daily_demand'].values.astype(np.float32)
    else:
        print("Data file not found, using random data")
        data = np.random.rand(1000).astype(np.float32)

    # Create sequences
    seq_len = 10
    X, y = [], []
    for i in range(len(data) - seq_len):
        X.append(data[i:i+seq_len])
        y.append(data[i+seq_len])
    
    X = torch.tensor(np.array(X)).unsqueeze(-1) # (batch, seq_len, 1)
    y = torch.tensor(np.array(y)).unsqueeze(-1) # (batch, 1)
    
    return DataLoader(TensorDataset(X, y), batch_size=32)

def main():
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment("supply_chain_demand_forecast")

    with mlflow.start_run():
        # 1. Load Data
        train_loader = load_data(DATA_PATH)

        # 2. Initialize Model
        model = DemandForecaster()

        # 3. Train
        trainer = pl.Trainer(max_epochs=5, log_every_n_steps=10)
        trainer.fit(model, train_loader)

        # 4. Log Model to MLflow
        try:
            mlflow.pytorch.log_model(model, "model")
        except Exception as e:
            print(f"Failed to log model to MLflow: {e}")

        # 5. Export to ONNX
        print("Exporting to ONNX...")
        dummy_input = torch.randn(1, 10, 1)
        onnx_path = "demand_model.onnx"
        torch.onnx.export(model, dummy_input, onnx_path, 
                          input_names = ['input'], 
                          output_names = ['output'], 
                          dynamic_axes={'input' : {0 : 'batch_size'},    # variable length axes
                                        'output' : {0 : 'batch_size'}})
        
        mlflow.log_artifact(onnx_path)
        print("Training complete and model exported.")

if __name__ == "__main__":
    main()

