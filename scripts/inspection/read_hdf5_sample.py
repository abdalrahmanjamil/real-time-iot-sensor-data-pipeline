import os
from pathlib import Path
import h5py

DATA_DIR = Path(os.environ.get("IOT_DATA_DIR", r"D:\IOT Sensor"))
files = sorted(DATA_DIR.rglob("*.h5"), key=lambda path: path.stat().st_size)

if not files:
    raise FileNotFoundError(f"No HDF5 files found under: {DATA_DIR}")

file_path = files[0]

with h5py.File(file_path, "r") as h5_file:
    datasets = []

    def collect_dataset(name, obj):
        if isinstance(obj, h5py.Dataset):
            datasets.append((name, obj))

    h5_file.visititems(collect_dataset)

    if not datasets:
        raise ValueError(f"No datasets found in: {file_path}")

    dataset_name, dataset = datasets[0]
    fields = dataset.dtype.names

    if not fields:
        raise ValueError(f"Dataset has no named fields: {dataset_name}")

    print(f"File: {file_path.name}")
    print(f"Journey dataset: /{dataset_name}")
    print(f"Total rows in this journey: {dataset.shape[0]}")
    print(f"Fields: {', '.join(fields)}")
    print("\nFirst 5 records:")

    for row in dataset[:5]:
        record = {field: float(row[field]) for field in fields}
        print(record)