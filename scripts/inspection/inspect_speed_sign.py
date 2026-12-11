import json
import os
from pathlib import Path
import h5py
import numpy as np

file_path = Path(os.environ.get("IOT_DATA_DIR", r"D:\IOT Sensor")) / "OnboardEU" / "Y617_3285050.h5"
dataset_path = "/vehicle06/0000"

with h5py.File(file_path, "r") as h5_file:
    dataset = h5_file[dataset_path]
    rows = dataset[:]
    speed = rows["speed"]
    finite = np.isfinite(speed)
    negative_indices = np.flatnonzero(finite & (speed < 0))

    print(f"File: {file_path.name}")
    print(f"Dataset: {dataset_path}")
    print(f"Rows: {len(rows)}")
    print(f"Finite speeds: {int(finite.sum())}")
    print(f"Negative speeds: {len(negative_indices)}")
    print(f"Minimum speed: {float(np.nanmin(speed))}")
    print(f"Maximum speed: {float(np.nanmax(speed))}")
    print(f"Median speed: {float(np.nanmedian(speed))}")

    print("\nFirst negative speed samples:")
    for index in negative_indices[:5]:
        print(
            f"index={int(index)}, "
            f"time_s={float(rows['time_seconds'][index]):.6f}, "
            f"speed_m_s={float(speed[index]):.6f}, "
            f"distance_m={float(rows['distance'][index]):.6f}"
        )

    print("\nMetadata mentioning speed:")
    for group_name, obj in h5_file.items():
        for attr_name, attr_value in obj.attrs.items():
            if attr_name == "metadata":
                try:
                    metadata = json.loads(attr_value)
                    for name, description in metadata.items():
                        if "speed" in name.lower() or "speed" in str(description).lower():
                            print(name, description)
                except Exception:
                    print(str(attr_value)[:1000])