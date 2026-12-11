import os
from pathlib import Path
import h5py

DATA_DIR = Path(os.environ.get("IOT_DATA_DIR", r"D:\IOT Sensor"))
MAX_ITEMS = 80

files = sorted(DATA_DIR.rglob("*.h5"), key=lambda path: path.stat().st_size)

if not files:
    raise FileNotFoundError(f"No HDF5 files found under: {DATA_DIR}")

file_path = files[0]

print(f"HDF5 files found: {len(files)}")
print(f"Inspecting smallest file: {file_path}")
print(f"File size: {file_path.stat().st_size / 1_000_000:.1f} MB")

shown = [0]

with h5py.File(file_path, "r") as h5_file:
    print("\nRoot attributes:")
    for key, value in h5_file.attrs.items():
        print(f"  {key}: {repr(value)[:200]}")

    print("\nGroups and datasets:")

    def show_item(name, obj):
        if shown[0] >= MAX_ITEMS:
            return True

        if isinstance(obj, h5py.Group):
            print(f"GROUP   /{name}")
        elif isinstance(obj, h5py.Dataset):
            print(
                f"DATASET /{name} | "
                f"shape={obj.shape} | dtype={obj.dtype} | chunks={obj.chunks}"
            )

        for key, value in obj.attrs.items():
            print(f"        attribute {key}: {repr(value)[:160]}")

        shown[0] += 1
        return True if shown[0] >= MAX_ITEMS else None

    h5_file.visititems(show_item)