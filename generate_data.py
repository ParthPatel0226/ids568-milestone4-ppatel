"""
Synthetic dataset generator for distributed pipeline benchmarking.
Generates configurable rows with seeded randomness for reproducibility.
"""
import argparse
import os
import time
import numpy as np
import pandas as pd


def generate_data(rows: int = 10_000_000, output_dir: str = "data/", seed: int = 42):
    print(f"Generating {rows:,} rows with seed={seed}...")
    t0 = time.time()

    rng = np.random.default_rng(seed)

    chunk_size = 500_000
    os.makedirs(output_dir, exist_ok=True)
    output_path = os.path.join(output_dir, "synthetic.csv")

    first_chunk = True
    rows_written = 0

    while rows_written < rows:
        current_chunk = min(chunk_size, rows - rows_written)

        df = pd.DataFrame({
            "user_id":        rng.integers(1, 1_000_000, size=current_chunk),
            "session_id":     rng.integers(1, 10_000_000, size=current_chunk),
            "age":            rng.integers(18, 80, size=current_chunk),
            "income":         rng.uniform(20_000, 200_000, size=current_chunk).round(2),
            "spend":          rng.uniform(0, 5_000, size=current_chunk).round(2),
            "page_views":     rng.integers(1, 500, size=current_chunk),
            "session_time":   rng.uniform(10, 3600, size=current_chunk).round(2),
            "clicks":         rng.integers(0, 100, size=current_chunk),
            "country_code":   rng.choice(["US","IN","UK","DE","CA","FR","AU"], size=current_chunk),
            "device":         rng.choice(["mobile","desktop","tablet"], size=current_chunk),
            "category":       rng.choice(["A","B","C","D","E"], size=current_chunk),
            "label":          rng.integers(0, 2, size=current_chunk),
        })

        df.to_csv(output_path, mode="w" if first_chunk else "a",
                  header=first_chunk, index=False)
        first_chunk = False
        rows_written += current_chunk
        print(f"  Written {rows_written:,} / {rows:,} rows...")

    elapsed = time.time() - t0
    size_mb = os.path.getsize(output_path) / 1024 / 1024
    print(f"Done! {rows:,} rows -> {output_path} ({size_mb:.1f} MB) in {elapsed:.1f}s")
    return output_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows",   type=int, default=10_000_000)
    parser.add_argument("--output", type=str, default="data/")
    parser.add_argument("--seed",   type=int, default=42)
    args = parser.parse_args()
    generate_data(args.rows, args.output, args.seed)