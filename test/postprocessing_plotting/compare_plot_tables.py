"""Compare the data tables (*.csv) that two plotting runs wrote into their plot folders: the original EMISPlotting on
the reference .xlsx post-processing output vs plotting/ on the CSV output. Same file set, same shape, labels and values
(numbers to a relative tolerance of 1e-9). Tables are matched by file name, wherever they are under each folder (the
original writes them flat and into <year>/, plotting/ writes them into tables/).

    python compare_plot_tables.py REF_PLOT_DIR NEW_PLOT_DIR
Exits 0 when everything matches."""
import os
import sys

import numpy as np
import pandas as pd

ref_dir, new_dir = sys.argv[1:3]


def tables(d):
    """file name -> path relative to d (duplicate names are an error)"""
    out = {}
    for root, _, files in os.walk(d):
        for f in files:
            if f.endswith(".csv"):
                rel = os.path.relpath(os.path.join(root, f), d)
                if f in out:
                    sys.exit(f"duplicate table name {f} in {d}: {out[f]} and {rel}")
                out[f] = rel
    return out


ref_paths, new_paths = tables(ref_dir), tables(new_dir)
ref, new = set(ref_paths), set(new_paths)
failures = [f"only in reference: {t}" for t in sorted(ref - new)] + [f"only in new: {t}" for t in sorted(new - ref)]
for t in sorted(ref & new):
    a = pd.read_csv(os.path.join(ref_dir, ref_paths[t]))
    b = pd.read_csv(os.path.join(new_dir, new_paths[t]))
    if a.shape != b.shape or list(a.columns) != list(b.columns):
        failures.append(f"{t}: shape/columns {a.shape} {list(a.columns)[:5]} vs {b.shape} {list(b.columns)[:5]}")
        continue
    for col in a.columns:
        x, y = a[col], b[col]
        if pd.api.types.is_numeric_dtype(x) and pd.api.types.is_numeric_dtype(y):
            if not np.allclose(x.to_numpy(float), y.to_numpy(float), rtol=1e-9, atol=1e-12, equal_nan=True):
                failures.append(f"{t}: values of column {col!r} differ")
                break
        elif not x.astype(str).equals(y.astype(str)):
            failures.append(f"{t}: column {col!r} differs ({x.dtype} vs {y.dtype})")
            break
print(f"compared {len(ref & new)} plotting data tables")
for msg in failures:
    print("MISMATCH", msg)
ok = bool(ref & new) and not failures
print("OK" if ok else "FAILED")
sys.exit(0 if ok else 1)
