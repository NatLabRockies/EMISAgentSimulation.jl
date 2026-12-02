"""Compare the data tables (*.csv) that two plotting runs wrote into their plot folders: the original EMISPlotting on
the reference .xlsx post-processing output vs plotting/ on the CSV output. Same file set, same shape, labels and values
(numbers to a relative tolerance of 1e-9).

    python compare_plot_tables.py REF_PLOT_DIR NEW_PLOT_DIR
Exits 0 when everything matches."""
import os
import sys

import numpy as np
import pandas as pd

ref_dir, new_dir = sys.argv[1:3]


def tables(d):
    out = set()
    for root, _, files in os.walk(d):
        out |= {os.path.relpath(os.path.join(root, f), d) for f in files if f.endswith(".csv")}
    return out


ref, new = tables(ref_dir), tables(new_dir)
failures = [f"only in reference: {t}" for t in sorted(ref - new)] + [f"only in new: {t}" for t in sorted(new - ref)]
for t in sorted(ref & new):
    a = pd.read_csv(os.path.join(ref_dir, t))
    b = pd.read_csv(os.path.join(new_dir, t))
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
