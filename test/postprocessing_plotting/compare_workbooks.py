"""Compare every .xlsx workbook under REF_DIR (written by XLSX.jl) with the CSV workbook at the same relative path under
NEW_DIR (written by postprocessing/src/utils/csv_workbook.jl), the way plotting reads them:
    pd.read_excel(xlsx, sheet_name=None, header=H)  vs  read_workbook(csv, sheet_name=None, header=H),  H in (None, 0)
Sheet names and order, shapes, column labels and dtypes must match; numbers to a relative tolerance of 1e-12, all other
cells exactly.

    python compare_workbooks.py REF_DIR NEW_DIR
Exits 0 when everything matches. Needs pandas + openpyxl (the plotting Python)."""
import os
import sys

import numpy as np
import pandas as pd

_args = sys.argv[1:]
sys.argv = sys.argv[:1]   # keep viz_config's flag parser away from our arguments
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "plotting"))
from viz_utils import read_workbook, workbook_exists  # noqa: E402


def frame_mismatch(a, b):
    if a.shape != b.shape:
        return f"shape {a.shape} vs {b.shape}"
    if list(a.columns) != list(b.columns):
        return f"columns {list(a.columns)[:6]}... vs {list(b.columns)[:6]}..."
    for col in a.columns:
        x, y = a[col], b[col]
        if x.dtype != y.dtype:
            return f"dtype of column {col!r}: {x.dtype} vs {y.dtype}"
        if pd.api.types.is_numeric_dtype(x) and not pd.api.types.is_bool_dtype(x):
            if not np.allclose(x.to_numpy(float), y.to_numpy(float), rtol=1e-12, atol=0, equal_nan=True):
                return f"values of column {col!r} differ"
        else:
            for i, (u, v) in enumerate(zip(x.tolist(), y.tolist())):
                if not (u == v or (pd.isna(u) and pd.isna(v))):
                    return f"column {col!r} row {i}: {u!r} ({type(u).__name__}) vs {v!r} ({type(v).__name__})"
    return None


def compare(ref_dir, new_dir):
    n_books = n_sheets = 0
    failures = []
    for root, _, files in os.walk(ref_dir):
        for f in sorted(files):
            if not f.endswith(".xlsx"):
                continue
            rel = os.path.relpath(os.path.join(root, f), ref_dir)
            new_path = os.path.join(new_dir, rel)
            n_books += 1
            if not workbook_exists(new_path):
                failures.append(f"{rel}: no CSV workbook at {new_path[:-5]}(.csv|/)")
                continue
            for header in (None, 0):
                ref = pd.read_excel(os.path.join(root, f), sheet_name=None, header=header)
                new = read_workbook(new_path, sheet_name=None, header=header)
                if list(ref) != list(new):
                    failures.append(f"{rel} header={header}: sheets {list(ref)} vs {list(new)}")
                    continue
                for sheet in ref:
                    n_sheets += header is None
                    msg = frame_mismatch(ref[sheet], new[sheet])
                    if msg:
                        failures.append(f"{rel} [{sheet}] header={header}: {msg}")
    return n_books, n_sheets, failures


if __name__ == "__main__":
    ref_dir, new_dir = _args
    n_books, n_sheets, failures = compare(ref_dir, new_dir)
    print(f"compared {n_books} workbooks, {n_sheets} sheets")
    for msg in failures:
        print("MISMATCH", msg)
    ok = n_books > 0 and not failures
    print("OK" if ok else "FAILED")
    sys.exit(0 if ok else 1)
