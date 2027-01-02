"""Check that a post-processing output folder holds every expected data output, in the expected CSV format.

    python check_postprocessing_outputs.py OUTPUT_DIR RUN_NAME --num-years N --num-zones Z [--first-stage uc|md]
        [--category High_RPS] [--investors investor1 investor2 ...]

OUTPUT_DIR is the --output-dir given to postprocessing/src/emis_post_processing.jl; RUN_NAME is the run subfolder.
The expected outputs below follow postprocessing/src/utils/{capacitiy_results,cost_and_revenue_results,
pras_results_parsing,net_load_parsing}.jl (blocks inside #= =# are not written). Checks:
  1. no .xlsx file anywhere under OUTPUT_DIR
  2. every expected output exists in its layout: "<name>.csv" (single-sheet workbook), "<name>/" (one CSV per sheet +
     _sheet_order.csv listing exactly the sheet files), or a plain CSV
  3. expected sheets are present; table sheets have a header row and data; year x hour grids are num_years rows by
     1 + 8760 columns with years 1..N in the first column and numeric values
Exits 0 when all checks pass. Run with the plotting Python (pandas)."""
import argparse
import csv
import os
import sys

import numpy as np
import pandas as pd

_parser = argparse.ArgumentParser()
_parser.add_argument("output_dir")
_parser.add_argument("run_name")
_parser.add_argument("--num-years", type=int, required=True)
_parser.add_argument("--num-zones", type=int, required=True)
_parser.add_argument("--first-stage", default="uc")
_parser.add_argument("--category", default="High_RPS")
_parser.add_argument("--reserve-products", nargs="+", default=["Reg_Up", "Reg_Down", "Synchronous", "Primary"],
                     help="markets_data/reserve_products.csv all_products (reserve_price_* sheet names)")
_parser.add_argument("--investors", nargs="+", default=["investor1", "investor2", "investor3", "investor4"])
args = _parser.parse_args()
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))   # csv_workbook.py next to this script
from csv_workbook import read_workbook  # noqa: E402

N, Z, FS, CAT = args.num_years, args.num_zones, args.first_stage, args.category
HOURS = 8760
TYPES = ["ST", "NU_ST", "CC", "CT", "RE_CT", "HY", "WT", "PVe", "BA", "GT", "LDES"]   # definitions.jl RESOURCE_TYPES
TECH_FILE_SUFFIX = ["st", "nust", "cc", "ct", "gt", "rect", "hy", "wt", "pv", "ba", "LDES"]  # capacitiy_results.jl
STAGES = ["ed", "uc", "md"]

run_dir = os.path.join(args.output_dir, args.run_name)
failures, n_checked = [], 0


def fail(msg):
    failures.append(msg)


# ---- expected outputs -------------------------------------------------------------------------------------------
# single-sheet workbooks (written into the default sheet) -> <name>.csv with a header row and >= 1 data row;
# value = expected number of data rows (None: not fixed)
FLAT = {
    "lole": N, "neue": N, "gen_output_by_type_year": N,
    "investment_cap_by_year": N, "retirement_cap_by_year": N,
    "investment_cap_by_tech": None, "retirement_cap_by_tech": None,
    "total_cap_by_tech": None, "yearly_derated_cap_by_tech": None,
    "total_cap_by_year": None, "yearly_derated_cap_by_year": None,
    "capacity_by_year": None,  # one row per year and technology (write_capacity_by_year)
}
for t in TECH_FILE_SUFFIX:
    FLAT[f"total_cap_by_year_{t}"] = None
    FLAT[f"derated_cap_by_year_{t}"] = None
    FLAT[f"retire_cap_by_year_{t}"] = None

# multi-sheet workbooks -> <name>/ ; value = (required table sheets, kind)
BOOKS = {
    f"Installed_Capacity_{CAT}": ([CAT], "table"),
    "Generation_Output": ([CAT], "table"),
    f"New_Installed_Capacity_{CAT}": ([CAT], "table"),
    "Investor_NPV_all_cases": ([CAT], "table"),
}
for sfx in ("", f"_{FS}"):
    BOOKS[f"realized_revenues_by_product{sfx}"] = ([CAT], "table")
    BOOKS[f"realized_sum_revenues{sfx}"] = ([CAT], "table")
    BOOKS[f"annual_cashflows{sfx}"] = ([CAT], "table")
    BOOKS[f"Total_Cost{sfx}"] = (["Total_Cost"], "table")
    BOOKS[f"realized_revenues_by_tech{sfx}"] = (TYPES, "table")
    BOOKS[f"realized_revenues_by_investor{sfx}"] = (args.investors, "table")
    BOOKS[f"cost_by_investor{sfx}"] = ([], "cost")      # one sheet per investor with costs
    BOOKS[f"cost_by_tech{sfx}"] = ([], "cost")          # one sheet per technology with costs
for ms in STAGES:
    BOOKS[f"gen_output_by_type_hour_{ms}"] = (TYPES, "grid")
    BOOKS[f"reserve_output_by_type_hour_{ms}"] = (TYPES, "grid")
    BOOKS[f"reg_down_output_by_type_hour_{ms}"] = (TYPES, "grid")
    BOOKS[f"price_by_hour_{ms}"] = ([f"zone {z}" for z in range(1, Z + 1)], "grid")
    BOOKS[f"reserve_price_{ms}"] = (args.reserve_products, "grid")   # one sheet per reserve product

# plain CSV files (CSV.write) -> required columns
PLAIN = {
    "lost_load_times.csv": [],
    "gen_output_by_type_year_uc.csv": [],
    "gen_output_by_type_year_md.csv": [],
    "pras_results.csv": ["timestamp", "investment_year", "shortfall"],
    "combined_sienna_pras_lost_load_results.csv": ["timestamp", "investment_year", "hour", "weather_year",
                                                   "shortfall", "lole", "eue", "sienna_lost_load"],
    "net_load_timeseries.csv": [],
}
EMPTY_OK = set()


# ---- checks -----------------------------------------------------------------------------------------------------
def check_table(label, df, nrows=None):
    if df.shape[0] < 1 or df.shape[1] < 1:
        fail(f"{label}: empty table {df.shape}")
        return
    if any(str(c).startswith("Unnamed") for c in df.columns):
        fail(f"{label}: header row has empty column names")
    if nrows is not None and df.shape[0] != nrows:
        fail(f"{label}: {df.shape[0]} data rows, expected {nrows}")


def check_grid(label, df):
    if df.shape != (N, 1 + HOURS):
        fail(f"{label}: grid shape {df.shape}, expected ({N}, {1 + HOURS})")
        return
    if df.iloc[:, 0].tolist() != list(range(1, N + 1)):
        fail(f"{label}: first column (year) is {df.iloc[:, 0].tolist()}, expected 1..{N}")
    values = df.iloc[:, 1:]
    if not all(pd.api.types.is_numeric_dtype(t) for t in values.dtypes):
        fail(f"{label}: non-numeric hourly values")
    elif not np.isfinite(values.to_numpy(float)).all():
        fail(f"{label}: NaN/Inf in hourly values")


if not os.path.isdir(run_dir):
    fail(f"run folder missing: {run_dir}")
else:
    for root, _, files in os.walk(args.output_dir):
        for f in files:
            if f.lower().endswith((".xlsx", ".xls")):
                fail(f"Excel file present: {os.path.join(root, f)}")

    for name, nrows in FLAT.items():
        n_checked += 1
        path = os.path.join(run_dir, name + ".csv")
        if not os.path.isfile(path):
            fail(f"{name}.csv missing")
            continue
        check_table(f"{name}.csv", read_workbook(os.path.join(run_dir, name + ".xlsx"), sheet_name=0, header=0), nrows)

    for name in EMPTY_OK:
        n_checked += 1
        if not os.path.isfile(os.path.join(run_dir, name + ".csv")):
            fail(f"{name}.csv missing")

    for name, (sheets, kind) in BOOKS.items():
        n_checked += 1
        book = os.path.join(run_dir, name)
        if not os.path.isdir(book):
            fail(f"{name}/ missing" + (" (found a single .csv instead)" if os.path.isfile(book + ".csv") else ""))
            continue
        with open(os.path.join(book, "_sheet_order.csv"), newline="") as fh:
            order = [row[0] for row in list(csv.reader(fh))[1:]]
        on_disk = sorted(f[:-4] for f in os.listdir(book) if f.endswith(".csv") and f != "_sheet_order.csv")
        if sorted(order) != on_disk:
            fail(f"{name}/: _sheet_order.csv {order} does not match sheet files {on_disk}")
        missing = [s for s in sheets if s not in order]
        if missing:
            fail(f"{name}/: missing sheets {missing}")
        header = None if kind == "grid" else 0
        data = read_workbook(book + ".xlsx", sheet_name=None, header=header)
        for s in sheets:
            if s not in data:
                continue
            label = f"{name}/{s}"
            check_grid(label, data[s]) if kind == "grid" else check_table(label, data[s])
        if "Description" in order:   # realized_revenues_by_*: a single text cell (A1), no header row
            desc = read_workbook(book + ".xlsx", sheet_name="Description", header=None)
            if desc.shape != (1, 1) or not str(desc.iloc[0, 0]).strip():
                fail(f"{name}/Description: expected one text cell, got shape {desc.shape}")
        if kind == "cost":
            filled = [s for s, df in data.items() if s != "Sheet1" and df.shape[0] >= 1]
            if not filled:
                fail(f"{name}/: no sheet with costs")
            for s in filled:
                check_table(f"{name}/{s}", data[s], nrows=1)

    for name, cols in PLAIN.items():
        n_checked += 1
        path = os.path.join(run_dir, name)
        if not os.path.isfile(path):
            fail(f"{name} missing")
            continue
        df = pd.read_csv(path)
        if df.shape[1] < 1:
            fail(f"{name}: no columns")
        missing = [c for c in cols if c not in df.columns]
        if missing:
            fail(f"{name}: missing columns {missing}")

print(f"checked {n_checked} expected outputs in {run_dir} ({N} years, {Z} zones, first stage {FS})")
for msg in failures:
    print("FAIL", msg)
print("OK" if not failures else f"FAILED ({len(failures)} problems)")
sys.exit(0 if not failures else 1)
