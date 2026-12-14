"""Check that a plotting run (plotting/viz.jl [+ ra_viz.jl]) produced the expected figures and data tables, in the
expected formats.

    python check_plotting_outputs.py PLOT_DIR --run RUN_NAME --label LABEL --formats png,pdf --dpi 300 [--ra]

Checks:
  1. no .jpg/.jpeg anywhere under PLOT_DIR, and at least one figure
  2. every figure exists in every requested format (same base name), PDFs are real PDFs, PNGs carry the requested DPI
  3. the data tables the plotting writes for the switches enabled in plotting/src/config.jl exist in tables/ and are
     non-empty, and no CSV lies outside tables/ (subfolders such as tables/ordc/ allowed)
  4. the core figures for one run exist in their category folders (plotting/src/io.jl fig_path); with --ra also the
     PRAS heat maps
Exits 0 when all checks pass. Run with the plotting Python (pandas, Pillow)."""
import argparse
import os
import sys

import pandas as pd
from PIL import Image

p = argparse.ArgumentParser()
p.add_argument("plot_dir")
p.add_argument("--run", required=True, help="run folder name (as given to --runs)")
p.add_argument("--label", required=True, help="display label of the run (as given to --labels)")
p.add_argument("--formats", default="png,pdf")
p.add_argument("--dpi", type=int, default=300)
p.add_argument("--ra", action="store_true", help="ra_viz.jl was run too")
args = p.parse_args()
formats = [f.strip().lstrip(".") for f in args.formats.split(",") if f.strip()]
L = args.label
failures = []

# data tables written by plotting/ for the enabled switches (GSw_prcgen, GSw_npv_*, GSw_sc, GSw_cap, GSw_gen, GSw_ra)
TABLES = ["df_all_price.csv", "df_all_gen.csv", "df_all_res.csv", "df_all_genres.csv",
          "df_all_price_nat_dispatch.csv", "df_all_gen_nat_dispatch.csv", "df_all_res_nat_dispatch.csv",
          "df_all_genres_nat_dispatch.csv",
          "df_npv_by_tech.csv", "df_npv_by_investor.csv", "df_realized_revenues_by_product.csv", "df_total_cost.csv",
          "df_cap_total_cap_by_year.csv", "df_cap_investment_cap_by_year.csv", "df_cap_retire_cap_by_year.csv",
          "df_cap_derated_cap_by_year.csv", "df_total_gen.csv", "df_ra_neue.csv", "df_ra_lole.csv"]

# core figures for one run (base names relative to PLOT_DIR, without extension)
FIGURES = ["resource_adequacy/neue", "resource_adequacy/lole", "system_cost/Total_Cost", "npv/npv_cumulative",
           "npv/realized_revenues_by_product", "npv/realized_revenues_by_product_first_stage",
           f"cashflows/annual_cashflows_{args.run}", "price_generation/price_duration_nat_ed1",
           f"price_generation/generation_stacked_ed_{L}",
           f"generation/gen_output_by_type_year_stacked_{L}", "generation/gen_output_by_type_year_1"]
for result in ["total_cap_by_year", "investment_cap_by_year", "retire_cap_by_year", "derated_cap_by_year"]:
    FIGURES += [f"capacity/{result}_stacked_{L}", f"capacity/{result}_1"]

# Known pre-existing bugs (same in the original EMISPlotting): reported as KNOWN, not counted as failures.
# BUG (fix after the port, see PROGRESS.md Findings 4): plot_capacity reads <result>_<tech>.csv per technology, but
# post-processing writes investments only as the combined investment_cap_by_year.csv -> empty table, no figures.
KNOWN = {
    "data table df_cap_investment_cap_by_year.csv is empty",
    f"figure capacity/investment_cap_by_year_stacked_{L} missing",
    "figure capacity/investment_cap_by_year_1 missing",
}

if not os.path.isdir(args.plot_dir):
    print(f"FAIL plot folder missing: {args.plot_dir}\nFAILED")
    sys.exit(1)

# collect figures: base name (relative, no extension) -> set of extensions
FIG_EXT = {"png", "pdf", "jpg", "jpeg", "svg"}
figs = {}
for root, _, files in os.walk(args.plot_dir):
    for f in files:
        base, ext = os.path.splitext(f)
        ext = ext.lstrip(".").lower()
        if ext in FIG_EXT:
            rel = os.path.relpath(os.path.join(root, base), args.plot_dir)
            figs.setdefault(rel, set()).add(ext)

jpgs = [b for b, e in figs.items() if e & {"jpg", "jpeg"}]
if jpgs:
    failures.append(f"{len(jpgs)} JPEG figures present, e.g. {jpgs[:3]}")
if not figs:
    failures.append("no figures found")

for base, exts in sorted(figs.items()):
    missing = [f for f in formats if f not in exts]
    if missing:
        failures.append(f"{base}: missing formats {missing} (has {sorted(exts)})")
    path = os.path.join(args.plot_dir, base)
    if "pdf" in exts:
        with open(path + ".pdf", "rb") as fh:
            if fh.read(5) != b"%PDF-":
                failures.append(f"{base}.pdf is not a PDF")
    if "png" in exts:
        dpi = Image.open(path + ".png").info.get("dpi")
        if dpi is None or abs(dpi[0] - args.dpi) > 1:
            failures.append(f"{base}.png has dpi {dpi}, expected {args.dpi}")

stray = [os.path.relpath(os.path.join(r, f), args.plot_dir) for r, _, fs in os.walk(args.plot_dir) for f in fs
         if f.endswith(".csv") and os.path.relpath(r, args.plot_dir).split(os.sep)[0] != "tables"]
if stray:
    failures.append(f"{len(stray)} CSV files outside tables/, e.g. {stray[:3]}")
for t in TABLES:
    path = os.path.join(args.plot_dir, "tables", t)
    if not os.path.isfile(path):
        failures.append(f"data table {t} missing")
    elif pd.read_csv(path, nrows=5).empty:
        failures.append(f"data table {t} is empty")

for f in FIGURES:
    if f not in figs:
        failures.append(f"figure {f} missing")

if args.ra:
    ra = [b for b in figs if b.startswith(os.path.join("resource_adequacy", "pras_shortfall", L) + os.sep)]
    if not ra:
        failures.append(f"no PRAS shortfall heat maps under resource_adequacy/pras_shortfall/{L}")

print(f"checked {len(figs)} figures ({', '.join(formats)} at {args.dpi} dpi) and {len(TABLES)} data tables in "
      f"{args.plot_dir}")
known = [m for m in failures if m in KNOWN]
failures = [m for m in failures if m not in KNOWN]
for msg in known:
    print("KNOWN (pre-existing bug, not counted)", msg)
for msg in sorted(KNOWN - set(known)):
    print("NOTE known issue no longer present, remove it from KNOWN:", msg)
for msg in failures:
    print("FAIL", msg)
print("OK" if not failures else f"FAILED ({len(failures)} problems)")
sys.exit(0 if not failures else 1)
