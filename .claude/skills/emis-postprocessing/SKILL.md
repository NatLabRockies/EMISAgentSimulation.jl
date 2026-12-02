---
name: emis-postprocessing
description: How to post-process an EMIS run into CSV outputs (postprocessing/, Julia) and plot them as PNG/PDF (plotting/, Python) on Kestrel — commands, flags (--num-years, --num-zones, --category, --runs, --labels, --formats), job size, the CSV workbook layout that replaced Excel, the tests in test/postprocessing_plotting, behavior changes vs the original packages, and verified pitfalls/open bugs. Use before running, changing or debugging post-processing or plotting, or when reading their outputs.
---

# EMIS post-processing and plotting — verified knowledge

Every entry was checked against code, data or a run. Format: **claim** — evidence — date. Add new findings in the same
turn; mark unconfirmed items *hypothesis*; correct wrong entries explicitly. Branch `aa/port_viz`. Kestrel basics
(Julia path, Python, Xpress) are in the `emis` skill §5. Test history and open bugs:
`test/postprocessing_plotting/PROGRESS.md`; port plan: `postprocessing_plotting_port_plan.md`.

## 1. What is where

- `postprocessing/`: Julia project, ported verbatim from `GS_EMIS_packages_AAYAD/EMISPostProcessing.jl` (Nov 11 CLI
  version) plus CSV-only edits. Entry point `src/emis_post_processing.jl`; `run_post_processing.sh` is the sbatch
  wrapper (submit from `postprocessing/`; log in `postprocessing/logs/<jobid>-<name>.out`, folder kept by a
  `.gitignore`). `Project.toml` `[sources]` points EMISAgentSimulation at `..` (this repo). — 2026-12-02
- `plotting/`: Python, ported from `GS_EMIS_packages_AAYAD/EMISPlotting`. `viz.py` (all plots, switches `GSw_*` in
  `viz_config.py`), `ra_viz.py` (PRAS shortfall heat maps), `Gen_Cap_Difference.ipynb` (exploratory, git-ignored by
  `*.ipynb`, not tested).
- The two are independent: post-processing writes CSVs to an output folder, plotting reads only that folder.
- Verbatim copy = commit bbebf9f "Copy EMISPostProcessing.jl and EMISPlotting verbatim"; every later diff in these
  folders is a compatibility change (list in §6). The original packages are left untouched as the reference. — 2026-12-01

## 2. Commands

Post-processing (Julia `/home/aayad/.juliaup/bin/julia`, from `postprocessing/`):
```
sbatch --nodes=1 --time=08:00:00 run_post_processing.sh --num-years 12 --num-zones 8 \
       --category <run name> --output-dir OUT --run RUN_DIR [--run RUN_DIR2 ...]
```
- `RUN_DIR` = `.../Results/<run name>` (holds `simulation_data_year_N.h5`). It needs `simulation_data_year_<num-years>.h5`,
  so a run still in progress can be processed up to its last finished year. Case data comes from the year-1 h5
  (`case/base_dir`, `case/name`) unless `--case-data` is given. A run whose `OUT/<run name>` exists is **skipped**
  (move it aside to redo it). Other flags: `--case-data`, `--scenario` (default `scenario_1`). ERCOT 8 zones, RTS-GMLC 3.
- **`--category` must be a substring of every run name.** Every per-case table in `input_parsing.jl` (lines 883, 977,
  1337, 1608, 1648, 1683) is guarded by `occursin(cat, scenario)`; with the default `High_RPS` and a run named e.g.
  `step_ordc_ercot_convex_15yr`, Installed/New capacity, Generation_Output, NPV, revenues, cashflows and Total_Cost come
  out with only a `Case` header and plotting crashes in `plot_npv_by_tech` ("no numeric data to plot"). The original
  package does the same. With `--run`, the script now stops with an error if no category matches (behavior change 7).
  The category also names the data sheet (`annual_cashflows/<category>.csv`, ...); plotting finds that sheet whatever
  its name (`get_category_sheet`). — jobs 20160953 + 20160952 (empty), 20164031 + 20164032 (filled) — 2026-12-02
- **Job size: one full node and ≥ 6 h.** MaxRSS ~150-156 GB (jobs 20160952/3, 20164032). The wrapper's own
  `--time=04:00:00` is too short: 20164032's post-processing took 4 h 52 min. Override on the sbatch line, as above.
  Runtime varies a lot run to run (§5). — 2026-12-02

Plotting (Python `/nopt/nlr/apps/kestrel-cpu/anaconda3/2025.12-2/bin/python`, from `plotting/`):
```
python viz.py    --results-dir OUT --runs RUN [RUN2 ...] --labels "Label" ["Label2" ...] --num-years 12 \
                 --plot-dir OUT/plots --formats png,pdf --dpi 300
python ra_viz.py (same flags)
```
Without flags both scripts use the hard-coded settings in `viz_config.py` as before. `--num-years` sets the years
plotted and the divisor of "Average Annual System Cost" (hard-coded 19 without the flag). One ERCOT run, 12 years:
~7 min, 102 figures (PNG + PDF), ~1.7 GB of `df_all_*.csv` tables in the plot folder. — job 20164032 — 2026-12-02

## 3. Output format (no Excel)

- `postprocessing/src/utils/csv_workbook.jl` implements the XLSX.jl calls the code uses and is bound to `XLSX` in
  `emis_post_processing.jl`; the ~60 call sites are unchanged and still say `.xlsx`. A workbook `<name>.xlsx` becomes
  `<name>.csv` if its only sheet is the default `Sheet1`, else a folder `<name>/` with `<sheet>.csv` per sheet and
  `_sheet_order.csv`. Each CSV is the sheet's exact cell grid (hourly sheets have no header row). — 2026-12-01
- **Empty default `Sheet1` sheets are written** as 0-byte `Sheet1.csv` and listed in `_sheet_order.csv`, like the empty
  sheet in the xlsx (corrects the plan's first version, which said they were dropped). — output of 20160953 — 2026-12-01
- Sheet names: `reserve_price_<stage>/` has one sheet per reserve product (`Reg_Up`, `Reg_Down`, `Synchronous`,
  `Primary` for ERCOT), not per zone; `price_by_hour_<stage>/` has `zone 1..Z`; `realized_revenues_by_*` have a
  `Description` sheet holding one text cell (no header). — reference xlsx 20160952 — 2026-12-01
- `plotting/viz_utils.py` `read_workbook(path_with_.xlsx, sheet_name, header, index_col)` returns what
  `pd.read_excel` returned (cells converted like pandas' openpyxl reader, then pandas' `TextParser`). Pass the former
  `.xlsx` path (or the bare base); a path ending in `.csv` gets `.csv` appended again and is not found.
  `workbook_exists` replaces `os.path.exists` on former .xlsx paths; `save_figure` replaces `plt.savefig`. — 2026-12-01
- **Verified equal to the originals on a real run** (`step_ordc_ercot_convex_15yr`, 12 years, 8 zones): every workbook
  and sheet of the original xlsx output equals the new CSV output cell by cell (79 workbooks, 286 sheets), and the
  original EMISPlotting on the xlsx writes the same 23 `df_*.csv` data tables as `plotting/` on the CSVs. — job
  20164032 steps 6a/6b — 2026-12-02
- Writer fidelity: the workbook patterns of the post-processing code written by XLSX.jl 0.12.4 and by csv_workbook.jl
  read back identically (`workbook_cases.jl` + `compare_workbooks.py`, 6 workbooks / 14 sheets). — 2026-12-01
- Writer speed: the largest hourly workbook (12 sheets × 12 × 8761 cells) writes in 0.9 s standalone. — 2026-12-01
- Removed as Excel-only: `combine_sheet` (combined cross-run workbook; nothing read it) and its `Pkg.activate(".")` at
  include time. — 2026-12-01
- Not written at all (inside `#= =#` in `cost_and_revenue_results.jl`): `g_*_dict`, `cost_revenue_uplift_by_tech*`,
  `hourly_revenue_breakdown_by_tech`, `hourly_cashflows.csv`; so `write_to_excel!` is never called. — 2026-12-01

## 4. Tests (`test/postprocessing_plotting/`)

- `run_test_step_ordc_ercot_convex.sh` (sbatch from repo root, 8 h): 1 writer fidelity → 2 post-processing (12 years,
  `--category <run>`) → 3 output checks → 4 plotting → 5 figure checks → 6a/6b equivalence with the original packages
  when the reference xlsx output exists at `REF/<run>` (default
  `/scratch/aayad/pp_reference/step_ordc_ercot_convex_12yr`). The reference must be made by the ORIGINAL
  `EMISPostProcessing.jl` with the same `--num-years/--num-zones/--category`. Last full run: 20164032, all steps PASS
  with the checker as it is now (~5 h 15 min, mostly step 2). — 2026-12-02
- `check_postprocessing_outputs.py OUT RUN --num-years N --num-zones Z [--category C] [--first-stage uc]
  [--reserve-products ...] [--investors ...]`: no Excel; every expected file/folder/sheet; hourly grids N × 8761 with
  years 1..N; tables have headers and rows; `Description` sheets one text cell. `--category` must be what
  post-processing got (the sheet names follow it). — 2026-12-02
- `check_plotting_outputs.py PLOT_DIR --run RUN --label L --formats png,pdf --dpi 300 [--ra]`: no JPEG; every figure in
  every format; PNG DPI; PDF header; data tables `df_*.csv`; core figures. Known pre-existing bugs are listed in its
  `KNOWN` set and print as `KNOWN`, not `FAIL`; it prints a NOTE when one disappears (then remove it). — 2026-12-02
- Steps 3-6 can be rerun on existing output without step 2 (post-processing skips a run whose folder exists). — 2026-12-02

## 5. Pitfalls and open bugs

- **BUG-1 (open, pre-existing; fix after the port): investment-capacity plot is always empty.** `plot_capacity`
  (`plotting/viz_utils.py:2176`) reads `investment_cap_by_year_<tech>.csv`, which post-processing never writes (only the
  combined `investment_cap_by_year.csv`, which has data, e.g. 8400-10200 MW PVe per year). `df_cap_investment_cap_by_year.csv`
  is header-only and the `investment_cap_by_year_*` figures are missing; same with the original EMISPlotting. Use the
  combined CSV directly until fixed. — job 20164032 step 5/6b — 2026-12-02
- **Post-processing runtime is unpredictable (not the CSV port).** Same run, same loading code: 3 h 31 min and
  4 h 52 min (new) vs 28 min and 1 h 02 min (original). The slow section moves: ED hourly gen 3 h 11 min in one run and
  4 min in the next; data loading (`prepare_output`, h5 reads) 4.6 h vs 17 min; the original's `price_by_hour_ed`
  3.5 min vs 29 min. *Hypothesis:* I/O contention on `/projects` (the run folder was being written by the live ERCOT job;
  12 `realized_market_data/year_N.h5` of 0.8-1.4 GB are read up to 6 times in `extra_process`). — 20160952/3,
  20164031/2 file mtimes — 2026-12-02
- **PyCall/PyPlot must load for `using EMISAgentSimulation`** (EMIS depends on PyPlot). After Kestrel's system Python
  moved 3.6 → 3.9, post-processing job 20160880 died at precompile (`libpython3.6m.so.1.0` missing). PyCall 1gn3u in
  the shared depot was rebuilt on 2026-12-01 with `PYTHON=/nopt/nlr/apps/kestrel-cpu/anaconda3/2025.12-2/bin/python`
  (old deps.jl saved at `/scratch/aayad/PyCall_1gn3u_deps.jl.bak_py36`); `using EMISAgentSimulation` then loads in
  `postprocessing/`. — 2026-12-01
- Pre-existing, left as is:
  - **Correction:** "through N" is wrong only where `max(all_years_list)` compares strings — `viz_utils.py` 896,
    901-902 (generation/reserves stacked titles) and 2489 (generation message) give "9" for 12 years; the capacity/cost
    titles use `max(int(x) ...)` and give 12. — log of 20164032 + code — 2026-12-02
  - Price-spike plots select `Case == 'LDES_only_w_Multi-Day'` and `Year >= 2029`, so they draw nothing for other runs.
  - Plotting writes `gen_output_by_type_year_<ms>.csv` into the post-processing run folder, overwriting the
    post-processor's `gen_output_by_type_year_uc.csv` (check post-processing output before plotting). — code read
    2026-12-01
  - `plot_npv_by_investor` first-stage path bug, see `plotting/REFACTOR_NOTES.md`.

## 6. Behavior changes vs the original packages (everything else verified equal, §3)

1. `.xlsx` workbooks → `.csv` / `<name>/<sheet>.csv` (same cells).
2. (none — empty `Sheet1` is still written; see §3.)
3. Combined cross-run workbook (`combine_sheet`) no longer produced.
4. Figures `.jpg` → `.png`/`.pdf` (`--formats`, `--dpi`, default 300).
5. Plotting runs, labels, years, results and plot folders come from arguments (old hard-coded values without them).
6. "Average Annual System Cost" divisor: hard-coded 19 → `--num-years`.
7. Post-processing with `--run` stops if no `--category` is a substring of a run name (was: header-only tables).
— plan §6 — 2026-12-02
