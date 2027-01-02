---
name: emis-postprocessing
description: How to post-process an EMIS run into CSV outputs (postprocessing/, Julia) and plot them as PNG/PDF (plotting/, Julia; run from any folder with plotting/templates/) on Kestrel — commands, flags (--num-years, --num-zones, --category, --runs, --labels, --formats), job size, the CSV workbook layout that replaced Excel, the tests in test/postprocessing_plotting, behavior changes vs the original packages, and verified pitfalls/open bugs. Use before running, changing or debugging post-processing or plotting, or when reading their outputs.
---

# EMIS post-processing and plotting — verified knowledge

Every entry was checked against code, data or a run. Format: **claim** — evidence — date. Add new findings in the same
turn; mark unconfirmed items *hypothesis*; correct wrong entries explicitly. Branch `aa/port_viz`. Kestrel basics
(Julia path, Python, Xpress) are in the `emis` skill §5. Test history and open bugs:
`test/postprocessing_plotting/PROGRESS.md`; port plan: `postprocessing_plotting_port_plan.md`.

## 1. What is where

- `postprocessing/`: Julia project, ported verbatim from `GS_EMIS_packages_AAYAD/EMISPostProcessing.jl` (Nov 11 CLI
  version) plus CSV-only edits. Entry point `src/emis_post_processing.jl`; `templates/` = files to copy into an
  analysis folder: `run_postprocessing.sh` (runs from anywhere, `EMIS_REPO` env overrides the checkout),
  `pp_settings.yaml`, `pp_cases.csv`, `submit_workflow.py` (torc). The old `run_post_processing.sh` (submit from
  `postprocessing/`, logs in `postprocessing/logs/`) is removed. `Project.toml` `[sources]` points EMISAgentSimulation
  at `..` (this repo). — 2026-12-02
- Analysis folder in use: `Phase2_EMIS_Analysis/GS_AAYAD/HPC_Analysis_Runs/postprocessing/` (copies of both template
  sets, filled for the three ERCOT convex runs, output `Output_processing/ercot_ordc_convex`). — 2026-12-02
- `plotting/`: Julia (CairoMakie, CSV, DataFrames, YAML; standalone project, no EMIS dependency), ported from the
  Python `GS_EMIS_packages_AAYAD/EMISPlotting` (left untouched as the reference). `viz.jl` (all plots, switches `GSw_*`
  in `src/config.jl`), `ra_viz.jl` (PRAS shortfall heat maps), modules in `src/` (map in its README), `templates/`
  (run script, settings YAML, cases CSV to copy). Same figures and `df_*.csv` tables as the Python, including its
  pre-existing bugs (fix later); differences in `plotting/README.md`. The Python plotting was in `plotting/` until
  2026-12-02 (git history 7c040da); removed with its LICENSEs (also postprocessing's) per user. Exploratory notebook
  moved to `Phase2_EMIS_Analysis/GS_AAYAD/notebooks/Gen_Cap_Difference.ipynb`. Log
  `test/postprocessing_plotting/julia_plotting_PROGRESS.md`. — 2026-12-02
- The two are independent: post-processing writes CSVs to an output folder, plotting reads only that folder.
- Verbatim copy = commit bbebf9f "Copy EMISPostProcessing.jl and EMISPlotting verbatim"; every later diff in these
  folders is a compatibility change (list in §6). The original packages are left untouched as the reference. — 2026-12-01

## 2. Commands

Post-processing and plotting with torc, from the analysis folder (edit `pp_cases.csv`/`pp_settings.yaml`,
`plot_cases.csv`/`plot_settings.yaml` first):
```
./submit_workflow.py postprocess | plot | all [--dry-run] [--skip-existing] [--name NAME]
```
`postprocess` = one torc job + node per `pp_cases.csv` row (standard partition, 12 h); `plot` = one plotting job (short,
1 h, runs of `plot_cases.csv`); `all` = both, plotting `depends_on` every post-processing job (scheduled
`on_jobs_ready`) and plots the runs of `pp_cases.csv` (labels from its `label` column, `num_years` = their smallest,
results_dir = output_dir; only plot_dir/formats/dpi from `plot_settings.yaml`; generated
`torc/workflows/<name>_plot_settings.yaml` + `_plot_cases.csv`). It checks before submitting: run folder +
`simulation_data_year_<N>.h5`, category in the run name, no existing output folder, (plot) runs post-processed. Workflow files `torc/workflows/<name>.yaml`,
logs `torc_output/<name>/job_stdio/`. torc 1.2.1 (`/scratch/dthom/torc/latest/torc`) needs an `on_workflow_start`
schedule_nodes action. Verified: plot-only workflow 1966 (job 20174765, 5.8 min) on the 14-year output → check_plotting_outputs OK (DPI 300 after the pHYs fix), 23 tables = Python, same figure names. — 2026-12-02
QOS: `slurm.postprocess.qos` / `slurm.plot.qos` in `pp_settings.yaml` or `--qos` for all jobs (ERCOT folder: high).
First real `all`: workflow 1968 (Dec 2 19:05, high QOS; replaced 1967, cancelled with `torc cancel 1967`).
Without torc: `sbatch run_postprocessing.sh --num-years 12 --num-zones 8 --category <run name> --output-dir OUT
--run RUN_DIR [--run RUN_DIR2 ...]` from anywhere (log `emis_postprocessing-<jobid>.out` in the submit folder).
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
  old wrapper's `--time=04:00:00` was too short (20164032's post-processing took 4 h 52 min); the template uses 12 h.
  Runtime varies a lot run to run (§5). — 2026-12-02

Plotting alone, from an analysis folder (e.g. `Phase2_EMIS_Analysis/GS_AAYAD/HPC_Analysis_Runs/postprocessing/`):
copy `plotting/templates/{run_plotting.sh,plot_settings.yaml,plot_cases.csv}`, edit, then
```
sbatch run_plotting.sh                   # ./plot_settings.yaml; viz.jl then ra_viz.jl; log emis_plotting-<jobid>.out
sbatch run_plotting.sh other.yaml --num-years 10    # another YAML; flags after it override the YAML
```
`run_plotting.sh` has `EMIS_REPO=` (the checkout whose `plotting/` runs) and cds to `SLURM_SUBMIT_DIR`; blank that
variable when calling it with `bash` inside another job. YAML keys `results_dir`, `cases`, `num_years`, `plot_dir`,
`formats`, `dpi` (relative paths relative to the YAML; unknown keys are an error); cases CSV columns `run`
(required), `label`, `plot` (false = listed, not plotted), `cost_years` (per-run cost divisor). Flags: `--results-dir
--runs --labels --num-years --plot-dir --formats --dpi` (same as the former Python), `--runs` replaces the CSV. No
config/flags = hard-coded defaults in `src/config.jl`. Output under `plot_dir`: figure folders `price_generation/`, `npv/`,
`cashflows/`, `system_cost/`, `capacity/`, `generation/`, `resource_adequacy/` (paths from `src/io.jl` `fig_path`) and
all CSVs in `tables/` (`table_path`); the original EMISPlotting wrote one flat folder, so `compare_plot_tables.py` and
`make_side_by_side.py` match files by name. — 2026-12-02 `--num-years` sets the years plotted and the divisor of
"Average Annual System Cost" (19 without it).
14-year ERCOT run: viz.jl 155 s vs Python 473 s, ra_viz.jl 45 s vs 80 s, ~4.6 GB peak each; all 23 tables equal,
same 102 figures, ~1.7 GB of `df_all_*.csv` in the plot folder. — jobs 20173728, 20174405, 20174550 (from
`ercot_ordc/`) — 2026-12-02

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
- `plotting/src/io.jl` `read_workbook(path_with_.xlsx; sheet_name, header)` returns what `pd.read_excel` returned in
  the Python (pandas cell typing; NaN = `missing`); pass the former `.xlsx` path (or the bare base). — 2026-12-02
- **Verified equal to the originals on a real run** (`step_ordc_ercot_convex_15yr`, 12 years, 8 zones): every workbook
  and sheet of the original xlsx output equals the new CSV output cell by cell (79 workbooks, 286 sheets), and the
  original EMISPlotting on the xlsx writes the same 23 `df_*.csv` data tables as the in-repo Python plotting (now
  ported to Julia, which writes the same tables) on the CSVs. — job
  20164032 steps 6a/6b — 2026-12-02
- Writer fidelity: the workbook patterns of the post-processing code written by XLSX.jl 0.12.4 and by csv_workbook.jl
  read back identically (`workbook_cases.jl` + `compare_workbooks.py`, 6 workbooks / 14 sheets). — 2026-12-01
- Writer speed: the largest hourly workbook (12 sheets × 12 × 8761 cells) writes in 0.9 s standalone. — 2026-12-01
- Removed as Excel-only: `combine_sheet` (combined cross-run workbook; nothing read it) and its `Pkg.activate(".")` at
  include time. — 2026-12-01
- Not written at all (inside `#= =#` in `cost_and_revenue_results.jl`): `g_*_dict`, `cost_revenue_uplift_by_tech*`,
  `hourly_revenue_breakdown_by_tech`, `hourly_cashflows.csv`; so `write_to_excel!` is never called. — 2026-12-01
  **Correction [aa/port_viz_pr59, 69ede96 / 7a40ca2] — 2026-12-31:** `cost_revenue_uplift_by_tech.csv` and
  `cost_revenue_uplift_by_tech_<first stage>.csv` are written again (PR #59 request; the first-stage writer now takes
  the stage name from `yearly_cashflow_first_stage_df_dict` and skips empty tables); `hourly_revenue_breakdown_by_tech`
  stays commented out. `write_to_excel!` is now `write_table_sheet!` in `postprocessing/src/utils/table_writer_utils.jl`
  (was `xlsx_processing_utils.jl`) and still has no live caller. Its old 10,000-row chunking wrote each chunk's header
  at the chunk's start row, overwriting the previous chunk's last data row; one `writetable!` call replaced it (code
  read; no output used it).

## 4. Tests (`test/postprocessing_plotting/`)

- `run_test_step_ordc_ercot_convex.sh` (sbatch from repo root, 8 h): 1 writer fidelity → 2 post-processing (12 years,
  `--category <run>`) → 3 output checks → 4 plotting (Julia, via `templates/run_plotting.sh` + a generated settings
  YAML)  → 5 figure checks → 6a/6b equivalence with the original packages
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
- `make_side_by_side.py LEFT RIGHT OUT.html`: HTML page with each PNG of two plot folders side by side.
- Steps 3-6 can be rerun on existing output without step 2 (post-processing skips a run whose folder exists). — 2026-12-02

## 5. Pitfalls and open bugs

- **PR #59 review findings, verified by reading the code at 04211e5 [aa/port_viz] — 2026-12-24. All FIXED on
  aa/port_viz the same day (commit after 04211e5); checked by plotting job 20590491 (ercot_20261203 15-yr No/Step/Curved,
  `ordc_years: [1, 5, 13]`, output GS_2026/Output_processing/ercot_20261203_y15_pr59fix_test): horizon events now
  fall in every year 1-13; vs the Dec 17 plots, all_outputs_y1.csv changes only in the 4 shortage/unserved rows (x100
  exactly), the other 71 rows incl. cap-hour counts are identical; the deck used the --plot-settings plot_dir.**
  - **Verified unit fact:** realized `energy_voll_uc` (year_1.h5, no_ordc) sums to 151,090.75 = the PSI store's
    `SystemBalanceSlackUp__Area` (UC, first 24 h of each day) sum in system per unit; system base 100 MW
    (`units_settings.base_value`) → 15.1 TWh UC slack in year 1 (13.4 TWh ED). — job 20590491 + h5py check — 2026-12-24
  Findings (as reviewed, before the fixes):
  - ORDC fig 1+: eligible runs are chosen by `Synchronous` only (`plotting/src/ordc.jl:123`), then every product in
    `ORDC_PRODUCTS` is dereferenced → a run without `Primary` crashes, a Primary-only run is dropped.
  - `ORDC_RUN_COLORS[i]` (`ordc.jl:149,151`) is not cyclic like `runcolor` (`ordc.jl:23`) → BoundsError for run 7+.
  - Cap-event counts use a fixed `ORDC_PRICE_CAP = 9999` (`ordc_data.jl:15`; used `ordc.jl:358,383,496`), but
    `scale_voll` (`src/markets_simulation/siip_simulation_definition.jl:269`) scales prices >= 990 by
    `resolution/60` → zero cap events for sub-hourly ED. Latent: GS/RTS runs use `rt_resolution` 60.
  - Horizon events (`ordc.jl:570-590`) compare only the selected `ordc_years`, so sparse years misdate events.
  - `energy_voll`/`reserve_voll_uc` in `realized_market_data` are system per-unit (EMIS divides PSI MW results by
    `base_power`, `siip_simulation_definition.jl:1367-1390,1543-1575`); `ordc_data.jl:115,119` sums them as MWh
    → 100x low on a 100 MW base.
  - PRAS heat-map x ticks are positions 0..11, not month labels (`plotting/src/resource_adequacy.jl:65`).
  - `run_plotting.sh:36`: a failing `make_slides.py` is followed by `break` → job exits 0.
  - `submit_workflow.py all` writes `<name>_plot_settings.yaml` in the workflow dir, but the slide builder picks a
    `slides.yaml` whose `plot_settings:` is the original file → per-run slides use the wrong labels.
  - `prepare_ra` (`postprocessing/src/utils/pras_results_parsing.jl:24`) ignores `num_years` (loads every year).
  - `plot_from_pp` (`postprocessing/templates/submit_workflow.py:157`) sets `num_years` = smallest run horizon and
    writes no `cost_years` → system cost of longer runs divided by the shorter horizon.
  - `compare_workbooks.py:18` and `check_postprocessing_outputs.py:36` import `viz_utils` (Python, removed by the
    port) → ModuleNotFoundError.
  - `make_side_by_side.py:35` builds `<img src=">path"` (the `>` inside the quotes) → broken images.

- **Gas-CT/Gas-T generation was missing from the price/generation tables and figures (FIXED [aa/port_viz_pr59];
  pre-existing from the Python).** `sum_gas_rows` (`plotting/src/price_generation.jl`, called on `df_all_gen` and `df_all_res`) sums the
  Gas-CT and Gas-T rows by `Case` only, so every year, hour and stage of both collapses into one row per run. In the
  ercot_20261203 15-yr tables `df_all_gen.csv` holds exactly 3 Gas-CT rows (Year 6307200, hour 3453586200, empty
  market_stage) and `df_all_gen_nat_dispatch.csv` none; the ERCOT runs have CT (→ Gas-CT) and GT (→ Gas-T) sheets. So
  the generation/reserves stacked-by-year and hourly figures lack both. Fix: group by Case, Year, hour and
  market_stage (changes those outputs). NPV (`["Case"]`) and cash flows by tech (`["Case", "year"]`) group correctly.
  — baseline job 20832177 tables + code — 2026-12-31
  **Fix verified** (grouping by Case, Year, hour, market_stage): ercot_20261229 y4 ORDC runs, job 20834519 vs 20834068
  (check 20834523, `check_gasfix.py`). Only the 6 `df_all_{gen,res,genres}[_nat_dispatch].csv` tables and the 27
  `price_generation/*_stacked_*` figures change; the other 17 tables and 198 figures are identical. Per table: non-Gas
  rows unchanged, no Gas-T rows left, one Gas row per key with a market stage and a real Year (1-4)/hour, and the Gas
  total per Case equals the old collapsed row (e.g. df_all_gen 3 rows → 1,182,600). — 2026-12-31
- **Plotting overwrites `gen_output_by_type_year_<ms>.csv` in the post-processing run folder** (`plotting/src/
  generation.jl:16`, as the Python did), so after plotting that file is the plotting version (other column order;
  *hypothesis:* summed from hourly sheets keeping negative storage output), not the post-processing one. Compare it only
  between outputs that were both plotted or both not. Seen: ercot_20261229_ordc_y4 files stamped 11:18 by plot job
  j2196595 while post-processing ended 11:03; LDES y4 −1.01e6 (plotting) vs 5.84e6 (pp, negatives filtered). — 2026-12-31
  **Confirmed (hypothesis above) — 2027-01-01:** post-processing sums only hours ≥ 0 of `capacity_factors_<ms>` × maxcap
  (`postprocessing/src/utils/capacitiy_results.jl:293`); plotting sums every hour of the `gen_output_by_type_hour_<ms>`
  sheets (`generation.jl:13`), so storage charging counts negative. Un-plotted pp output (pp_after, 20261229_no_ordc
  y1-4) vs the plotted y4 folder: all techs equal except LDES y4 (pp 5,837 GWh, plotting −1,011 GWh; BA is 0 in both).
  The generation figures show the plotting (net) version.
  **FIXED [aa/port_viz_pr59] — 2027-01-01:** `plot_generation` now reads post-processing's file and writes nothing into
  the post-processing folder (`write_gen_output_by_type_year` removed). Output folders plotted before still hold the
  plotting version until post-processed again.
- **`net_load_timeseries.csv` changes while the run is still going:** `parse_net_load` reads `<run>/timeseries_data_files/
  <scenario>/sim_year_<y>/Net Load Data/load_n_vg_data.csv`, which the live run rewrites for every year (sim_year_1
  included) and sums the WT/PVe columns of the decided projects. Post-processing the same 4 years at 11:03 and 19:36 gave
  different wind/solar in all 35,040 hours. Post-process finished runs when this table matters. — 2026-12-31
- **Capacity difference figure was blank (FIXED [aa/port_viz_pr59] f08bcb1).** `plot_capacity_difference` subtracted
  a run labelled "Base", which no cases CSV has, so nothing was drawn. It now plots each run minus the first run of the
  cases CSV (`total_cap_by_year_difference_<run>_vs_<first run>`); slide added to `plotting/slides/slides.yaml` and
  GS_2026 `slides_template.yaml`. Job 20834068 drew Step − No ORDC and Curved − No ORDC. — 2026-12-31
- **frames.jl (pandas emulation) removed [aa/port_viz_pr59] cdddde1:** plotting uses DataFrames joins/vcat/stack/
  unstack and the plain helpers at the top of `plotting/src/helpers.jl` (`sum_by`, `mean_by`, `row_sums`,
  `fill_missing0!`, `pivot_sorted`, `sum_gas_ct_rows`, ...). Verified no output change vs 618fa8a: 23 tables equal,
  225 figures byte-identical (jobs 20832177/20834068/20834286). DataFrames `innerjoin`/`leftjoin` with
  `order = :left` keep the left columns then the right non-key columns, as pandas merge did; joins with overlapping
  non-key columns throw unless `makeunique = true` (pandas added _x/_y). — 2026-12-31
- **BUG-1 (open, pre-existing; fix after the port): investment-capacity plot is always empty.** `plot_capacity`
  (`plotting/src/capacity.jl` `plot_capacity`, from EMISPlotting `viz_utils.py:2176`) reads `investment_cap_by_year_<tech>.csv`, which post-processing never writes (only the
  combined `investment_cap_by_year.csv`, which has data, e.g. 8400-10200 MW PVe per year). `df_cap_investment_cap_by_year.csv`
  is header-only and the `investment_cap_by_year_*` figures are missing; same with the original EMISPlotting. Use the
  combined CSV directly until fixed. — job 20164032 step 5/6b — 2026-12-02
  **FIXED [aa/port_viz_pr59] — 2027-01-01:** post-processing writes `capacity_by_year.csv` (`write_capacity_by_year`,
  `postprocessing/src/utils/capacitiy_results.jl`) and `plot_capacity` reads it when present (older outputs fall back to
  the per-tech files, so their investment table stays empty until post-processed again). Also found: the old
  `investment_cap_by_year.csv` row 1 is the whole existing fleet (existing units have construction year 1; e.g. ERCOT
  20261229_no_ordc row 1 = 127,333 MW = total year-1 capacity), and cancelled builds (retirement year <= construction
  year; a 200 MW CT with construction year 4, retirement year 3) count as investment in their construction year and in
  `retire_cap_by_year_<tech>` in their cancellation year although never online. Job 20849913 +
  `/scratch/aayad/pr59_compare/capfile/check_capfile.py`: total/derated equal the per-tech files, retirement + cancelled
  = `retire_cap_by_year_<tech>`, total(y) = total(y-1) + investment(y) - retirement(y) exactly, all other 351 pp files
  identical to the pre-change baseline except `net_load_timeseries.csv` (live run, see above).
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
    901-902 (generation/reserves stacked titles; EMISPlotting line numbers, reproduced in `plotting/src/`) and 2489 (generation message) give "9" for 12 years; the capacity/cost
    titles use `max(int(x) ...)` and give 12. — log of 20164032 + code — 2026-12-02
  - Price-spike plots select `Case == 'LDES_only_w_Multi-Day'` and `Year >= 2029`, so they draw nothing for other runs.
    The Year column is the simulation year 1..N, so `GSw_prcgen_spikes_cutoff_year = 2029` (`plotting/src/config.jl`)
    excludes every row even for a run with that label. — code read 2026-12-31
  - Plotting writes `gen_output_by_type_year_<ms>.csv` into the post-processing run folder, overwriting the
    post-processor's `gen_output_by_type_year_uc.csv` (check post-processing output before plotting). — code read
    2026-12-01
  - `plot_npv_by_investor` first-stage path bug (Operating Reserves/Costs NaN), see `plotting/README.md`.

- Julia plotting: never run on a login node (the first package load takes ~3.5 min there, and a long-running Julia
  process was killed); use a job (`debug`/`short`). `--formats` takes png, pdf, svg (no jpg). It stops if a run folder
  holds leftover `.xlsx` results (the Python converted them). Login-node table comparisons of the ~1.7 GB tables
  get killed too: run `compare_plot_tables.py` in a job. — 2026-12-02

## 6. Behavior changes vs the original packages (everything else verified equal, §3)

1. `.xlsx` workbooks → `.csv` / `<name>/<sheet>.csv` (same cells).
2. (none — empty `Sheet1` is still written; see §3.)
3. Combined cross-run workbook (`combine_sheet`) no longer produced.
4. Figures `.jpg` → `.png`/`.pdf` (`--formats`, `--dpi`, default 300).
5. Plotting runs, labels, years, results and plot folders come from arguments (old hard-coded values without them).
6. "Average Annual System Cost" divisor: hard-coded 19 → `--num-years`.
7. Post-processing with `--run` stops if no `--category` is a substring of a run name (was: header-only tables).
— plan §6 — 2026-12-02
8. Default figure format is png only (was png + pdf): `config.jl` `fig_formats`/`--formats`, `templates/plot_settings.yaml`,
   `postprocessing/templates/submit_workflow.py`. Pass `--formats png,pdf` (or `formats:` in the YAML) for PDFs. The slide
   deck (`slides/make_slides.py`) needs png. — 2027-01-01
9. ORDC figures (`plotting/src/ordc.jl`): runs take `MPL_CYCLE` and technologies `map_color_tech` through the EMIS name
   of each ORDC label (`ORDC_TECH_EMIS`; GT = lighter Gas-CT), as the other plots (was an ORDC-only palette); the grey
   note under each figure is gone; one framed horizontal legend at the bottom (`olegend!`), which reorders a full
   multi-row grid so entries read row by row (Makie fills nbanks > 1 column by column). Data and tables unchanged.
   Checked on ercot_20261229 ORDC y1-2 + horizon: jobs 20838597, 20839766. — 2027-01-01
10. PRAS shortfall heat maps (`plot_pras_shortfall`): OrRd_9, linear, one color range per load scenario shared by all runs
    and investment years, as the C4 EUE heat maps (`/projects/gridra/C4-TestSystems/4-postprocessing/eue_heatmap_utils.jl`,
    one scale per region); was Makie `:hot` with one range per figure. One range for all scenarios blanked the low
    scenario (ERCOT: scenario 1 max 647 MWh vs scenario 2 max 526,900 MWh; job 20844175). — 2027-01-01
11. New post-processing output `capacity_by_year.csv` (year, tech, total_mw, derated_mw, existing_mw, investment_mw,
    retirement_mw, cancelled_mw; definitions in the `write_capacity_by_year` docstring); the old capacity files are still
    written, unchanged. Plotting reads it: the investment table and figures are drawn (simulated builds only, year 1 = 0),
    and the retirement table/figures no longer include cancelled builds (with the file present). Total and derated
    unchanged. — 2027-01-01
12. Generation figures use post-processing's `gen_output_by_type_year_<first stage>.csv` (storage =
    discharge, hours >= 0) instead of plotting's recomputation (every hour, storage net of charging); other technologies
    unchanged. Plotting no longer writes into the post-processing folder. — 2027-01-01
