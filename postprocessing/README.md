# EMIS post-processing

Ported from `GS_EMIS_packages_AAYAD/EMISPostProcessing.jl` (Dec 2026). **Outputs are CSV only.** The code still calls
`XLSX.openxlsx(...".xlsx")`, but `XLSX` is bound to `src/utils/csv_workbook.jl`, which writes each workbook as
`<name>.csv` (only the default sheet) or as a folder `<name>/` with one `<sheet>.csv` per sheet plus
`_sheet_order.csv`. Each CSV holds the sheet's exact cells (hourly sheets have no header row). The plotting
(`../plotting`, `read_workbook`) reads this layout. The combined cross-run workbook (`combine_sheet`) was Excel-only
and is no longer produced. Tests: `../test/postprocessing_plotting/`; usage notes: `.claude/skills/emis-postprocessing`.


## Running (from an analysis folder, with torc or sbatch)

`templates/` holds the files to copy into an analysis folder (e.g. `Phase2_EMIS_Analysis/GS_AAYAD/HPC_Analysis_Runs/postprocessing/`),
together with `../plotting/templates/`:

| File | Purpose |
|---|---|
| `pp_settings.yaml` | `emis_repo`, `output_dir` (one subfolder per run), default `num_years`/`num_zones`, optional `scenario`, Slurm partition/walltime of the post-processing and plotting jobs |
| `pp_cases.csv` | one run per row: `run_dir` (required, `.../Results/<run name>`), optional `label` (name in the plots of `all`), `num_years`, `num_zones`, `category` (default: the run name), `case_data` |
| `run_postprocessing.sh` | runs `src/emis_post_processing.jl` of `EMIS_REPO` with the flags it gets; `sbatch run_postprocessing.sh --run DIR --num-years N ...` works on its own |
| `submit_workflow.py` | torc driver: `./submit_workflow.py postprocess` (one job and node per run), `plot` (one plotting job from `plot_settings.yaml`), `all` (plotting waits for every post-processing job and plots the runs of `pp_cases.csv`, `num_years` = their smallest; only `plot_dir`, `formats`, `dpi` come from `plot_settings.yaml`); `--dry-run`, `--skip-existing`, `--name`, `--qos` (else `slurm.<postprocess|plot>.qos`) |

`submit_workflow.py` checks everything before submitting: run folders and `simulation_data_year_<N>.h5` exist, the
category is part of the run name, no output folder exists yet (post-processing would skip that run; delete it to
redo, or `--skip-existing`), and for `plot` that every run of `plot_cases.csv` is post-processed already. Workflow files: `torc/workflows/<name>.yaml`; logs:
`torc_output/<name>/job_stdio/`. One 12-14 year ERCOT run: 0.5-5 h, ~155 GB (one full node).

A Julia package for post-processing EMIS (Electricity Market Investment Simulation) analysis results. This package processes simulation outputs from EMIS agent-based market simulations to generate comprehensive reports, financial analyses, and resource adequacy assessments.

## Overview

This package handles the post-processing of multi-year electricity market simulations that include various resource types (thermal, renewable, storage), different market designs, and investor decision-making under uncertainty. The package generates detailed CSV reports, capacity analysis, financial metrics, and reliability assessments.

## Main Files

### `emis_post_processing.jl`
**Main execution script** that orchestrates the entire post-processing workflow. This is the entry point for processing simulation results.

**Key Features:**
- Configures processing parameters (directories, scenarios, resource types)
- Loops through multiple scenarios for batch processing
- Coordinates all analysis modules (financial, capacity, reliability)
- Supports processing of 11-15 year simulation horizons
- Handles various market design scenarios (ORDC, capacity markets, RPS policies)

**Use this file when:** You want to run the complete post-processing pipeline for one or multiple scenarios.

**Command-line flags (added Nov 2026).** With no flags the script uses the settings at the top of the file, as
before. Flags override them:

| Flag | Meaning | Default |
|---|---|---|
| `--run DIR` | a run's results folder (`.../Results/<run name>`, holds `simulation_data_year_N.h5`); repeat per run | the `cases` list |
| `--case-data DIR` | that run's case config folder (`markets_data`, reserve penalties); repeat in `--run` order | `case/base_dir` + `case/name` from the run's year-1 checkpoint |
| `--num-years N` | years to process | 15 |
| `--num-zones N` | zones in the system (ERCOT 8, RTS-GMLC 3) | 8 |
| `--output-dir DIR` | one subfolder per run | `output_dir/Results` |
| `--scenario NAME` | load/weather scenario | `scenario_1` |
| `--category NAME` | category label; must be a substring of every `--run` name, otherwise the per-case tables (capacity, costs, revenues, NPV, cashflows) are empty. With `--run` the script stops if no run name contains it | `High_RPS` |

The environment points EMISAgentSimulation at this repository (`[sources]` path `..`). The environment (git-ignored
Manifest) was re-seeded on 2026-11-11 from `EMISAgentSimulation.jl/Manifest.toml` (PowerSimulations 0.37.1,
PowerSystems 5.12.3, Julia 1.12.7) plus Revise/XLSX/Cbc/Gurobi.

## Utility Modules

### `utils/input_parsing.jl`
**Data preparation and uplift calculations** for market simulation results.

**Key Features:**
- Parses raw simulation data from JLD2 files
- Calculates market uplift payments and revenue reconciliation
- Processes multi-stage market clearing results (day-ahead, real-time)
- Handles reserve product revenues and capacity market payments
- Manages carbon tax calculations and fuel cost accounting

**Use this file when:** You need to understand how raw simulation data is processed into structured financial metrics.

### `utils/cost_and_revenue_results.jl`
**Financial analysis and Excel report generation** for all market participants.

**Key Features:**
- Generates comprehensive Excel workbooks with multiple sheets
- Processes capacity, generation, revenue, and cost data by technology and investor
- Calculates NPV, cash flows, and profitability metrics
- Creates technology-specific and investor-specific financial breakdowns
- Exports hourly revenue streams and cost components

**Use this file when:** You need detailed financial analysis outputs or want to customize Excel report formats.

### `utils/capacitiy_results.jl`
**Capacity analysis and resource adequacy metrics** processing.

**Key Features:**
- Processes installed capacity evolution over simulation years
- Calculates retirement and new build statistics by technology
- Generates resource adequacy metrics (LOLE, NEUE, IRM calculations)
- Processes capacity factor and utilization statistics
- Creates capacity market participation and revenue analysis

**Use this file when:** You need capacity planning insights, resource adequacy assessments, or retirement/build statistics.

### `utils/csv_workbook.jl`
**CSV writer with the XLSX.jl API** used by the modules below (see top of this README).

### `utils/xlsx_processing_utils.jl`
`write_to_excel!` (chunked table writer, on top of the CSV writer). The cross-run `combine_sheet` was removed.

**(Original description, Excel-only parts removed)** utilities for formatting reports.

**Key Features:**
- Combines multiple Excel files from different scenarios
- Merges data across worksheets while preserving structure
- Handles large datasets across multiple simulation runs
- Provides utilities for cross-scenario comparison reports

**Use this file when:** You need to consolidate results from multiple scenarios into comparative analysis reports.

### `utils/realized_profit_recalibration.jl`
**Financial recalibration and profit adjustment** calculations.

**Key Features:**
- Recalibrates realized profits based on actual market outcomes
- Adjusts for value of lost load (VOLL) scaling based on market resolution
- Handles multi-resolution market clearing (5-minute, 15-minute, hourly)
- Processes revenue reconciliation between planned and realized outcomes

**Use this file when:** You need to adjust financial projections based on realized market conditions or investigate profit reconciliation issues.

### `utils/pras_results_parsing.jl`
**Resource adequacy analysis** using PRAS (Probabilistic Resource Adequacy Suite) integration.

**Key Features:**
- Processes probabilistic resource adequacy assessment results
- Combines PRAS shortfall analysis with EMIS lost load events
- Generates reliability metrics and identifies critical periods
- Creates timeline analysis of system adequacy

**Use this file when:** You need detailed reliability analysis or want to combine probabilistic assessments with market simulation results.

### `utils/net_load_parsing.jl`
**Load and renewable generation analysis** for system operations insights.

**Key Features:**
- Processes net load time series accounting for wind and solar generation
- Separates load, wind, and solar components by zone
- Generates hourly, daily, and seasonal net load patterns
- Supports analysis of renewable integration impacts

**Use this file when:** You need to analyze system operations, renewable integration effects, or net load variability patterns.

## Usage

See "Running" above. Without flags, `emis_post_processing.jl` uses the paths and scenarios set at its top.
