---
name: emis
description: Verified facts for working with EMISAgentSimulation.jl — project initialization (initialize_emis_project, project_spec, write_system_inputs), what scenarios.csv and investor files actually control, which code uses unit sizes and which cancels, the gen.csv PMax fix, and how to run tests, jobs and plotting on Kestrel. Use before building or changing an EMIS project/spec/case, debugging investor-side data, or running EMIS tests and jobs.
---

# EMIS — verified knowledge

Every entry was checked against code, data or a run. Format: **claim** — evidence — date. Add new findings here in the
same turn they are found; mark unconfirmed items *hypothesis*; correct wrong entries explicitly. PSY/PSI details are in
the `sienna-psy` skill, PRAS/derating in `sienna-pras`.

Code paths are relative to `src/`, branch `aa/Claude` @ 2fe9c10 unless marked **[ordc_tests]**: those entries describe
code committed on `aa/ordc_tests` @ 0c204b1 (2026-11-16) that is NOT on `aa/Claude`. Re-grep line numbers.

## 1. Project initialization (`project_init/project_initializer.jl`, `initialize_emis_project`)

- **Existing-unit `Size` and `gen.csv` "PMax MW" are derived from the PSY system** (`write_system_inputs` →
  `extract_fleet`, `extract_gen_table` in `project_init/system_extractor.jl`). From the spec's `projectexisting.csv` only
  `Investor`, `GEN_UID` and an optional `Online Year` are used (`_ownership_override`); all other existing-unit economics
  (heat rate, fuel price, fixed O&M, capex, lifetime) come from `config/project_defaults.csv` (ATB) unless the spec
  supplies its own `project_defaults.csv`. — 2026-11-14
  - **Correction [ordc_tests]:** `Lifetime` is now also a per-unit override:
    `PER_UNIT_OVERRIDE_COLUMNS = ("Online Year", "Lifetime")` (`system_extractor.jl:574`), looped in `extract_fleet`.
    `_ownership_override` parses whole numbers as `Int64` first, so `Online Year` stays an integer
    (`calculate_capcost_and_wacc` dispatches on it; a Float64 was written back as `"1996.0"`). Regression test fails 25 vs
    31 without the override. — 0c204b1, 2026-11-16
- **A complete `projectoptions.csv`** (all `PROJECT_OPTION_DOWNSTREAM_COLUMNS`) is kept verbatim, filtered by an
  `Investor` column (`_complete_projectoptions_for_investor`); a minimal one is completed from defaults. — 2026-11-14
- Spec top-level `characteristics.csv`, `finance_params.csv`, `MACRS Schedule.csv`, `project_capex.csv`, `sizedict.csv`
  are copied into **every** investor, overriding per-investor files; keep per-investor files under
  `spec/investors/<investor>/` when they differ. — 2026-11-14
- `system_config/` bundle copies only `system_config.csv, zones.csv, technologies.csv, scenarios.csv,
  devices_to_remove.csv` (`_write_system_config_bundle`); `unit_type_aliases.csv` is not copied. — 2026-11-14
- **`config/ercot_est/system_config/devices_to_remove.csv` lists 62 RTS-GMLC unit names** (e.g. `115_STEAM_1`), none in
  the ERCOT system; they are only skipped with warnings (`prune_system_devices!`). — 2026-11-14
- An owned unit that is `available = false` in PSY makes `extract_fleet` error; remove it from ownership. — 2026-11-15
- **ATB default lifetimes** (`config/project_defaults.csv`): ST 55, CT 55, CC 55, GT 56, NU_ST 100 years. Without a
  per-unit `Lifetime`, every existing unit of a type gets that value. — verified in file 2026-11-16
- **`validate_existing_project_lifetimes`** (`project_init/project_input_validation.jl:224`, called from `extract_fleet`,
  `system_extractor.jl:743` on aa/Claude, `:761` [ordc_tests]) errors if any unit has `Lifetime - (start_year - Online
  Year) < 0`. GS ERCOT uses per-unit lifetimes (GT 55-62, ST 55-67; 101 owned units differ from ATB), set so 24 old units
  have exactly 3 years left in 2020; with ATB lifetimes those 24 fail. — data check 2026-11-15
- **A relative `--output-dir` is stored relative** in `project_metadata.csv` (e.g. `base_dir,project/EMIS_RTS_Analysis`);
  pass an absolute path. — 2026-11-15
- **A failed init leaves a partial project** (including `project_metadata.csv`), and `initialize_emis_project` refuses an
  existing target (`project_initializer.jl:943,948` [ordc_tests]: "target already exists"); delete it before re-running.
  — 2026-11-15
- **Init's `gen.csv` contains ALL available generators** (owned or not). `read_rts` builds availability for every
  `gen.csv` row and fails on a hydro unit without a profile column (ERCOT AUSTIN_1/2, 0 MW; job 19915461).
  **[ordc_tests]** init now runs `prune_configured_devices!(sys, target_config_dir)` before extraction
  (`project_initializer.jl:1134`), so listing a unit in `devices_to_remove.csv` keeps it out of `gen.csv` and the investor
  files (the system file is unchanged). `"Generator"` works as `device_type` for HydroDispatch (job 19920148).
  — 2026-11-15/16
- **Storage `Duration Hr`** = PSY `storage_capacity × base_power / size` (`system_extractor.jl:683` [ordc_tests]). GS
  `projectexisting` durations disagree for 42/62 ERCOT storage units, so derating seeds may lack the
  `existing_STOR_<d>` columns the validator requires. — 2026-11-15

## 2. What scenarios.csv and investor files control

- **The runtime scenario list comes from investors' `markets_data/scenario_data.csv`** (`get_all_scenario_names`,
  `utils/market_utils.jl:995`), not from `scenarios.csv`. ED and PRAS systems are built per scenario; MD/UC once, from
  the `pcm_scenario` setting. — 2026-11-14
- In `scenarios.csv` only `scenario_name` matters (validation: every `timeseries/<scenario>/` folder must be listed;
  derating seed per listed scenario; `get_default_scenario` = first row). `probability` and `weather_year` are parsed but
  never used; investor weights come from `scenario_data.csv` `probability`. `pcm_label` is only used to build file names
  in the legacy (NTP `input_processing/`) path. — 2026-11-14
- The validator accepts scenario probabilities that sum to 1 **or** are all 1.0. — `project_init/validate_project.jl:95-115`
- **`_validate_psy_generator_names`** (`project_init/validate_project.jl:~350-390`) requires a WIND/PV column for every
  WT/PVe generator and has **no `get_available` filter**, while PSI/PRAS skip unavailable units. Glove Solar (unavailable,
  no column) therefore fails validation although it is inert in simulation (job 19902259). This corrects the earlier note
  that Glove Solar needs no action: it needs action for validation. **[ordc_tests]** the validator now prunes
  `devices_to_remove.csv` first (`prune_configured_devices!(..., config_root)`), so listing the unit there is the fix.
  — 2026-11-15/16
- **TopNetLoad derating is recomputed at simulation setup** (`struct_creators/simulation_structs/agent_simulation_creator.jl`
  ~443-475, `setup/update_derating` pmap → `update_derating_factor!`) before year 1, overwriting the `existing_`/`new_` VRE
  and STOR columns; seed values matter only for generic `STOR_<d>` (init_CC) and thermal columns (RTS log 19834716
  l.783-787). — 2026-11-15

## 3. Code that uses unit sizes (`get_maxcap` / `Size`)

Cancels (profile ÷ size × same size): Sienna dispatch, PRAS capacity, investor energy (`operating_profit.jl:268-282`,
`buildphase_conversion.jl:123,135`), realized capacity factors and reserve % (`siip_simulation_definition.jl:382-568`,
÷ `get_device_size` = `get_rating` for RenewableDispatch, `utils/general.jl:60`), realized energy/REC revenue.

Does **not** cancel (a wrong size changes results): fixed O&M = `$/MW × size` (`project_creator.jl:418`) → NPV and
retirement (`npv_functions.jl:24`); TopNetLoad/ELCC derating denominators; capacity-market supply quantity
(`actual_capacity_mkt_clearing.jl:33`) and revenue (`utils/market_utils.jl:330`, `total_profit.jl:65,153`); investor CEM
existing capacity (`market_project_creator.jl:299`); non-ORDC reserve scaling by PV+wind capacity growth
(`actual_market_simulation.jl:386`). — 2026-11-14

## 4. gen.csv PMax bug (fixed; committed 0c204b1 on `aa/ordc_tests` 2026-11-16, not on `aa/Claude`)

- **Before the fix, project-init `gen.csv` PMax for wind/PV was 100× too small:** `_component_capacity_mw` fell back to
  `get_rating` (system per unit) for RenewableDispatch. The investor reader computes availability = profile ÷ PMax
  (`test_system_parsers/rts_reader.jl:246-283`), so wind/PV availability was ~100× (RTS run 19834716: 303_WIND_1 max 99.2)
  and enters the investor CEM unclipped (`struct_creators/market_structs/market_project_creator.jl:10-33`). Affects every
  project built by project init before the fix (all Nov 8–11 RTS ORDC/seasonal runs). GS legacy (hand-made `gen.csv`) is
  not affected.
- Fix [ordc_tests]: `_component_capacity_mw` (`system_extractor.jl:109`) returns `get_max_active_power × system base
  power` for `RenewableGen`. The same commit also changed the MethodError/ArgumentError fallback from `get_rating` to
  `get_rating × base_power`, which changes the result for any other type that reaches it (none known: thermal, hydro and
  storage read their limits directly). Regression test: last testset in `test/test_project_input_validation.jl` (fails with
  PMax 0.6 vs 60 without the fix). Full suite job 19898822: 1414 pass, 4 broken (pre-existing). — 2026-11-15
- Check after any project init: `gen.csv` PMax must equal `projectexisting` Size for every owned unit.
- **Who is affected:** `system_extractor.jl` is only reached through `initialize_emis_project` → `write_system_inputs`
  (`project_initializer.jl:1140`; 1143 [ordc_tests]) → `extract_gen_table` → `_component_capacity_mw`. Runs from an already-initialized
  project keep the old PMax until init is re-run. ERCOT `ercot_ordc/project` (init job 19902259) already has correct
  PMax (`check_init.jl`: PMax = Size). — 2026-11-16

## 5. Running on Kestrel

- **Tests:** `test/includes.jl` loads Xpress, which needs
  `module use /nopt/nrel/apps/software/xpressmp/modules/default; module load xpressmp/9.2.5` and
  `LD_LIBRARY_PATH=/projects/gridra/aayad/julia/artifacts/6eee2bac22f7dfdc10fb702aa4772f3528a48cb0/lib:$LD_LIBRARY_PATH`;
  without them every test errors during `Xpress` initialization. One file:
  `julia --project=test test/runtests.jl test_project_input_validation`. The 4 `@test_broken` in `test/test_ordc.jl`
  (lines ~241, 310, 312, 466) are known problems, not regressions. — 2026-11-15
- **Test-suite problems flagged on PR #59, verified by reading 04211e5 [aa/port_viz] — 2026-12-24. FIXED on aa/port_viz
  the same day: `using Xpress` moved to `test/psi_test_utils.jl`; `test_PSI.jl` load-type test uses the tracked RTS-GMLC
  example system (PowerLoad => 3); `_unmodeled_component_types` keeps only `PSY.Device`/`PSY.Service` types. Default
  suite without any Xpress module: 1427 pass, 4 broken (the known test_ordc.jl ones), 0 fail (job 20590222).**
  **Correction to the Tests line above (2026-11-15):** after this fix the default suite no longer needs Xpress; only
  `test_PSI_build_solve.jl` / `test_ordc_simulation.jl` do. Before the fix (as reviewed):
  `using Xpress` in `test/includes.jl:18` makes every test need Xpress, even solver-free ones; `test_PSI.jl:139`
  (default suite) reads `test/test_systems/sys_MD_year1.json`, which `.gitignore:27` excludes, so a fresh checkout
  fails; `_unmodeled_component_types` (`test/psi_test_utils.jl:59`) compares all `get_existing_component_types`
  (buses, areas, arcs too) with the template's device/service types, so the `isempty` checks in
  `test_PSI_build_solve.jl:39,53` cannot pass on a full system (*hypothesis* from the code, not run).
- Julia: `/home/aayad/.juliaup/bin/julia` (use the absolute path in batch scripts). — 2026-11-14
- **Package loading from the shared depot (`/projects/gridra/aayad/julia`, Lustre) is slow on busy days; how Julia
  1.12.7 picks a cache** (read in `share/julia/base/loading.jl`, 2026-12-31):
  - A new compile is written to `compiled/v1.12/<Pkg>/<slug>_<crc>.ji/.so`, the crc depending on the active project
    path, Julia binary, flags and preferences (`compilecache_path`); but loading accepts **any** valid variant in any
    depot of `JULIA_DEPOT_PATH`, whatever project wrote it. A checkout with the same Manifest reuses another
    checkout's caches (aa/port_viz_pr59 plotting loaded port_viz's; no `*_boAjL` file was written).
  - Accepting a cache reads the whole `.so` (CRC, `isvalid_pkgimage_crc`) and every source file of the package
    (size + CRC, `stale_cachefile`, ~line 4033), for each candidate until one is valid; on Lustre that is the slow part
    (`cl_sync_io_wait`, 2-6 % CPU). Julia touches the `.ji` it loads (mtime changes, ~line 2157).
  - Sources are taken from the first depot that has them (`resolve_depot`), so a local copy placed first is used.
  - `scripts/julia_local_depot.sh` [aa/port_viz_pr59] copies the Manifest's caches and source folders to `$TMPDIR`
    (tmpfs) and stacks it first; sourced by both run_*.sh templates. Measured (jobs 20834140/1, 20834287/8, same
    time, separate nodes): plotting env 793 s shared vs 550-608 s local incl. 104-263 s copy; post-processing
    (port_viz env: EMIS, PSI, PRAS) 470 s vs 222-238 s incl. 156-171 s copy. Nothing recompiled.
  - Running the default `julia` (1.12.1 here) instead of `julia +1.12` (1.12.7) precompiles separate caches.
- **Plotting:** system `python3` has numpy/pandas only via user site-packages (`python3 -I` hides them) and a broken
  matplotlib; use `/nopt/nlr/apps/kestrel-cpu/anaconda3/2025.12-2/bin/python`. — 2026-11-14
  Post-processing and plotting of runs: see the `emis-postprocessing` skill. — 2026-12-01
- `ls` is aliased to `ls -l`; `ls -d $VAR` in scripts produces extra fields. — 2026-11-14
- **`sacct` shows `COMPLETED 0:0` even when Julia fails** inside a torc/batch job; always read the job's log. — 2026-11
- Short jobs: partition `short` (4 h limit), account `gmlcmarkets`. — 2026-11-14
- **Kestrel's system Python went 3.6 → 3.9 (`/usr/bin/python3` = 3.9.25; `/usr/lib64/libpython3.6m.so.1.0` is gone).**
  PyCall in the shared depot (`/projects/gridra/aayad/julia/packages/PyCall/1gn3u/deps/deps.jl`, built Feb 16) still
  points at the 3.6 library, so any fresh precompile of PyCall/PyPlot fails, and with it `using EMISAgentSimulation`
  (EMIS depends on PyPlot). Seen in post-processing job 20160880 and with `julia --project=. -e 'using PyPlot'` in this
  repo. Jobs already running keep working; restarts and new runs fail. The fix is `Pkg.build("PyCall")` with `PYTHON`
  set to a Python that has matplotlib. It rewrites the shared deps.jl for every env. — 2026-12-01
- **Cases of one project share `<test_system_dir>/constructed_systems/` (and `base_dir/cluster_indices_*`,
  `rep_periods_*`), built on first use with an `isfile` check and no lock** (`create_rts_sys`,
  `rts_psy_creator.jl` ~300-435: MD/UC/ED per scenario and year, PRAS in `sim_year_1`). Starting several cases of a
  fresh project at once makes them build the same files concurrently, and a case can read a file another is still
  writing. GS_2026 `ercot_20261203` (Dec 4): no_ordc started 22:20, step 22:33 (rebuilt years 6-15 over no_ordc's),
  curved 22:45 crashed at 22:53 in `PSY.System(ED_filename)` with `HDF5 H5Error: Error copying object /time_series` /
  `bad object header version number` on `scenario_1/sim_year_10/RT_sys_...h5`, which another job finished writing at
  22:53:00. The surviving runs were fine and all 249 files opened cleanly afterwards (h5py + json). Once every year is
  built, later cases only read. **Start one case first and the rest only after its log shows the PRAS system built**
  (~1 h for 15 years x 3 scenarios), or pre-build. — 2026-12-05
