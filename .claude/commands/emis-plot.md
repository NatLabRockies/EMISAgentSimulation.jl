# Plot post-processed EMIS results

Arguments: `$ARGUMENTS` = `<post-processing output dir> <num years> [run names...] [--labels ...] [--formats png,pdf]`.

Read the `emis-postprocessing` skill first. Then:

1. Check `<output dir>` holds one folder per run (default: all run folders in it) and no `.xlsx` files. If a run has no
   post-processing output yet, say so and offer `/emis-postprocess`. If its cost/revenue tables are header-only, it was
   post-processed with a `--category` that is not in the run name: say so instead of plotting (plotting would crash).
2. Labels default to the run names; ask only if the user wants nicer legend names.
3. In the user's analysis folder (ask where if unclear), copy `plotting/templates/{run_plotting.sh,plot_settings.yaml,plot_cases.csv}`
   if they are not there yet; fill `plot_settings.yaml` (`results_dir`, `num_years`, `plot_dir`) and `plot_cases.csv` (one row per
   run: `run,label`). Then `sbatch run_plotting.sh` from that folder, or `./submit_workflow.py plot` where the torc driver is (default
   folder `Phase2_EMIS_Analysis/GS_AAYAD/HPC_Analysis_Runs/postprocessing/`); never on a login node. One 14-year run takes
   ~3.5 min, ~4.6 GB.
4. In a job (or after it), run `python test/postprocessing_plotting/check_plotting_outputs.py <plot_dir> --run R1 --label L1 --formats png,pdf --dpi 300 --ra`
   and report the result and where the figures are. Lines marked `KNOWN` are open pre-existing bugs (e.g. the empty
   investment-capacity plot, BUG-1), not failures of this run.
