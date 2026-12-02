# Plot post-processed EMIS results

Arguments: `$ARGUMENTS` = `<post-processing output dir> <num years> [run names...] [--labels ...] [--formats png,pdf]`.

Read the `emis-postprocessing` skill first. Then:

1. Check `<output dir>` holds one folder per run (default: all run folders in it) and no `.xlsx` files. If a run has no
   post-processing output yet, say so and offer `/emis-postprocess`. If its cost/revenue tables are header-only, it was
   post-processed with a `--category` that is not in the run name: say so instead of plotting (plotting would crash).
2. Labels default to the run names; ask only if the user wants nicer legend names.
3. From `plotting/`, with `/nopt/nlr/apps/kestrel-cpu/anaconda3/2025.12-2/bin/python`:
   `python viz.py --results-dir OUT --runs R1 [R2 ...] --labels L1 [L2 ...] --num-years N --plot-dir OUT/plots --formats png,pdf --dpi 300`
   then `python ra_viz.py` with the same flags. One run of 12 years takes ~7 min; many runs/years go to a
   `short`-partition job.
4. Run `python test/postprocessing_plotting/check_plotting_outputs.py OUT/plots --run R1 --label L1 --formats png,pdf --dpi 300 --ra`
   and report the result and where the figures are. Lines marked `KNOWN` are open pre-existing bugs (e.g. the empty
   investment-capacity plot, BUG-1), not failures of this run.
