# Post-process an EMIS run

Arguments: `$ARGUMENTS` = `<run results dir> <num years> [num zones (default 8)] [output dir] [category]`.

Read the `emis-postprocessing` skill first. Then:

1. Check the run: `<run results dir>` must contain `simulation_data_year_<num years>.h5`. If the run is still going,
   say which years exist and use only finished years.
2. Output dir default: `/projects/gmlcmarkets/Phase2_EMIS_Analysis/GS_AAYAD/Output_processing/<run name>_<N>yr`. If
   `<output dir>/<run name>` already exists the script skips the run; ask before moving or deleting it.
3. Category default: the run name (it must be a substring of the run name, or the per-case tables come out empty;
   the script stops if it is not).
4. Submit from `postprocessing/` (one full node, ~150 GB RAM; runtime 0.5-5 h, so 8 h):
   `sbatch --nodes=1 --time=08:00:00 run_post_processing.sh --num-years N --num-zones Z --category C --output-dir OUT --run RUN_DIR`
   (add `--qos=high` only if asked for priority).
5. When the job ends, read `postprocessing/logs/<jobid>-*.out` (sacct can say COMPLETED when Julia failed), then run
   `python test/postprocessing_plotting/check_postprocessing_outputs.py OUT <run name> --num-years N --num-zones Z --category C`
   with the anaconda Python, and report the result.
