# Post-process an EMIS run

Arguments: `$ARGUMENTS` = `<run results dir> <num years> [num zones (default 8)] [output dir] [category]`.

Read the `emis-postprocessing` skill first. Then:

1. Check the run: `<run results dir>` must contain `simulation_data_year_<num years>.h5`. If the run is still going,
   say which years exist and use only finished years.
2. Output dir default: `/projects/gmlcmarkets/Phase2_EMIS_Analysis/GS_AAYAD/Output_processing/<run name>_<N>yr`. If
   `<output dir>/<run name>` already exists the script skips the run; ask before moving or deleting it.
3. Category default: the run name (it must be a substring of the run name, or the per-case tables come out empty;
   the script stops if it is not).
4. Use the analysis folder `Phase2_EMIS_Analysis/GS_AAYAD/HPC_Analysis_Runs/postprocessing/` (or another folder with
   copies of `postprocessing/templates/` and `plotting/templates/`): add the run to `pp_cases.csv` (`run_dir`,
   `num_years`, `category`) and check `pp_settings.yaml` `output_dir`. Run `./submit_workflow.py postprocess --dry-run`,
   show the user the jobs, then submit without `--dry-run` (or `all` if they also want plots; then update
   `plot_cases.csv`/`plot_settings.yaml` too).
5. When the job ends, read `torc_output/<workflow name>/job_stdio/` (Slurm can say COMPLETED when Julia failed), then run
   `python test/postprocessing_plotting/check_postprocessing_outputs.py OUT <run name> --num-years N --num-zones Z --category C`
   with the anaconda Python, and report the result.
