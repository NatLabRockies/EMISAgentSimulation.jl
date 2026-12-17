# EMIS plotting: all figures and df_*.csv data tables (port of EMISPlotting/viz.py). Usually called by
# templates/run_plotting.sh; directly:
#   julia +1.12 --project=<repo>/plotting <repo>/plotting/viz.jl --config settings.yaml [flags]
# Flags: see README.md (or --help).
include(joinpath(@__DIR__, "src", "EMISPlots.jl"))
EMISPlots.run_viz(ARGS)
