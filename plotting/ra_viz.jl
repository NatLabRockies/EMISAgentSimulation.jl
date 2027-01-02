# EMIS plotting: PRAS shortfall heat maps (port of EMISPlotting/ra_viz.py); same arguments as viz.jl.
include(joinpath(@__DIR__, "src", "EMISPlots.jl"))
EMISPlots.run_ra_viz(ARGS)
