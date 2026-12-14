# EMIS plotting (Julia port of the former Python plotting: viz.py, viz_utils.py, viz_config.py, ra_viz.py).
# Reads the post-processing output folder (CSV workbooks; the ORDC figures also read the raw run outputs); writes the same figures (PNG/PDF via CairoMakie) and
# the same df_*.csv data tables as the Python. See README.md.
module EMISPlots

using CSV
using DataFrames
using Dates
using CairoMakie
using YAML
using HDF5
using Statistics

# the repo's CSV-workbook module (postprocessing); only its CSV row reader is used here
include(joinpath(@__DIR__, "..", "..", "postprocessing", "src", "utils", "csv_workbook.jl"))
using .CSVWorkbook: CSVWorkbook

include("config.jl")
include("io.jl")
include("frames.jl")
include("plots.jl")
include("helpers.jl")
include("price_generation.jl")
include("npv.jl")
include("cashflows.jl")
include("system_cost.jl")
include("capacity.jl")
include("generation.jl")
include("resource_adequacy.jl")
include("ordc_data.jl")
include("ordc.jl")
include("driver.jl")

end # module
