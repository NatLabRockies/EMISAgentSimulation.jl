# Imports
# using Pkg
# Pkg.activate(".")
# Pkg.instantiate()
using Revise
using EMISAgentSimulation
EIS = EMISAgentSimulation
using AxisArrays
using CSV
using DataFrames
using FileIO
using InteractiveUtils
using PowerSystems
using PowerSimulations
const PSY = PowerSystems
const PSI = PowerSimulations
using Random
using UUIDs
using StatsBase
using Statistics
using TimeSeries
const TS = TimeSeries
# No Excel output: the XLSX calls below are served by a CSV writer with the same API (see utils/csv_workbook.jl)
include("utils/csv_workbook.jl")
const XLSX = CSVWorkbook
using AxisArrays
using TimerOutputs
TO = TimerOutput()
using PRAS
using HDF5
using DelimitedFiles
using PooledArrays
using Dates

# using PlotlyJS
# using Blink
# using Plots
# using Plots.PlotMeasures

include("definitions.jl")
include("utils/input_parsing.jl")
include("utils/cost_and_revenue_results.jl")
include("utils/capacitiy_results.jl")
include("utils/xlsx_processing_utils.jl")
include("utils/realized_profit_recalibration.jl")
include("utils/pras_results_parsing.jl")
include("utils/net_load_parsing.jl")
#-------------------------------------------------------------------
# Select run options (defaults; the command-line flags below override them)
#-------------------------------------------------------------------
default_scenario = "scenario_1"
categoryvector = ["High_RPS"]
# Number of years for which simulation ran for each scenario. Default is 15 years.
num_years = 15
# Number of zones in the system (8 = ERCOT; RTS-GMLC has 3). `num_zones` is a const in definitions.jl.
n_zones = num_zones   # 8 (ERCOT), from definitions.jl; --num-zones overrides

# Base directory containing simulation artifacts
base_dir = "/projects/gmlcmarkets/Phase2_EMIS_Analysis/GS_AAYAD"
work_dir = "/projects/gmlcmarkets/Phase2_EMIS_Analysis/GS_AAYAD/HPC_Analysis_Runs"

# data_dir = "/projects/gmlcmarkets/Phase2_EMIS_Analysis/GS_AAYAD/HPC_Analysis_Runs/20250310_no_sdes_High_RECT_Static_ORDC_RA_Cap_wo_md_storff_High_RPS/"
output_dir = "/projects/gmlcmarkets/Phase2_EMIS_Analysis/GS_AAYAD/Output_processing/"
results_folder = "Results"


# case folders which contain the scenarios
cases = [
        "20250310_no_sdes_High_RECT_Static_ORDC_RA_Cap_wo_md_storff_High_RPS_20260705_1305", 
         "20250310_no_sdes_High_RECT_Static_ORDC_RA_Cap_wo_md_storff_High_RPS_20260709_1632",
         "20260712_curved_ORDC_High_RPS_20260712_1604"
         ]

#-------------------------------------------------------------------
# Command-line flags. With no arguments, the settings above are used unchanged.
#   --run DIR          a run's results folder (the one holding simulation_data_year_N.h5, i.e. .../Results/<run name>).
#                      Repeat once per run; replaces `cases`.
#   --case-data DIR    the case config folder of that run (markets_data, reserve penalties). Repeat in --run order.
#                      Default: base_dir/name stored in the run's simulation_data_year_1.h5 (EMIS get_data_dir).
#   --num-years N      years to process (default above: 15)
#   --num-zones N      zones in the system (default above: 8, ERCOT; RTS-GMLC has 3)
#   --output-dir DIR   gets one subfolder per run plus the combined workbook (default: output_dir/Results)
#   --scenario NAME    load/weather scenario to process (default: scenario_1)
#   --category NAME    category label used in the stacked outputs (default: High_RPS)
# Example (from the package root):
#   julia --project=. src/emis_post_processing.jl --num-years 6 --num-zones 3 --output-dir /path/to/out \
#       --run /kfs3/scratch/.../Results/no_ordc_rts_6yr_19834715 --run /kfs3/scratch/.../Results/step_ordc_rts_6yr_19834716
#-------------------------------------------------------------------
function parse_cli(args)
    known = ("run", "case-data", "num-years", "num-zones", "output-dir", "scenario", "category")
    opts = Dict{String, Vector{String}}()
    i = 1
    while i <= length(args)
        (startswith(args[i], "--") && i < length(args)) || error("Expected `--flag value` pairs, got: $(join(args[i:end], " "))")
        flag = args[i][3:end]
        flag in known || error("Unknown option --$flag. Known: $(join("--" .* collect(known), ", "))")
        push!(get!(opts, flag, String[]), args[i + 1])
        i += 2
    end
    for k in ("num-years", "num-zones", "output-dir", "scenario", "category")
        length(get(opts, k, String[])) <= 1 || error("--$k given more than once")
    end
    haskey(opts, "case-data") && !haskey(opts, "run") && error("--case-data needs --run")
    return opts
end
cli = parse_cli(ARGS)
haskey(cli, "num-years") && (num_years = parse(Int, only(cli["num-years"])))
haskey(cli, "num-zones") && (n_zones = parse(Int, only(cli["num-zones"])))
haskey(cli, "scenario") && (default_scenario = only(cli["scenario"]))
haskey(cli, "category") && (categoryvector = [only(cli["category"])])

# Base directory for the outputs of post processing. A subfolder is created for each scenario.
output_base_dir = haskey(cli, "output-dir") ? abspath(only(cli["output-dir"])) : joinpath(output_dir, results_folder)
if !isdir(output_base_dir)
    mkpath(output_base_dir)
end

# One entry per run: (scenario_name = run folder name, its parent Results folder, its case config folder)
if haskey(cli, "run")
    run_dirs = [String(rstrip(normpath(abspath(d)), '/')) for d in cli["run"]]
    case_dirs = get(cli, "case-data", String[])
    isempty(case_dirs) || length(case_dirs) == length(run_dirs) ||
        error("Give --case-data once per --run ($(length(run_dirs)) runs, $(length(case_dirs)) --case-data), or not at all")
    runs = map(enumerate(run_dirs)) do (i, d)
        isdir(d) || error("Run folder not found: $d")
        isfile(joinpath(d, "simulation_data_year_$(num_years).h5")) ||
            error("$d has no simulation_data_year_$(num_years).h5: wrong --num-years or the run did not finish")
        cdir = isempty(case_dirs) ?
            h5open(f -> joinpath(read(f["case/base_dir"]), read(f["case/name"])), joinpath(d, "simulation_data_year_1.h5")) :
            abspath(case_dirs[i])
        isdir(cdir) || error("Case config folder not found for $d: $cdir (pass --case-data)")
        (basename(d), dirname(d), cdir)
    end
    # The per-case tables (capacity, generation, costs, revenues, NPV, cashflows) only get a row for a run whose name
    # contains a category (`occursin(cat, scenario)` in input_parsing.jl); otherwise they are written with a header only.
    for (name, _, _) in runs
        any(cat -> occursin(cat, name), categoryvector) ||
            error("Run name $name contains no category $(categoryvector): the cost/revenue/NPV tables would be empty. " *
                  "Pass --category with a part of the run name, e.g. --category $name")
    end
else
    # Raw simulation output and static case config (markets_data, reserve penalties, etc.) both
    # live under a per-case-family directory, keyed by the scenario name without the run timestamp
    # suffix that Results/ subfolders carry.
    runs = map(cases) do scenario_name
        case_family = replace(scenario_name, r"_\d{8}_\d{4}$" => "")
        (scenario_name, joinpath(work_dir, case_family, results_folder), joinpath(base_dir, "EMIS_RTS_Analysis_GS", case_family))
    end
end
@info "Post-processing $(length(runs)) run(s): $(num_years) years, $(n_zones) zones, $(default_scenario), output $(output_base_dir)"

# Progress line after each stage: elapsed time since the run started, peak and live memory (to the job log)
function log_stage(stage::AbstractString, t0::Float64)
    @info "done: $stage" elapsed_min = round((time() - t0) / 60; digits = 1) peak_rss_GB = round(Sys.maxrss() / 2^30; digits = 1) live_heap_GB = round(Base.gc_live_bytes() / 2^30; digits = 1)
    flush(stderr)
end

#-------------------------------------------------------------------
# Begin post processing
#-------------------------------------------------------------------
for (i, (scenario_name, scenario_results_dir, case_config_dir)) in enumerate(runs)

    @info "Processing scenario $i of $(length(runs)): $scenario_name"
    @info "Case config dir: $case_config_dir"

    @info "Results dir: $scenario_results_dir"
    output_dir = joinpath(output_base_dir, scenario_name)
    if isdir(output_dir)
       @info "Output dir exists; skipping: $scenario_name"
       continue
    end
    @info "Processing scenario: $scenario_name"

    reset_timer!(TO)
    t_run = time()
    # Load the run's simulation (year 1 and the last year) and its realized market data once; prepare_output,
    # extra_process and parse_net_load share them (each used to load them itself: 5 simulation loads, 9 market-data loads)
    run_path = joinpath(scenario_results_dir, scenario_name)
    sample_sim = @timeit TO "load_simulation" EIS.load_simulation(run_path, 1)
    sim = @timeit TO "load_simulation" EIS.load_simulation(run_path, num_years)
    market_data = load_realized_market_data_dict(scenario_results_dir, scenario_name, num_years)
    log_stage("load simulation and market data", t_run)
    Results = @timeit TO "prepare_output" prepare_output(default_scenario,
                             scenario_name,
                             work_dir,
                             scenario_results_dir,
                             categoryvector,
                             RESOURCE_TYPES,
                             num_years;
                            case_data_dir = case_config_dir,
                            preloaded_simulation = sim,
                            preloaded_sample_simulation = sample_sim,
                            preloaded_market_data = market_data,
                            )
    log_stage("prepare_output", t_run)

    @timeit TO "write_output" write_output(output_dir, categoryvector, RESOURCE_TYPES, Results)
    log_stage("write_output", t_run)
    @timeit TO "extra_process" extra_process(default_scenario, scenario_results_dir, scenario_name, output_dir, RESOURCE_TYPES, num_years; num_zones = n_zones,
                                           preloaded_simulation = sim, preloaded_sample_simulation = sample_sim,
                                           preloaded_market_data = market_data)
    market_data = nothing   # free the market data (the simulation is still needed by parse_net_load)
    GC.gc()
    log_stage("extra_process", t_run)

    ##TODO: check lost_load_times is an empty df?

    @timeit TO "combined lost load" begin
        lost_load_timestamps = DataFrame(CSV.File(joinpath(output_dir, "lost_load_times.csv")))
        prepare_combined_lost_load_results(lost_load_timestamps, scenario_name, scenario_results_dir, output_dir, num_years)
    end
    log_stage("combined lost load", t_run)
    timeseries_data_dir = joinpath(scenario_results_dir, scenario_name, "timeseries_data_files")
    @timeit TO "parse_net_load" parse_net_load(work_dir, scenario_results_dir, output_dir, scenario_name, default_scenario, num_years, timeseries_data_dir;
                                             preloaded_simulation = sim)
    sim = sample_sim = nothing
    GC.gc()
    log_stage("parse_net_load", t_run)

    # Timing of this run by stage (nested sections are the @timeit blocks in utils/); printed to the job log only
    print_timer(stdout, TO; sortby = :firstexec)
    println()
    println("-----------------------------------------")
end
