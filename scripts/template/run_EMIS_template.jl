using Xpress
using HiGHS
using Gurobi
using JuMP
using EMISAgentSimulation
using Dates
using Distributed
using Logging
using JLD2
using TimerOutputs

const EAS = EMISAgentSimulation
const PROJECT_ROOT = raw"{{PROJECT_ROOT}}"
const BASE_DIR = raw"{{BASE_DIR}}"
const TEST_SYSTEM_DIR = raw"{{TEST_SYSTEM_DIR}}"
const RUNS_DIR = raw"{{RUNS_DIR}}"
const SCRATCH_DIR = raw"{{SCRATCH_DIR}}"
const OUTAGE_FILEPATH = raw"{{OUTAGE_FILEPATH}}"
const SYSTEM_FILEPATH = raw"{{SYSTEM_FILEPATH}}"
const CASE_NAME = "{{CASE_NAME}}"

run_checkpoint = "--run_checkpoint" in ARGS
checkpoint_index = findfirst(==( "--run_checkpoint"), ARGS)
run_name_index = findfirst(==( "--run_name"), ARGS)
run_name = run_name_index === nothing ?
    "$(CASE_NAME)_$(Dates.format(Dates.now(), "yyyymmdd_HHMM"))" :
    ARGS[run_name_index + 1]
@info "Run name: $(run_name)"
run_checkpoint && checkpoint_index == length(ARGS) &&
    error("Missing simulation year after --run_checkpoint")
hpc = "--hpc" in ARGS
pras_threads_index = findfirst(==( "--pras-threads"), ARGS)
pras_threads = pras_threads_index === nothing ? 16 :
    parse(Int, ARGS[pras_threads_index + 1])
solver_index = findfirst(==("--solver"), ARGS)
solver_name = solver_index === nothing ? "HiGHS" : ARGS[solver_index + 1]

simulation_settings = Dict(
    String(row["SETTING"]) => String(row["VALUE"])
    for row in eachrow(EAS.read_data(joinpath(@__DIR__, "simulation_settings.csv")))
)
markets_included = Dict(
    Symbol(row["MARKET"]) => row["INCLUDED"]
    for row in eachrow(EAS.read_data(joinpath(@__DIR__, "markets_included.csv")))
)
vre_reserves_bool = EAS.parsebool(simulation_settings["vre_reserves"])

run_dir = joinpath(RUNS_DIR, CASE_NAME)
result_path = joinpath(run_dir, "Results", run_name)
system_timeseries_data_dir = joinpath(TEST_SYSTEM_DIR, "RTS_Data", "timeseries_data_files")
timeseries_data_dir = joinpath(result_path, "timeseries_data_files")
mkpath(result_path)
cd(run_dir)
ENV["SIIP_TIME_SERIES_DIRECTORY"] = SCRATCH_DIR
active_project = Base.active_project()
isnothing(active_project) && error("Run this script with the EMIS package project activated")
emis_project_dir = dirname(active_project)

if !run_checkpoint
    vre_reserves_bool || error("Project-init run template currently supports vre_reserves=true cases")
    @info "Copying time series data from $(system_timeseries_data_dir) to $(timeseries_data_dir)"
    @info "This should be called only on first run, Checkpoints will use existing timeseries data"
    mkdir(timeseries_data_dir)
    cp(system_timeseries_data_dir, timeseries_data_dir; force=true)
end

const optimizer = if solver_name == "HiGHS"
    JuMP.optimizer_with_attributes(
        HiGHS.Optimizer,
        "mip_rel_gap" => 1e-2,
        "time_limit" => 7200.0,
        "threads" => 8,
        "presolve" => "on",
        "output_flag" => false,
    )
elseif solver_name == "Gurobi"
    # Each process builds its solvers from its own GRB_ENV (defined in the @everywhere block below),
    # so a worker holds one Gurobi license session instead of one per solve.
    JuMP.optimizer_with_attributes(
        () -> Main.grb_optimizer(),
        "MIPGap" => 1e-2,
        "TimeLimit" => 7200.0,
        "Threads" => 8,
        "Presolve" => 1,
        "OutputFlag" => 0,
    )
# Xpress is disabled by default. To re-enable: uncomment `using Xpress` above (both the
# top-level import and the one in the @everywhere block below), then uncomment this branch.
elseif solver_name == "Xpress"
    JuMP.optimizer_with_attributes(
        Xpress.Optimizer,
        "MIPRELSTOP" => 1e-2,
        "BARGAPSTOP" => 1e-4,
        "BARDUALSTOP" => 1e-4,
        "BARPRIMALSTOP" => 1e-4,
        "MATRIXTOL" => 1e-8,
        "BARORDER" => 1,
        "CHOLESKYTOL" => 1e-20,
        "CHOLESKYALG" => 1,
        "BARTHREADS" => 8,
        "SCALING" => 2,
        "BARSTEPSTOP" => 1e-10,
        "OUTPUTLOG" => 0,
        "PRESOLVE" => 1,
        "MAXTIME" => 7200,
        "NUMERICALEMPHASIS" => 1,
    )
else
    error("Unsupported --solver \"$(solver_name)\"; supported solvers: HiGHS, Gurobi (Xpress currently disabled)")
end

current_siip_sim = Any[1]
siip_system = Any[]
completed_sim_years = [
    parse(Int, match.captures[1])
    for filename in readdir(result_path)
    for match in [match(r"simulation_data_year_(\d+)\.h5", filename)]
    if !isnothing(match)
]
last_year = isempty(completed_sim_years) ? 0 : maximum(completed_sim_years)

if run_checkpoint
    last_year = parse(Int, ARGS[checkpoint_index + 1])
end

simulation = nothing
if run_checkpoint && last_year > 0
    @info "Restoring simulation checkpoint from year $(last_year)"
    simulation = EAS.load_simulation(result_path, last_year)
    case = EAS.get_case(simulation)
    EAS.set_solver!(case, optimizer)
    EAS.load_sienna_systems!(simulation, result_path, last_year, simulation_settings, SCRATCH_DIR)
    current_year = last_year + 1
else
    case = EAS.CaseDefinition(
        CASE_NAME,
        BASE_DIR,
        TEST_SYSTEM_DIR,
        SCRATCH_DIR,
        OUTAGE_FILEPATH,
        simulation_settings["time_series_data_dir"],
        markets_included,
        optimizer;
        simulation_settings=simulation_settings,
    )
    simulation = EAS.create_agent_simulation(case; results_dir=result_path)
    current_year = 1
end

EAS.create_parallel_workers(case, hpc)
pras_worker = EAS.create_pras_worker(hpc; n_threads=pras_threads)

@everywhere begin
    using Pkg
    Pkg.activate($emis_project_dir)
    using Xpress  # disabled by default; see the commented optimizer branch above to re-enable
    using HiGHS
    using Gurobi
    using EMISAgentSimulation
    const EAS = EMISAgentSimulation
    using Logging
    using Dates
    using JLD2
    using TimerOutputs
    global_logger(ConsoleLogger(stderr, Logging.Info))

    # One Gurobi environment per process, reused by every solve (see the Gurobi optimizer branch above).
    const GRB_ENV = $solver_name == "Gurobi" ? Gurobi.Env() : nothing
    grb_optimizer() = Gurobi.Optimizer(GRB_ENV)
end

@everywhere [pras_worker] ENV["SIIP_TIME_SERIES_DIRECTORY"] = $SCRATCH_DIR

EAS.run_agent_simulation(simulation, current_siip_sim, siip_system, current_year)