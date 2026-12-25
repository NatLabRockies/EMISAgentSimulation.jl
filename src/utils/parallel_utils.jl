"""
This function creates parallel workers for making price predictions.

Keyword `n_threads` configures each spawned worker process with Julia threads.
The default keeps the historical behavior of a single-threaded worker pool.
"""
function create_parallel_workers(case::CaseDefinition, hpc::Bool; n_threads::Int = 1)
    data_dir = get_data_dir(case)
    dir_name = joinpath(data_dir, "investors")
    investor_names = readdir(dir_name)

    investor_scenarios = AxisArrays.AxisArray(zeros(length(investor_names)), investor_names)

    for investor in investor_names
        investor_dir = joinpath(dir_name, investor)
        forecast_type = get_forecast_type(case)

        if forecast_type == "perfect"
            num_scenarios = 1
        elseif forecast_type == "imperfect"
            if get_uncertainty(case)
                file_name = joinpath(investor_dir, "markets_data", "scenario_data.csv")
                @assert isfile(file_name)
                scenario_df = read_data(file_name)
                num_scenarios = DataFrames.nrow(scenario_df)
            else
                num_scenarios = 1
            end
        end

        investor_scenarios[investor] = num_scenarios
    end

    parallelize_investors = get_parallel_investors(case)
    parallelize_scenarios = get_parallel_scenarios(case)

    if parallelize_investors
        if parallelize_scenarios
            num_workers_required = sum(investor_scenarios)
        else
            num_workers_required = length(investor_scenarios)
        end
    else
        if parallelize_scenarios
            num_workers_required = maximum(investor_scenarios)
        else
            num_workers_required = 0
        end
    end

    if num_workers_required > 0
        if hpc
            nodes = split(ENV["SLURM_NODELIST"], ",")
            num_procs = min(Int(ceil(num_workers_required / length(nodes))), 4)
            node_pairs = [(n, num_procs) for n in nodes]
            Distributed.addprocs(node_pairs; exeflags = "--threads=$(n_threads)")
        else
            num_workers = min(Int(num_workers_required), 4)
            Distributed.addprocs(
                num_workers;
                lazy = false,
                exeflags = "--threads=$(n_threads)",
            )
        end
    end

    return
end

"""
Create a dedicated worker for PRAS Monte Carlo with full CPU threading.
Sets PRAS_WORKER[] so calculate_RA_metrics dispatches to it automatically.
"""
function create_pras_worker(hpc::Bool; n_threads::Int = 16)
    if hpc
        node = first(split(ENV["SLURM_NODELIST"], ","))
        workers = Distributed.addprocs([(node, 1)]; exeflags = "--threads=$(n_threads)")
    else
        workers = Distributed.addprocs(1; lazy = false, exeflags = "--threads=$(n_threads)")
    end
    PRAS_WORKER[] = first(workers)
    return PRAS_WORKER[]
end

"""
This function runs price prediction if investors are parallelized but scenarios are sequential.
"""
function parallelize_only_investors(investor::Investor,
    sys_data_dir::String,
    expected_portfolio::Vector{<: Project{<: BuildPhase}},
    rps_target::String,
    reserve_penalty::String,
    resource_adequacy::Dict{String, ResourceAdequacy},
    irm_scalar::Float64,
    seasonal_capacity_market::Bool,
    capacity_value_split::String,
    zones::Vector{String},
    lines::Vector{ZonalLine},
    peak_load::Dict{String, Dict{Int64, Float64}},
    average_capital_cost_multiplier::Float64,
    iteration_year::Int64,
    yearly_horizon::Int64,
    solver::JuMP.MOI.OptimizerWithAttributes,
    sys_results_dir::String,
    investor_name::String,
    timeseries_data_dir::String)
    investor_name,
    investor_dir,
    market_names,
    carbon_tax,
    reserve_products,
    ordc_products,
    rep_period_interval,
    rep_hour_weight,
    avg_block_size,
    fixed_block_size,
    chron_weights,
    scenarios = gather_prediction_parameters(investor, sys_data_dir, iteration_year)

    for scenario in scenarios
        create_expected_marketdata(investor_dir,
            sys_data_dir,
            market_names,
            carbon_tax,
            reserve_products,
            ordc_products,
            rps_target,
            reserve_penalty,
            resource_adequacy,
            irm_scalar,
            seasonal_capacity_market,
            capacity_value_split,
            expected_portfolio,
            zones,
            lines,
            peak_load,
            rep_period_interval,
            rep_hour_weight,
            avg_block_size,
            fixed_block_size,
            chron_weights,
            average_capital_cost_multiplier,
            scenario,
            iteration_year,
            yearly_horizon,
            solver,
            sys_results_dir,
            investor_name,
            timeseries_data_dir)
    end

    return
end

"""
This function runs the construct_ordc function in parallel for different scenarios.
"""
function parallelize_ordc_construction(args)
    scenario, sys_UC, data_dir, investors, representative_periods, rep_period_interval,
    case, iteration_year, rolling_horizon, simulation_years,
    time_series_data_dir = args
    for sim_year in
        collect(iteration_year:min(iteration_year + rolling_horizon - 1, simulation_years))
        construct_ordc(
            sys_UC,
            data_dir,
            scenario,
            sim_year, investors,
            0,
            representative_periods[scenario][sim_year], rep_period_interval,
            get_ordc_curved(case), get_ordc_unavailability_method(case),
            get_reserve_penalty(case),
            time_series_data_dir)
    end
end

"""
This function runs the update_delta_irm! function in parallel for different scenarios.
"""
function parallelize_update_delta_irm!(args)
    scenario,
    sys_PRAS,
    active_projects,
    capacity_forward_years,
    resource_adequacy,
    peak_load,
    static_capacity_bool,
    iteration_year,
    simulation_years,
    data_dir,
    rt_resolution,
    results_dir,
    outage_dir = args
    resource_adequacy = update_delta_irm!(
        sys_PRAS[scenario],
        active_projects,
        capacity_forward_years,
        resource_adequacy[scenario],
        peak_load[scenario][min(
            iteration_year + capacity_forward_years - 1,
            simulation_years,
        )],
        static_capacity_bool,
        scenario,
        iteration_year,
        data_dir,
        rt_resolution,
        results_dir,
        outage_dir,
        simulation_years,
    )
    return (scenario, resource_adequacy)
end

"""
This function creates repeated arguments for parallel runs
"""
function repeat_arguments(num_scenarios::Int, args...)
    repeated_args = []
    for arg in args
        push!(repeated_args, fill(arg, num_scenarios))
    end
    return repeated_args
end

"""
Returns the path to the PRAS PSY.System JSON file for a given scenario.
"""
function _pras_sys_path(case::CaseDefinition, scenario::String)
    return joinpath(
        get_sys_dir(case), "constructed_systems", scenario, "sim_year_1",
        "PRAS_sys_EMIS_$(get_ed_horizon(case))hor_$(get_ed_interval(case))int_$(get_md_horizon(case))mdhor_$(get_md_interval(case))mdint.json",
    )
end

"""
This function runs the update_simulation_derating_data! function in parallel for different scenarios.
"""
function parallelize_update_derating_data(args)
    scenario,
    simulation,
    iteration_year,
    methodology,
    ra_metric,
    marginal_cc,
    timeseries_data_dir,
    pras_sys_path = args
    # PSY.System holds a process-local SQLite handle that becomes a stale pointer
    # after cross-process serialization. Reload from file to get a valid handle.
    simulation.system_PRAS[scenario] = PSY.System(
        pras_sys_path;
        time_series_directory = get_scratch_dir(get_case(simulation)),
        runchecks = false,
    )
    update_simulation_derating_data!(
        simulation,
        scenario,
        iteration_year,
        timeseries_data_dir;
        methodology = methodology,
        ra_metric = ra_metric,
        marginal_cc = marginal_cc,
    )
    return
end
