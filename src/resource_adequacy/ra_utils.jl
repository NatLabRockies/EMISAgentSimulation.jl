function add_outage_info!(
    PSY_gen::T,
    tech::Union{ThermalTech, RenewableTech, HydroTech, BatteryTech},
) where {T <: Union{PSY.Generator, PSY.Storage}}
    (λ, μ) = outage_to_rate((get_FOR(tech), get_MTTR(tech)))
    ext = PSY.get_ext(PSY_gen)
    ext["outage_probability"] = λ
    ext["recovery_probability"] = μ

    return
end

function get_generators(generator_type::String, projects)
    return sort!(
        filter(
            project -> occursin(generator_type, string(PSY.get_prime_mover_type(project))),
            projects,
        );
        by = x -> get_device_size(x),
    )
end

function get_availability_df(
    timeseries_data_dir::String,
    scenario::String,
    simulation_years::Int64,
    availability_type::String,
)
    availability_df = DataFrames.DataFrame()
    for sim_year in 1:simulation_years
        availability_df = vcat(
            availability_df,
            read_data(
                joinpath(
                    timeseries_data_dir,
                    scenario,
                    "sim_year_$(sim_year)",
                    "Availability",
                    "$(availability_type)_availability.csv",
                ),
            ),
        )
    end
    return availability_df
end

function slice_year(df::DataFrames.DataFrame, year::Int, simulation_years::Int)
    rows_per_year = DataFrames.nrow(df) ÷ simulation_years
    return df[((year - 1) * rows_per_year + 1):(year * rows_per_year), :]
end

function calculate_RA_metrics(sys::PSY.System,
    exportoutage::Bool,
    base_dir::String,
    outage_dir::String,
    iteration_year::Int64;
    samples::Int64 = PRAS_N_SAMPLES,
    seed::Int64 = 42,
    simulation_years::Int64 = 15,
    overwrite_outage_with_ext::Bool = false)
    system_period_of_interest = range(1; length = DEFAULT_HOURS_PER_YEAR * simulation_years)
    # correlated_outage_csv_location = joinpath(outage_dir, "ThermalFOR_scenario_1_new.csv")

    @info "Calculating RA metrics for iteration year: $(iteration_year) with system_period_of_interest: $(system_period_of_interest)"

    # Build PRAS.SystemModel on the main process (needs PSY.System's live SQLite connection).
    # PRAS.SystemModel is plain arrays — safe to serialize and send to a remote worker.
    # generate_pras_system is in SiennaPRASInterface (SPI), not in PRASCore (PRAS).
    if overwrite_outage_with_ext
        @timeit EMIS_TIMER "attach_outage_data" attach_outage_data_from_ext!(sys)
    end
    pras_system =
        @timeit EMIS_TIMER "generate_pras_system" SPI.generate_pras_system(sys, PSY.Area)

    resultspec = Dict{String, Any}("shortfall" => PRAS.Shortfall())
    if exportoutage == true
        resultspec["gens_avail"] = PRAS.GeneratorAvailability()
    end

    ra_metrics = Dict{String, Float64}()
    @info "Running PRAS.assess ($(samples) samples, seed=$(seed))..."
    if !isnothing(PRAS_WORKER[])
        t_pras = @elapsed @timeit EMIS_TIMER "PRAS.assess (remote)" results_tuple =
            Distributed.remotecall_fetch(
                PRAS_WORKER[], pras_system, samples, seed,
            ) do pras_system, samples, seed
                PRAS.assess(pras_system,
                    PRAS.SequentialMonteCarlo(samples = samples, seed = seed),
                    values(resultspec)...)
            end
    else
        t_pras = @elapsed @timeit EMIS_TIMER "PRAS.assess (local)" results_tuple =
            PRAS.assess(pras_system,
                PRAS.SequentialMonteCarlo(samples = samples, seed = seed),
                values(resultspec)...)
    end

    results = Dict{String, Any}(zip(keys(resultspec), results_tuple))
    shortfall = results["shortfall"]
    eue_overall = PRAS.EUE(shortfall)
    lole_overall = PRAS.LOLE(shortfall)
    neue_overall = PRAS.NEUE(shortfall)

    ra_metrics["LOLE"] = val(lole_overall) / simulation_years
    ra_metrics["NEUE"] = val(neue_overall)
    @info "Finished PRAS simulation (elapsed: $(round(t_pras; digits=2))s)"
    @info "LOLE: $(ra_metrics["LOLE"])"
    @info "NEUE: $(ra_metrics["NEUE"])"

    if exportoutage
        gens_avail = results["gens_avail"]
        @info "Export outage profile from PRAS simulation... "
        scenarionum = 1
        df_outage = DataFrames.DataFrame()
        for (j, asset_name) in enumerate(gens_avail.generators)
            df_outage[!, asset_name] = Int.(gens_avail.available[j, :, scenarionum])
        end
        outage_csv_location=joinpath(base_dir, "GeneratorOutage")
        CSV.write(
            joinpath(outage_csv_location, "1/Generator_year$(iteration_year+1).csv"),
            df_outage;
            writeheader = true,
        )
    end

    PSY.set_units_base_system!(sys, PSY.IS.UnitSystem.DEVICE_BASE)
    return ra_metrics, shortfall
end

"""
This function does nothing if Device is not of RenewableGen type.
"""
function add_capacity_market_device_forecast!(sys_PRAS::PSY.System,
    device_PRAS::D,
    availability_raw::Vector{Float64},
    rt_resolution::Int64) where {D <: Union{PSY.ThermalGen, PSY.HydroGen, PSY.Storage}}
    return
end

"""
This function adds forecast timeseries to the future capacity market system if Device is of RenewableGen type.
"""
function add_capacity_market_device_forecast!(sys_PRAS::PSY.System,
    device_PRAS::D,
    availability_raw::Vector{Float64},
    rt_resolution::Int64) where {D <: PSY.RenewableGen}

    ######### Adding to PRAS System##########
    # time_stamps = TS.timestamp(PSY.get_data(PSY.get_time_series(
    #                                                 PSY.SingleTimeSeries,
    #                                                 first(PSY.get_components(PSY.ElectricLoad, sys_PRAS)),
    #                                                 "max_active_power"
    #                                                 )))
    sys_interval = PSY.get_forecast_interval(sys_PRAS)
    sys_horizon = PSY.get_forecast_horizon(sys_PRAS)
    sys_horizon = Dates.Hour(sys_horizon).value
    forecast_count = PSY.get_forecast_window_count(sys_PRAS)
    sys_resolution = PSY.get_time_series_resolutions(sys_PRAS)[1]
    start_datetime = PSY.get_forecast_initial_timestamp(sys_PRAS)
    finish_datetime =
        start_datetime + Dates.Hour((
            forecast_count * sys_interval/sys_resolution +
            (sys_horizon - sys_interval/sys_resolution) - 1
        ))
    time_stamps = StepRange(start_datetime, Dates.Hour(1), finish_datetime)
    additional_timestep = length(time_stamps) - DEFAULT_HOURS_PER_YEAR

    append!(
        availability_raw,
        availability_raw[(length(availability_raw) - additional_timestep + 1):end],
    )
    data = Dict(
        time_stamps[i] => availability_raw[i:(i + sys_horizon - 1)] for i in
        1:Int(sys_interval / sys_resolution):(length(time_stamps) - sys_horizon + 1)
    )
    forecast = PSY.Deterministic("max_active_power", data, Dates.Minute(rt_resolution))
    PSY.add_time_series!(sys_PRAS, device_PRAS, forecast)
    return
end

function resolve_unique_component_name(existing_names, requested_name::String)
    name_set = Set(string.(existing_names))
    candidate = requested_name
    if !(candidate in name_set)
        return candidate
    end

    suffix = 1
    while true
        candidate = "$(requested_name)_$(suffix)"
        if !(candidate in name_set)
            return candidate
        end
        suffix += 1
    end
end

function add_capacity_market_project!(capacity_market_system::PSY.System,
    project::Project,
    simulation_dir::String,
    scenario::String,
    target_year::Int64,
    rt_resolution::Int64,
    simulation_years::Int64,
    timeseries_data_dir::String,
    availability_df_rt::DataFrame)

    # Must check against ALL stored components (including unavailable ones), since PSY
    # enforces name uniqueness on the full component store, not just available techs.
    current_names = get_all_tech_names(capacity_market_system)
    unique_name = resolve_unique_component_name(current_names, get_name(project))
    if unique_name != get_name(project)
        @warn "Duplicate component name detected for project $(get_name(project)); renaming to $(unique_name) before adding to capacity market system."
        set_name!(project, unique_name)
    end

    PSY_project = create_PSY_generator(project, capacity_market_system)
    PSY.add_component!(capacity_market_system, PSY_project)
    add_nominal_outage_to_component!(capacity_market_system, PSY_project)

    for product in get_products(project)
        add_device_services!(capacity_market_system, PSY_project, product)
    end

    type = get_type(get_tech(project))
    zone = get_zone(get_tech(project))
    project_name = "$(type)_$(zone)"

    availability_raw_rt = ones(size(availability_df_rt, 1))
    if in(get_name(project), names(availability_df_rt))
        availability_raw_rt = availability_df_rt[:, Symbol(get_name(project))]
    elseif in(project_name, names(availability_df_rt))
        availability_raw_rt = availability_df_rt[:, Symbol(project_name)]
    else
        @warn "No availability data found for $(project_name), using default availability of 1.0"
    end

    add_device_forecast_PRAS!(
        capacity_market_system,
        PSY_project,
        availability_raw_rt,
        rt_resolution,
        simulation_years,
    )
    return
end

"""
Reassigns an EMIS thermal project's bus and zone (ThermalTech is immutable, so its tech is rebuilt).
"""
function set_project_bus!(project::ThermalGenEMIS{<: BuildPhase}, bus::String, zone::String)
    tech = get_tech(project)
    project.tech = ThermalTech(
        tech.type,
        tech.fuel,
        tech.active_power_limits,
        tech.ramp_limits,
        tech.time_limits,
        tech.operation_cost,
        tech.fuel_cost,
        tech.heat_rate_curve,
        bus,
        zone,
        tech.FOR,
        tech.MTTR,
    )
    return
end

function create_capacity_mkt_system(initial_system::PSY.System,
    active_projects::Vector{Project},
    capacity_forward_years::Int64,
    scenario::String,
    iteration_year::Int64,
    simulation_dir::String,
    rt_resolution::Int64,
    simulation_years::Int64,
    timeseries_data_dir::String,
    availability_df_rt::DataFrame)
    @info "Creating Forward Capacity Market System"
    capacity_market_system = deepcopy(initial_system)

    capacity_market_year = iteration_year + capacity_forward_years - 1
    capacity_market_projects = Project[]
    option_leaftypes = leaftypes(Project{Option})
    non_option_projects =
        filter(project -> !in(typeof(project), option_leaftypes), active_projects)

    for project in non_option_projects
        end_life_year = get_end_life_year(project)
        construction_year = get_construction_year(project)

        if end_life_year >= capacity_market_year &&
           construction_year <= capacity_market_year
            push!(capacity_market_projects, project)
            if get_name(project) in get_all_tech_names(capacity_market_system)
                @warn "Skipping project $(get_name(project)) because it is already present in the capacity market system."
                continue
            end
            add_capacity_market_project!(capacity_market_system, project,
                simulation_dir, scenario,
                capacity_market_year, rt_resolution, simulation_years,
                timeseries_data_dir, availability_df_rt)
        end
    end

    for device in get_all_techs(capacity_market_system)
        if !(PSY.get_name(device) in get_name.(capacity_market_projects))
            PSY.remove_component!(capacity_market_system, device)
        end
    end

    return capacity_market_system
end

"""
    subset_pras_system(sys::PRAS.SystemModel{N,L,T,P,E}, cols::AbstractVector{Int}) where {N,L,T,P,E}

Rebuilds a `PRAS.SystemModel` restricted to a subset of timestep columns, implementing
the "divide" approach to seasonal PRAS accreditation.

A built `PRAS.SystemModel{N,...}` bakes its timestep count `N` into its type, so it
cannot be resliced in place. Instead, every time-indexed asset array (time is always
the 2nd dimension) is copied and column-subset by `cols`, non-time-indexed fields
(names/categories/region indices/interface-line indices) are passed through unchanged,
and a new synthetic contiguous timestamp range is constructed:

    N2 = length(cols)
    ts0 = first(sys.timestamps); dt = step(sys.timestamps)
    timestamps = ts0:dt:(ts0 + (N2 - 1) * dt)

The returned system's timestamps are therefore NOT the true calendar timestamps of
the selected hours; they are a synthetic contiguous stand-in of the same length,
purely so that `PRAS.SystemModel`'s internal `StepRange{ZonedDateTime,T}` invariant
(contiguous, uniform step) is satisfied. `PRAS.assess`/`SequentialMonteCarlo` only
uses `1:N2` integer timestep indexing internally and does not read calendar semantics
from `timestamps`, so this is safe for accreditation purposes.

SoC / outage-seam caveat (divide-approach limitation, accepted as-is): PRAS's
SequentialMonteCarlo simulation loops over integer timesteps `1:N2` with no
awareness of the calendar gaps between the (possibly non-contiguous) hours selected
by `cols`. This means:
  - Storage/generator-storage state of charge is only initialized to empty at
    timestep 1 of the subset, and then carries across every seam between the
    stitched-together blocks of hours in `cols` (e.g. the boundary between one
    simulation-year's last summer hour and the next simulation-year's first
    summer hour).
  - Generator/line/storage forced-outage Markov states persist across those same
    seams in the same way.
A multi-year seasonal subset therefore reads as one continuous stitched block
("all summers back-to-back"), not as independent blocks that each reset at the
start of the season. This is inherent to the divide approach and is accepted here,
not corrected.
"""
function subset_pras_system(
    sys::PRAS.SystemModel{N, L, T, P, E},
    cols::AbstractVector{Int},
) where {N, L, T, P, E}
    N2 = length(cols)

    ts0 = first(sys.timestamps)
    dt = step(sys.timestamps)
    timestamps = ts0:dt:(ts0 + (N2 - 1) * dt)

    regions = PRAS.Regions{N2, P}(
        sys.regions.names,
        copy(sys.regions.load[:, cols]),
    )

    interfaces = PRAS.Interfaces{N2, P}(
        sys.interfaces.regions_from,
        sys.interfaces.regions_to,
        copy(sys.interfaces.limit_forward[:, cols]),
        copy(sys.interfaces.limit_backward[:, cols]),
    )

    generators = PRAS.Generators{N2, L, T, P}(
        sys.generators.names,
        sys.generators.categories,
        copy(sys.generators.capacity[:, cols]),
        copy(sys.generators.λ[:, cols]),
        copy(sys.generators.μ[:, cols]),
    )

    storages = PRAS.Storages{N2, L, T, P, E}(
        sys.storages.names,
        sys.storages.categories,
        copy(sys.storages.charge_capacity[:, cols]),
        copy(sys.storages.discharge_capacity[:, cols]),
        copy(sys.storages.energy_capacity[:, cols]),
        copy(sys.storages.charge_efficiency[:, cols]),
        copy(sys.storages.discharge_efficiency[:, cols]),
        copy(sys.storages.carryover_efficiency[:, cols]),
        copy(sys.storages.λ[:, cols]),
        copy(sys.storages.μ[:, cols]),
    )

    generatorstorages = PRAS.GeneratorStorages{N2, L, T, P, E}(
        sys.generatorstorages.names,
        sys.generatorstorages.categories,
        copy(sys.generatorstorages.charge_capacity[:, cols]),
        copy(sys.generatorstorages.discharge_capacity[:, cols]),
        copy(sys.generatorstorages.energy_capacity[:, cols]),
        copy(sys.generatorstorages.charge_efficiency[:, cols]),
        copy(sys.generatorstorages.discharge_efficiency[:, cols]),
        copy(sys.generatorstorages.carryover_efficiency[:, cols]),
        copy(sys.generatorstorages.inflow[:, cols]),
        copy(sys.generatorstorages.gridwithdrawal_capacity[:, cols]),
        copy(sys.generatorstorages.gridinjection_capacity[:, cols]),
        copy(sys.generatorstorages.λ[:, cols]),
        copy(sys.generatorstorages.μ[:, cols]),
    )

    demandresponses = PRAS.DemandResponses{N2, L, T, P, E}(
        sys.demandresponses.names,
        sys.demandresponses.categories,
        copy(sys.demandresponses.borrow_capacity[:, cols]),
        copy(sys.demandresponses.payback_capacity[:, cols]),
        copy(sys.demandresponses.energy_capacity[:, cols]),
        copy(sys.demandresponses.borrowed_energy_interest[:, cols]),
        copy(sys.demandresponses.allowable_payback_period[:, cols]),
        copy(sys.demandresponses.λ[:, cols]),
        copy(sys.demandresponses.μ[:, cols]),
        copy(sys.demandresponses.borrow_efficiency[:, cols]),
        copy(sys.demandresponses.payback_efficiency[:, cols]),
    )

    lines = PRAS.Lines{N2, L, T, P}(
        sys.lines.names,
        sys.lines.categories,
        copy(sys.lines.forward_capacity[:, cols]),
        copy(sys.lines.backward_capacity[:, cols]),
        copy(sys.lines.λ[:, cols]),
        copy(sys.lines.μ[:, cols]),
    )

    return PRAS.SystemModel(
        regions, interfaces,
        generators, sys.region_gen_idxs,
        storages, sys.region_stor_idxs,
        generatorstorages, sys.region_genstor_idxs,
        demandresponses, sys.region_dr_idxs,
        lines, sys.interface_line_idxs,
        timestamps,
        copy(sys.attrs),
    )
end

function check_ra_conditions(
    ra_targets::Dict{String, Float64},
    ra_metrics::Dict{String, Float64},
)
    metrics = keys(ra_targets)

    adequacy_conditions = falses(length(metrics))
    scarcity_conditions = falses(length(metrics))
    for (idx, metric) in enumerate(metrics)
        if ra_metrics[metric] <= ra_targets[metric]
            adequacy_conditions[idx] = true
        else
            scarcity_conditions[idx] = true
        end
    end

    adequacy_conditions_met = prod(adequacy_conditions)
    scarcity_conditions_met = true
    if sum(scarcity_conditions) < 1
        scarcity_conditions_met = false
    end

    return adequacy_conditions_met, scarcity_conditions_met
end

function update_delta_irm!(initial_system::PSY.System,
    active_projects::Vector{Project},
    capacity_forward_years::Int64,
    resource_adequacy::ResourceAdequacy,
    forward_peak_load::Float64,
    static_capacity_market::Bool,
    scenario::String,
    iteration_year::Int64,
    simulation_dir::String,
    rt_resolution::Int64,
    results_dir::String,
    outage_dir::String,
    simulation_years::Int64)
    timeseries_data_dir = joinpath(results_dir, "timeseries_data_files")
    availability_df_rt =
        get_availability_df(timeseries_data_dir, scenario, simulation_years, "REAL_TIME")

    if !(static_capacity_market)
        capacity_market_year = iteration_year + capacity_forward_years - 1

        capacity_market_system = create_capacity_mkt_system(initial_system,
            active_projects,
            capacity_forward_years,
            scenario,
            iteration_year,
            simulation_dir,
            rt_resolution,
            simulation_years,
            timeseries_data_dir,
            availability_df_rt)

        ra_targets = get_targets(resource_adequacy)
        delta_irm = 0.0
        all_capacity_market_projects = get_all_techs(capacity_market_system)
        removeable_projects = PSY.Generator[]
        system_config = load_system_config(simulation_dir)

        CT_generators = get_generators("CT", all_capacity_market_projects)
        append!(removeable_projects, CT_generators)
        CC_generators = get_generators("CC", all_capacity_market_projects)
        append!(removeable_projects, CC_generators)

        @info "Updating delta IRM for scenario: $(scenario) - Year: $(iteration_year)"
        @time begin
            if !isempty(ra_targets)
                ra_metrics, shortfall = calculate_RA_metrics(capacity_market_system,
                    false, results_dir, outage_dir,
                    iteration_year;
                    samples = PRAS_N_SAMPLES,
                    simulation_years = simulation_years,
                )

                @info "RA metrics: $(ra_metrics)"

                adequacy_conditions_met, scarcity_conditions_met =
                    check_ra_conditions(ra_targets, ra_metrics)
                @info "Adequacy conditions met: $(adequacy_conditions_met), Scarcity conditions met: $(scarcity_conditions_met)"
                count = 1
                total_added_capacity = 0.0
                total_removed_capacity = 0.0
                removed_capacity = 0.0
                ct_project_template =
                    first(filter(p -> occursin("new_CT", get_name(p)), active_projects))

                if !(adequacy_conditions_met)
                    ct_bus_id = get_bus(get_tech(ct_project_template))
                    ct_bus_match = filter(
                        b ->
                            string(PSY.get_number(b)) == ct_bus_id ||
                            PSY.get_name(b) == ct_bus_id,
                        collect(PSY.get_components(PSY.Bus, capacity_market_system)),
                    )
                    if !isempty(ct_bus_match)
                        @info "CT template bus=$(ct_bus_id) → area=$(PSY.get_name(PSY.get_area(first(ct_bus_match))))"
                    end
                    while !(adequacy_conditions_met)
                        area_lole = Dict{String, Float64}()
                        for area in PSY.get_components(PSY.Area, capacity_market_system)
                            area_name = PSY.get_name(area)
                            area_lole[area_name] =
                                val(PRAS.LOLE(shortfall, area_name)) / simulation_years
                            @info "  Area $(area_name) LOLE: $(area_lole[area_name]) hrs/yr"
                        end
                        # Place incremental CTs in the area with the highest LOLE — it is the binding constraint
                        target_area_name = argmax(last, area_lole).first
                        target_bus =
                            first(
                                get_buses_in_area(capacity_market_system, target_area_name),
                            )
                        target_bus_id = string(PSY.get_number(target_bus))
                        target_zone = get_zone_name(
                            system_config, target_area_name,
                        )
                        @info "Targeting area $(target_area_name) (bus $(PSY.get_name(target_bus))) for incremental CTs"
                        @info "RA metrics: $(ra_metrics)"
                        @info "Updating delta IRM for scenario: $(scenario) - Year: $(iteration_year)"
                        scalar = 2
                        ratio = 0
                        for metric in keys(ra_targets)
                            @info "Updating $(metric)"
                            ratio +=
                                (ra_metrics[metric] - ra_targets[metric]) /
                                ra_targets[metric]
                        end
                        ratio = max(1, scalar * ratio / length(keys(ra_targets)))

                        for i in 1:ceil(ratio)
                            @info "Updating delta IRM for scenario: $(scenario) - Year: $(iteration_year)"
                            incremental_project = deepcopy(ct_project_template)
                            set_name!(incremental_project, "addition_CT_project_$(count)")
                            set_project_bus!(
                                incremental_project,
                                target_bus_id,
                                target_zone,
                            )
                            total_added_capacity += get_maxcap(incremental_project)
                            add_capacity_market_project!(
                                capacity_market_system,
                                incremental_project,
                                simulation_dir,
                                scenario,
                                capacity_market_year,
                                rt_resolution,
                                simulation_years,
                                timeseries_data_dir,
                                availability_df_rt,
                            )
                            count += 1
                        end

                        ra_metrics, shortfall = calculate_RA_metrics(
                            capacity_market_system,
                            false,
                            results_dir,
                            outage_dir,
                            iteration_year;
                            samples = PRAS_N_SAMPLES,
                            simulation_years = simulation_years,
                        )
                        adequacy_conditions_met, scarcity_conditions_met =
                            check_ra_conditions(ra_targets, ra_metrics)
                    end

                elseif !(scarcity_conditions_met)
                    while !(scarcity_conditions_met) && (total_removed_capacity <= 400)
                        if !(isempty(removeable_projects))
                            removed_project = removeable_projects[1]
                            popfirst!(removeable_projects)
                            removed_capacity =
                                get_device_size(removed_project) *
                                PSY.get_base_power(removed_project)
                            total_removed_capacity += removed_capacity
                            PSY.remove_component!(capacity_market_system, removed_project)
                            ra_metrics, shortfall = calculate_RA_metrics(
                                capacity_market_system,
                                false,
                                results_dir,
                                outage_dir,
                                iteration_year;
                                samples = PRAS_N_SAMPLES,
                                simulation_years = simulation_years,
                            )
                            @info "RA Metrics: $(ra_metrics)"
                            adequacy_conditions_met, scarcity_conditions_met =
                                check_ra_conditions(ra_targets, ra_metrics)
                            count += 1
                        end
                    end
                    total_removed_capacity -= removed_capacity
                end

                delta_irm =
                    (total_added_capacity - total_removed_capacity) / forward_peak_load
            end
        end

        @info "delta_irm is $(delta_irm)."
        set_delta_irm!(resource_adequacy, iteration_year, delta_irm)
    end

    return resource_adequacy
end

"""
Builds the capacity-market PRAS base system for ELCC/EFC accreditation by adding CTs
(if the system misses the RA targets) or removing CTs/CCs (until it first fails them),
so the system sits at the RA criterion.

Returns `(capacity_market_system, shortfall)`, where `shortfall` is the PRAS
`ShortfallResult` of the final system (`nothing` if there are no RA targets). Its hourly
unserved energy gives the seasonal EUE shares for `capacity_value_split = "eue"`.
"""
function create_base_system(initial_system::PSY.System,
    active_projects::Vector{Project},
    capacity_forward_years::Int64,
    scenario::String,
    resource_adequacy::ResourceAdequacy,
    iteration_year::Int64,
    simulation_dir::String,
    outage_dir::String,
    rt_resolution::Int64,
    simulation::Union{AgentSimulation, AgentSimulationData},
    availability_df_rt::DataFrame)
    timeseries_data_dir = joinpath(get_results_dir(simulation), "timeseries_data_files")
    simulation_years = get_simulation_years(get_case(simulation))
    capacity_market_year = iteration_year + capacity_forward_years - 1

    case = get_case(simulation)
    simulation_years = get_simulation_years(case)

    capacity_market_system = create_capacity_mkt_system(initial_system,
        active_projects,
        capacity_forward_years,
        scenario,
        iteration_year,
        simulation_dir,
        rt_resolution,
        get_total_horizon(get_case(simulation)),
        timeseries_data_dir,
        availability_df_rt,
    )

    ra_targets = get_targets(resource_adequacy)

    @info "RA targets: $(ra_targets)"

    all_capacity_market_projects = get_all_techs(capacity_market_system)
    removeable_projects = PSY.Generator[]

    CT_generators = get_generators("CT", all_capacity_market_projects)
    append!(removeable_projects, CT_generators)
    CC_generators = get_generators("CC", all_capacity_market_projects)
    append!(removeable_projects, CC_generators)

    shortfall = nothing
    @time begin
        if !isempty(ra_targets)
            ra_metrics, shortfall = calculate_RA_metrics(
                capacity_market_system,
                false,
                get_results_dir(simulation),
                outage_dir,
                iteration_year;
                samples = PRAS_N_SAMPLES,
                simulation_years = simulation_years,
            )

            @info "RA metrics: $(ra_metrics)"
            adequacy_conditions_met, scarcity_conditions_met =
                check_ra_conditions(ra_targets, ra_metrics)

            count = 1
            total_added_capacity = 0.0
            total_removed_capacity = 0.0
            removed_capacity = 0.0
            ct_project_template =
                first(filter(p -> occursin("new_CT", get_name(p)), active_projects))

            if !(adequacy_conditions_met)
                ct_bus_id = get_bus(get_tech(ct_project_template))
                ct_bus_match = filter(
                    b ->
                        string(PSY.get_number(b)) == ct_bus_id ||
                        PSY.get_name(b) == ct_bus_id,
                    collect(PSY.get_components(PSY.Bus, capacity_market_system)),
                )
                if !isempty(ct_bus_match)
                    @info "CT template bus=$(ct_bus_id) → area=$(PSY.get_name(PSY.get_area(first(ct_bus_match))))"
                end

                system_config = load_system_config(simulation_dir)
                while !(adequacy_conditions_met)
                    area_lole = Dict{String, Float64}()
                    for area in PSY.get_components(PSY.Area, capacity_market_system)
                        area_name = PSY.get_name(area)
                        area_lole[area_name] =
                            val(PRAS.LOLE(shortfall, area_name)) / simulation_years
                        @info "  Area $(area_name) LOLE: $(area_lole[area_name]) hrs/yr"
                    end
                    # Place incremental CTs in the area with the highest LOLE — it is the binding constraint
                    target_area_name = argmax(last, area_lole).first
                    target_bus =
                        first(get_buses_in_area(capacity_market_system, target_area_name))
                    target_bus_id = string(PSY.get_number(target_bus))
                    target_zone = get_zone_name(system_config, target_area_name)
                    @info "Targeting area $(target_area_name) (bus $(PSY.get_name(target_bus))) for incremental CTs"
                    scalar = 2
                    ratio = 0
                    for metric in keys(ra_targets)
                        ratio +=
                            (ra_metrics[metric] - ra_targets[metric]) / ra_targets[metric]
                    end
                    ratio = max(1, scalar * ratio / length(keys(ra_targets)))
                    @info "adding $ratio new CTs to system to meet adequacy targets"
                    for i in 1:ceil(ratio)
                        incremental_project = deepcopy(ct_project_template)
                        set_name!(incremental_project, "addition_CT_project_$(count)")
                        set_project_bus!(incremental_project, target_bus_id, target_zone)
                        total_added_capacity += get_maxcap(incremental_project)
                        add_capacity_market_project!(
                            capacity_market_system,
                            incremental_project,
                            simulation_dir,
                            scenario,
                            capacity_market_year,
                            rt_resolution,
                            get_total_horizon(get_case(simulation)),
                            timeseries_data_dir,
                            availability_df_rt,
                        )
                        count += 1
                    end

                    ra_metrics, shortfall = calculate_RA_metrics(
                        capacity_market_system,
                        false,
                        get_results_dir(simulation),
                        outage_dir,
                        iteration_year;
                        samples = PRAS_N_SAMPLES,
                        simulation_years = simulation_years,
                    )
                    @info "Added Capacity"
                    @info "RA metrics after adding capacity: $(ra_metrics)"
                    adequacy_conditions_met, scarcity_conditions_met =
                        check_ra_conditions(ra_targets, ra_metrics)
                end

            elseif !(scarcity_conditions_met)
                while !(scarcity_conditions_met)
                    if !(isempty(removeable_projects))
                        removed_project = removeable_projects[1]
                        popfirst!(removeable_projects)
                        removed_capacity =
                            get_device_size(removed_project) *
                            PSY.get_base_power(removed_project)
                        total_removed_capacity += removed_capacity
                        @info "Removing $(get_name(removed_project)) with capacity $(removed_capacity) MW to meet scarcity targets"
                        PSY.remove_component!(capacity_market_system, removed_project)
                        ra_metrics, shortfall = calculate_RA_metrics(
                            capacity_market_system,
                            false,
                            get_results_dir(simulation),
                            outage_dir,
                            iteration_year;
                            samples = PRAS_N_SAMPLES,
                            simulation_years = simulation_years,
                        )
                        @info "Base System: removed capacity: $(removed_capacity) MW from project $(get_name(removed_project))"
                        @info "RA metrics after removal: $(ra_metrics)"
                        adequacy_conditions_met, scarcity_conditions_met =
                            check_ra_conditions(ra_targets, ra_metrics)
                        count += 1
                    end
                end
                total_removed_capacity -= removed_capacity
            end
        end
    end

    return capacity_market_system, shortfall
end
