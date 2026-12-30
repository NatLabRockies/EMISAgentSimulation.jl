function prune_system_devices!(
    sys::PSY.System,
    prune_dict::Dict{Type{<:PSY.Component}, Array{AbstractString}},
)
    for (type, device_names) in prune_dict
        for name in device_names
            device = PSY.get_component(type, sys, name)
            if isnothing(device)
                @warn "devices_to_remove.csv lists $(type) \"$(name)\" but it is not present in the system; skipping"
                continue
            end
            PSY.remove_component!(sys, device)
        end
    end
    return
end

"""
    prune_configured_devices!(sys, config_dir)

Remove the devices listed in `config_dir/devices_to_remove.csv` from `sys` (nothing to do if the
file is missing or has no rows). Project init and `validate_emis_project` call this so they see
the same devices as the simulation, which prunes the same list when it builds its systems.
"""
function prune_configured_devices!(sys::PSY.System, config_dir::AbstractString)
    devices = _build_devices_to_remove(
        _safe_read_config_csv(joinpath(config_dir, "devices_to_remove.csv")),
    )
    prune_system_devices!(sys, specify_pruned_units(devices))
    return sys
end

"""
    specify_pruned_units(system_config)

Build the PSY component-to-device removal map from `devices_to_remove.csv`.
"""
specify_pruned_units(system_config::SystemConfig) =
    specify_pruned_units(system_config.devices_to_remove)

function specify_pruned_units(devices_to_remove::Dict{String, Vector{String}})
    component_types = Dict(
        "ThermalStandard" => PSY.ThermalStandard,
        "RenewableNonDispatch" => PSY.RenewableNonDispatch,
        "RenewableDispatch" => PSY.RenewableDispatch,
        "Generator" => PSY.Generator,
        "EnergyReservoirStorage" => PSY.EnergyReservoirStorage,
    )
    pruned_units = Dict{Type{<:PSY.Component}, Array{AbstractString}}()
    for (component_name, device_names) in devices_to_remove
        component_type = get(component_types, component_name, nothing)
        isnothing(component_type) &&
            error("Unsupported device_type in devices_to_remove.csv: $(component_name)")
        pruned_units[component_type] = Vector{AbstractString}(device_names)
    end
    return pruned_units
end

"""
    normalize_legacy_reserve_services!(sys)

Remove the legacy ERCOT `SPIN`/`NONSPIN` services and rename `REG_DN`/`REG_UP` to
`Reg_Down`/`Reg_Up`. Services that are absent (e.g. non-ERCOT systems) are skipped.
"""
function normalize_legacy_reserve_services!(sys::PSY.System)
    for (service_type, name) in (
        (PSY.VariableReserve, "SPIN"),
        (PSY.VariableReserveNonSpinning, "NONSPIN"),
    )
        service = PSY.get_component(service_type, sys, name)
        isnothing(service) || PSY.remove_component!(sys, service)
    end
    for (old_name, new_name) in RESERVE_PRODUCT_ALIASES
        service = PSY.get_component(PSY.VariableReserve, sys, old_name)
        isnothing(service) || PSY.set_name!(sys, service, new_name)
    end
    return sys
end

function create_rts_sys(rts_dir::String,
    base_power::Float64,
    simulation_dir::String,
    scratch_dir::String,
    timeseries_data_dir::String,
    scenarios::Vector{String},
    pcm_scenario::String,
    simulation_years::Int64,
    da_resolution::Int64,
    rt_resolution::Int64,
    MD_horizon::Int64,
    MD_interval::Int64,
    UC_horizon::Int64,
    UC_interval::Int64,
    ED_horizon::Int64,
    ED_interval::Int64,
    outage_dir::Union{Nothing, String} = nothing,
)
    system_config = load_system_config(simulation_dir)
    configured_pruning = specify_pruned_units(system_config)
    default_rts_load = system_config.default_rts_load
    ntp_ts_data_dir = joinpath(timeseries_data_dir, "input_processing")
    # ntp_ts_data_dir = POINTER_FILE[:NTPS_TS_DATA_DIR]
    # A project built from scratch via project init has canonical Load/Reserves/etc.
    # timeseries but no ERCOT-specific NTP raw data (input_processing/); use the
    # canonical load-scaling path in that case instead of erroring on missing NTP files.
    use_canonical_load = !isdir(ntp_ts_data_dir)
    runchecks = false

    ##TODO: revert back to original system after checking storage capacities
    initial_Sienna_system_path = resolve_generated_system_path(rts_dir)
    # initial_Sienna_system_name = "DA_sys_zonal.json"

    sys_MDs = Vector{PSY.System}()
    sys_UCs = Vector{PSY.System}()
    sys_EDs = Vector{PSY.System}()
    sys_EDs_dict = Dict(scenario => Vector{PSY.System}() for scenario in scenarios)

    supercc_scenario = get_scenario_pcm_label(system_config, pcm_scenario)

    for sim_year in 1:simulation_years
        MD_sys_filename = joinpath(
            rts_dir,
            "constructed_systems",
            pcm_scenario,
            "sim_year_$(sim_year)",
            "MD_sys_EMIS_$(MD_horizon)hor_$(MD_interval)int.json",
        )
        MD_num_forecast_filename = joinpath(
            rts_dir,
            "constructed_systems",
            pcm_scenario,
            "sim_year_$(sim_year)",
            "MD_num_forecast_$(MD_horizon)hor_$(MD_interval)int.txt",
        )

        loadyear = system_config.base_load_year + sim_year
        weatheryear = loadyear

        if !(isfile(MD_sys_filename) && isfile(MD_num_forecast_filename))
            @info "Simulation year $(sim_year): MD json file doesn't exist, creating PSY system."
            dir_exists(dirname(MD_sys_filename))
            sys_MD_initial = PSY.System(
                initial_Sienna_system_path;
                time_series_directory = scratch_dir,
            )
            prune_system_devices!(sys_MD_initial, configured_pruning)
            # create MD system
            create_sys_w_updated_ts(
                ntp_ts_data_dir,
                sys_MD_initial,
                weatheryear,
                loadyear,
                "dayahead",
                supercc_scenario,
                default_rts_load, # GW
                MD_horizon, # hours
                MD_interval, # hours
                MD_sys_filename,
                true,
                nothing,
                nothing,
                MD_num_forecast_filename,
                outage_dir;
                system_cfg = system_config,
                canonical_load_dir = if use_canonical_load
                    joinpath(
                        timeseries_data_dir,
                        pcm_scenario,
                        "sim_year_$(sim_year)",
                        "Load",
                    )
                else
                    nothing
                end,
                canonical_reference_load_dir = if use_canonical_load
                    joinpath(timeseries_data_dir, pcm_scenario, "sim_year_1", "Load")
                else
                    nothing
                end,
                canonical_wind_dir = if use_canonical_load
                    joinpath(
                        timeseries_data_dir,
                        pcm_scenario,
                        "sim_year_$(sim_year)",
                        "WIND",
                    )
                else
                    nothing
                end,
                canonical_pv_dir = if use_canonical_load
                    joinpath(
                        timeseries_data_dir,
                        pcm_scenario,
                        "sim_year_$(sim_year)",
                        "PV",
                    )
                else
                    nothing
                end,
                canonical_reserves_dir = if use_canonical_load
                    joinpath(
                        timeseries_data_dir,
                        pcm_scenario,
                        "sim_year_$(sim_year)",
                        "Reserves",
                    )
                else
                    nothing
                end,
            )
        end
        sys_MD = PSY.System(
            MD_sys_filename;
            time_series_directory = scratch_dir,
            runchecks = runchecks,
        )
        fix_multistart_cost_curves!(sys_MD)
        push!(sys_MDs, sys_MD)

        UC_filename = joinpath(
            rts_dir,
            "constructed_systems",
            pcm_scenario,
            "sim_year_$(sim_year)",
            "DA_sys_EMIS_$(UC_horizon)hor_$(UC_interval)int_$(MD_horizon)mdhor_$(MD_interval)mdint.json",
        )
        if !(isfile(UC_filename))
            @info "Simulation year $(sim_year): UC json file doesn't exist, creating PSY system."
            dir_exists(dirname(UC_filename))
            sys_UC_initial = PSY.System(
                initial_Sienna_system_path;
                time_series_directory = scratch_dir,
            )
            prune_system_devices!(sys_UC_initial, configured_pruning)
            create_sys_w_updated_ts(
                ntp_ts_data_dir,
                sys_UC_initial,
                weatheryear,
                loadyear,
                "dayahead",
                supercc_scenario,
                default_rts_load, # GW
                UC_horizon, # hours
                UC_interval, # hours
                UC_filename,
                false,
                MD_horizon,
                MD_interval,
                MD_num_forecast_filename,
                outage_dir;
                system_cfg = system_config,
                canonical_load_dir = if use_canonical_load
                    joinpath(
                        timeseries_data_dir,
                        pcm_scenario,
                        "sim_year_$(sim_year)",
                        "Load",
                    )
                else
                    nothing
                end,
                canonical_reference_load_dir = if use_canonical_load
                    joinpath(timeseries_data_dir, pcm_scenario, "sim_year_1", "Load")
                else
                    nothing
                end,
                canonical_wind_dir = if use_canonical_load
                    joinpath(
                        timeseries_data_dir,
                        pcm_scenario,
                        "sim_year_$(sim_year)",
                        "WIND",
                    )
                else
                    nothing
                end,
                canonical_pv_dir = if use_canonical_load
                    joinpath(
                        timeseries_data_dir,
                        pcm_scenario,
                        "sim_year_$(sim_year)",
                        "PV",
                    )
                else
                    nothing
                end,
                canonical_reserves_dir = if use_canonical_load
                    joinpath(
                        timeseries_data_dir,
                        pcm_scenario,
                        "sim_year_$(sim_year)",
                        "Reserves",
                    )
                else
                    nothing
                end,
            )
        end

        sys_UC = PSY.System(
            UC_filename;
            time_series_directory = scratch_dir,
            runchecks = runchecks,
        )
        fix_multistart_cost_curves!(sys_UC)
        push!(sys_UCs, sys_UC)

        for scenario in scenarios
            supercc_scenario_ed = get_scenario_pcm_label(system_config, scenario)

            ED_filename = joinpath(
                rts_dir,
                "constructed_systems",
                scenario,
                "sim_year_$(sim_year)",
                "RT_sys_EMIS_$(ED_horizon)hor_$(ED_interval)int_$(MD_horizon)mdhor_$(MD_interval)mdint.json",
            )
            if !isfile(ED_filename)
                @info "Simulation year $(sim_year): ED json file doesn't exist, creating PSY system."
                dir_exists(dirname(ED_filename))
                sys_ED_initial = PSY.System(
                    initial_Sienna_system_path;
                    time_series_directory = scratch_dir,
                )
                prune_system_devices!(sys_ED_initial, configured_pruning)
                create_sys_w_updated_ts(
                    ntp_ts_data_dir,
                    sys_ED_initial,
                    weatheryear,
                    loadyear,
                    "realtime",
                    supercc_scenario_ed,
                    default_rts_load, # GW
                    ED_horizon, # hours
                    ED_interval, # hours
                    ED_filename,
                    false,
                    MD_horizon,
                    MD_interval,
                    MD_num_forecast_filename,
                    outage_dir;
                    system_cfg = system_config,
                    canonical_load_dir = if use_canonical_load
                        joinpath(
                            timeseries_data_dir,
                            scenario,
                            "sim_year_$(sim_year)",
                            "Load",
                        )
                    else
                        nothing
                    end,
                    canonical_reference_load_dir = if use_canonical_load
                        joinpath(timeseries_data_dir, scenario, "sim_year_1", "Load")
                    else
                        nothing
                    end,
                    canonical_wind_dir = if use_canonical_load
                        joinpath(
                            timeseries_data_dir,
                            scenario,
                            "sim_year_$(sim_year)",
                            "WIND",
                        )
                    else
                        nothing
                    end,
                    canonical_pv_dir = if use_canonical_load
                        joinpath(
                            timeseries_data_dir,
                            scenario,
                            "sim_year_$(sim_year)",
                            "PV",
                        )
                    else
                        nothing
                    end,
                    canonical_reserves_dir = if use_canonical_load
                        joinpath(
                            timeseries_data_dir,
                            scenario,
                            "sim_year_$(sim_year)",
                            "Reserves",
                        )
                    else
                        nothing
                    end,
                )
            end

            sys_ED = PSY.System(
                ED_filename;
                time_series_directory = scratch_dir,
                runchecks = runchecks,
            )
            fix_multistart_cost_curves!(sys_ED)
            push!(sys_EDs_dict[scenario], sys_ED)
        end
        sys_EDs = sys_EDs_dict[pcm_scenario]

        # ERCOT specific items
        removegen_name = ["AUSTIN_1", "AUSTIN_2"]
        for sys in [sys_MDs[sim_year], sys_UCs[sim_year], sys_EDs[sim_year]]
            for d in PSY.get_components(PSY.Generator, sys)
                if d.name in removegen_name
                    PSY.remove_component!(sys, d)
                end
            end
        end

        for sys in [sys_MDs[sim_year], sys_UCs[sim_year], sys_EDs[sim_year]]
            normalize_legacy_reserve_services!(sys)
        end

        PSY.set_units_base_system!(sys_MDs[sim_year], PSY.IS.UnitSystem.DEVICE_BASE)
        PSY.set_units_base_system!(sys_UCs[sim_year], PSY.IS.UnitSystem.DEVICE_BASE)
        PSY.set_units_base_system!(sys_EDs[sim_year], PSY.IS.UnitSystem.DEVICE_BASE)
    end

    sys_PRAS = Dict{String, PSY.System}()
    for scenario in scenarios
        PRAS_filename = joinpath(
            rts_dir,
            "constructed_systems",
            scenario,
            "sim_year_1",
            "PRAS_sys_EMIS_$(ED_horizon)hor_$(ED_interval)int_$(MD_horizon)mdhor_$(MD_interval)mdint.json",
        )
        if !isfile(PRAS_filename)
            @info "Scenario $(scenario): PRAS json file doesn't exist, creating PSY system."
            create_PRAS_sys_json(sys_EDs_dict[scenario], PRAS_filename, outage_dir)
        end
        sys_PRAS[scenario] = PSY.System(
            PRAS_filename;
            time_series_directory = scratch_dir,
            runchecks = runchecks,
        )
        _log_PRAS_sys_summary(sys_PRAS[scenario], "scenario $(scenario), $(PRAS_filename)")
    end

    return sys_MDs,
    sys_UCs,
    sys_EDs,
    sys_PRAS,
    MD_horizon,
    MD_interval,
    UC_horizon,
    UC_interval,
    ED_horizon,
    ED_interval
end

function remove_vre_gens!(sys::PSY.System)
    for gen in get_all_techs(sys)
        if typeof(gen) == PSY.RenewableDispatch
            PSY.remove_component!(sys, gen)
        end
    end
end

function add_outages_to_system!(
    sys::PSY.System,
    outages_dir::Union{Nothing, String},
    dates,
)
    if outages_dir === nothing
        @info "No outages CSV provided — using nominal outage values for all generators."
    end

    for gen in PSY.get_components(PSY.Generator, sys)
        add_nominal_outage_to_component!(sys, gen)
    end
    for storage in PSY.get_components(PSY.Storage, sys)
        add_nominal_outage_to_component!(sys, storage)
    end

    attach_outage_data_from_csv!(
        sys,
        outages_dir;
        mttr_hours = DEFAULT_THERMAL_MTTR_HOURS,
        timestamps = dates,
    )

    return
end

"""Map a canonical regional Load csv's zone columns to lowercase PSY area names."""
function _canonical_zone_load_frame(system_cfg::SystemConfig, load_df::DataFrames.DataFrame)
    zone_columns = names(load_df)[system_cfg.zone_column_start:end]
    result = DataFrames.DataFrame()
    for column in zone_columns
        zone_name = get_zone_name(system_cfg, string(column))
        result[!, lowercase(zone_name)] = Float64.(load_df[:, column])
    end
    return result
end

"""System-wide load peak (MW) from a canonical regional Load csv."""
function _canonical_load_peak(system_cfg::SystemConfig, load_df::DataFrames.DataFrame)
    zone_frame = _canonical_zone_load_frame(system_cfg, load_df)
    return maximum(sum(eachcol(zone_frame)))
end

"""Find a canonical reserve time-series file for `product` under `reserves_dir`,
matching case-insensitively and falling back to `RESERVE_PRODUCT_ALIASES`."""
function _canonical_reserve_file(
    reserves_dir::AbstractString,
    product::AbstractString,
    stage_prefix::AbstractString,
)
    isdir(reserves_dir) || return nothing
    candidates = [product]
    haskey(RESERVE_PRODUCT_ALIASES, product) &&
        push!(candidates, RESERVE_PRODUCT_ALIASES[product])
    targets = Set(lowercase.(candidates))
    pattern = Regex("^$(stage_prefix)_regional_(.+)\\.csv\$", "i")
    for file in readdir(reserves_dir)
        reserve_match = match(pattern, file)
        reserve_match === nothing && continue
        lowercase(reserve_match.captures[1]) in targets &&
            return joinpath(reserves_dir, file)
    end
    return nothing
end

"""Flatten a canonical `Year,Month,Day,1..24` reserve csv into an hourly Float64 vector
in file row order."""
function _canonical_daily_hourly_series(path::AbstractString)
    table = DataFrame(CSV.File(path))
    hour_columns = [Symbol(h) for h in 1:24]
    values = Float64[]
    for row in eachrow(table)
        for column in hour_columns
            push!(values, Float64(row[column]))
        end
    end
    return values
end

function create_sys_w_updated_ts(
    data_dir::String,
    initial_sys::PSY.System,
    weatheryear::Int64,
    loadyear::Int64,
    market_stage::String, # dayahead, realtime
    scenario::String,
    loadscaler_base::Float64, # GW
    horizon::Int64, # hours
    interval::Int64, # hours
    output_file::String,
    first_stage::Bool = false,
    first_stage_horizon::Union{Nothing, Integer} = nothing, # hour (only need input if first_stage is false)
    first_stage_interval::Union{Nothing, Integer} = nothing, # hour (only need input if first_stage is false)
    first_stage_number_of_forecast_filename::Union{Nothing, String} = nothing, # (only need input if first_stage is false)
    outages_dir::Union{Nothing, String} = nothing;
    system_cfg::Union{Nothing, SystemConfig} = nothing,
    canonical_load_dir::Union{Nothing, String} = nothing, # <scenario>/sim_year_<n>/Load, for this year's profile
    canonical_reference_load_dir::Union{Nothing, String} = nothing, # <scenario>/sim_year_1/Load, for the scaling peak
    canonical_wind_dir::Union{Nothing, String} = nothing, # <scenario>/sim_year_<n>/WIND
    canonical_pv_dir::Union{Nothing, String} = nothing, # <scenario>/sim_year_<n>/PV
    canonical_reserves_dir::Union{Nothing, String} = nothing, # <scenario>/sim_year_<n>/Reserves
)

    #--------------------------------------------
    # Calculate load scaling factor.
    # Canonical mode: scale the project's own first-year load peak to
    # system_config's configured default_rts_load baseline (GW). Falls back to the
    # legacy ERCOT NTP raw files when canonical load directories aren't supplied.
    #--------------------------------------------
    if canonical_load_dir !== nothing && canonical_reference_load_dir !== nothing
        system_cfg === nothing &&
            error("system_cfg is required when using canonical_load_dir")
        reference_load_da = DataFrame(
            CSV.File(joinpath(canonical_reference_load_dir, "DAY_AHEAD_regional_Load.csv")),
        )
        reference_load_rt = DataFrame(
            CSV.File(joinpath(canonical_reference_load_dir, "REAL_TIME_regional_Load.csv")),
        )
        loadscaler_peak_da = _canonical_load_peak(system_cfg, reference_load_da)
        loadscaler_peak_rt = _canonical_load_peak(system_cfg, reference_load_rt)
        loadscaler_da = loadscaler_peak_da / (loadscaler_base * 1000) # canonical load is already MW; loadscaler_base is GW
        loadscaler_rt = loadscaler_peak_rt / (loadscaler_base * 1000)
    else
        loadscaler_profile_rt = DataFrame(
            CSV.File(
                joinpath(
                    data_dir,
                    "load_actuals_processed",
                    "sup3rcc_ecearth3_load_gwh_ercot_$(scenario)_e2021_w2021_cst.csv",
                ),
            ),
        ) #in GW
        loadscaler_profile_da = DataFrame(
            CSV.File(
                joinpath(
                    data_dir,
                    "load_forecasts_processed",
                    "preds_20210101_$(scenario)_365days.csv",
                ),
            ),
        )
        loadscaler_peak_da =
            maximum(sum(eachcol(select(loadscaler_profile_da, Not([:Column1])))))
        loadscaler_peak_rt =
            maximum(sum(eachcol(select(loadscaler_profile_rt, Not([:year, :timestamp])))))
        loadscaler_da = loadscaler_peak_da/loadscaler_base
        loadscaler_rt = loadscaler_peak_rt/loadscaler_base
    end

    sys_MD = initial_sys
    PSY.set_units_base_system!(sys_MD, PSY.IS.UnitSystem.NATURAL_UNITS)

    # Remove the generator that availability is false
    # for sys in [sys_MD]
    # 	d=PSY.get_component(Generator, sys, "Glove Solar")
    # 	PSY.remove_component!(sys, d)
    # end
    # 
    # PSY.get_available(PSY.get_component(Generator, sys_DA, "Glove Solar"))
    # PSY.get_components(PSY.Generator, sys_DA, x -> x.available == false)

    #-----------------------------------------------------------------------------------
    # Construct hydro timeseries with new horizon from existing Deterministic timeseries
    #-----------------------------------------------------------------------------------
    # first_ts_temp_MD = first(PSY.get_time_series_multiple(sys_MD))
    # start_datetime_MD = PSY.IS.get_initial_timestamp(first_ts_temp_MD)
    start_datetime_MD = PSY.get_forecast_initial_timestamp(sys_MD)
    sys_MD_res = PSY.get_time_series_resolutions(sys_MD)[1]
    sys_MD_initial_interval =
        Int(PSY.get_forecast_interval(sys_MD).value / sys_MD_res.value)

    # if not the first stage, I think finish_datetime_MD needs to be first stage's number_of_forecast * interval + (horizon - interval) -- all from first stage (need to pass down these parameters)
    if first_stage == true
        finish_datetime_MD =
            start_datetime_MD + Dates.Hour((DEFAULT_HOURS_PER_YEAR - 1) * sys_MD_res)
    else
        first_stage_number_of_forecast = 0
        open(first_stage_number_of_forecast_filename, "r") do file
            first_stage_number_of_forecast = parse(Int, readline(file))
        end
        finish_datetime_MD =
            start_datetime_MD + Dates.Hour(
                (
                    first_stage_number_of_forecast * first_stage_interval +
                    (first_stage_horizon - first_stage_interval) - 1
                ) * sys_MD_res,
            )
    end

    # timestep here indicate how many MD periods are being constructed
    timestep = StepRange(start_datetime_MD, sys_MD_res * interval, finish_datetime_MD)
    first_stage_total = Int((finish_datetime_MD - start_datetime_MD) / sys_MD_res + 1)
    additional_timestep = Int(
        horizon - (first_stage_total-(interval*(length(timestep)-1))) +
        (first_stage_total - DEFAULT_HOURS_PER_YEAR),
    )
    dates = range(
        SIM_START_DATE;
        step = sys_MD_res,
        length = DEFAULT_HOURS_PER_YEAR + additional_timestep,
    )
    for component in
        get_components(x -> has_time_series(x, Deterministic), HydroDispatch, sys_MD)
        forecast = get_time_series(Deterministic, component, "max_active_power")

        reconstruct_single_ts = Float64[]
        for (key, value) in forecast.data
            append!(reconstruct_single_ts, value[1:sys_MD_initial_interval])
        end
        append!(reconstruct_single_ts, reconstruct_single_ts[1:additional_timestep])
        data = TS.TimeArray(dates, reconstruct_single_ts)
        single_time_series = SingleTimeSeries("max_active_power", data)

        add_time_series!(sys_MD, component, single_time_series)
    end

    remove_time_series!(sys_MD, Deterministic)
    remove_time_series!(sys_MD, DeterministicSingleTimeSeries)

    for component in
        get_components(x -> has_time_series(x, SingleTimeSeries), HydroDispatch, sys_MD)
        revisedts = DataStructures.SortedDict{DateTime, Vector{Float64}}()
        newtsdata =
            values(get_time_series(SingleTimeSeries, component, "max_active_power").data)

        for t in 1:length(timestep)
            rtseries=Vector{Float64}()
            datetimeindex = timestep[t]
            rtseries = newtsdata[(interval * (t - 1) + 1):(interval * (t - 1) + horizon)]
            push!(revisedts, datetimeindex => rtseries)
        end

        # convert to deterministic time series
        revisedts_deterministic = PSY.Deterministic(;
            name = "max_active_power",
            data = revisedts,
            resolution = Dates.Hour(1),
            scaling_factor_multiplier = get_max_active_power,
        )

        add_time_series!(sys_MD, component, revisedts_deterministic)
    end

    remove_time_series!(sys_MD, SingleTimeSeries)

    #-----------------------------------------------------------
    # Replacing wind & solar time series  !! In NATURAL_UNITS !!
    #-----------------------------------------------------------
    # Canonical mode reads WIND/PV files with columns matching PSY generator names
    # directly (the project-init timeseries contract), so no name-mapping file is
    # needed; legacy ERCOT NTP data uses differently-named raw profile columns and
    # requires GeneratorNameMapping.csv to bridge PSY names to those CSV columns.
    canonical_wind_pv = canonical_wind_dir !== nothing || canonical_pv_dir !== nothing
    namemapping = if canonical_wind_pv
        nothing
    else
        DataFrame(CSV.File(joinpath(data_dir, "GeneratorNameMapping.csv")))
    end
    # To get raw DA data time stamps
    # first_ts_temp_MD = first(PSY.get_time_series_multiple(sys_MD))
    # start_datetime_MD = PSY.IS.get_initial_timestamp(first_ts_temp_MD);
    # sys_MD_res = PSY.get_time_series_resolution(sys_MD)
    # finish_datetime_MD = start_datetime_MD + Dates.Hour(8759*sys_MD_res);
    # timestep here indicate how many MD periods are being constructed
    # timestep = StepRange(start_datetime_MD, sys_MD_res*interval, finish_datetime_MD);
    # hourlytimestep  = StepRange(start_datetime_DA, sys_DA_res, finish_datetime_DA);

    # remove_time_series!(sys_MD, Deterministic)

    for d in get_components(
        x -> get_prime_mover_type(x) in [PrimeMovers.PVe, PrimeMovers.WT],
        Generator,
        sys_MD,
    )

        #create dictionary
        # revisedts = Dict{DateTime, Array{Float64}}()
        revisedts = DataStructures.SortedDict{DateTime, Vector{Float64}}()

        # tstype = "1dayahead" ## actuals/, 1dayahead/, intraday/
        if market_stage == "dayahead"
            tstype = "1dayahead"
        elseif market_stage == "realtime"
            # TODO: the real-time timeseries actually uses both "actuals" and "intraday", but it limits the RT horizon to 2-hour.
            tstype = "actuals"
        end

        if get_prime_mover_type(d) == PrimeMovers.WT
            technology = "lbw"  # land-based wind 
        else
            technology = "upv"  # utility pv 
        end

        if get_prime_mover_type(d) == PrimeMovers.WT && canonical_wind_dir !== nothing
            wind_filename =
                market_stage == "dayahead" ? "DAY_AHEAD_wind.csv" : "REAL_TIME_wind.csv"
            profile = DataFrame(CSV.File(joinpath(canonical_wind_dir, wind_filename)))
            if !(PSY.get_name(d) in names(profile))
                @warn "No canonical wind time series column for generator \"$(PSY.get_name(d))\" in $(joinpath(canonical_wind_dir, wind_filename)); skipping time series attachment"
                continue
            end
            newtsdata = profile[!, PSY.get_name(d)]
        elseif get_prime_mover_type(d) == PrimeMovers.PVe && canonical_pv_dir !== nothing
            pv_filename =
                market_stage == "dayahead" ? "DAY_AHEAD_pv.csv" : "REAL_TIME_pv.csv"
            profile = DataFrame(CSV.File(joinpath(canonical_pv_dir, pv_filename)))
            if !(PSY.get_name(d) in names(profile))
                @warn "No canonical PV time series column for generator \"$(PSY.get_name(d))\" in $(joinpath(canonical_pv_dir, pv_filename)); skipping time series attachment"
                continue
            end
            newtsdata = profile[!, PSY.get_name(d)]
        else
            profile = DataFrame(
                CSV.File(
                    joinpath(
                        data_dir,
                        "plant_profiles_processed",
                        "$(tstype)/ercot_$(technology)_build-$(weatheryear)_cst.csv",
                    ),
                ),
            )
            newtsdata = profile[
                !,
                namemapping[in([PSY.get_name(d)]).(namemapping.jsonname), :csvname][1],
            ]
        end
        basepower = get_rating(d)
        newtsdata = newtsdata ./ basepower

        for t in 1:length(timestep)
            rtseries = Vector{Float64}()
            datetimeindex = timestep[t]
            if t < DEFAULT_HOURS_PER_YEAR/interval
                rtseries =
                    newtsdata[(interval * (t - 1) + 1):(interval * (t - 1) + horizon)]
            elseif t == ceil(Int, DEFAULT_HOURS_PER_YEAR/interval)
                rtseries = [
                    newtsdata[(interval * (t - 1) + 1):DEFAULT_HOURS_PER_YEAR];
                    newtsdata[1:(horizon - (DEFAULT_HOURS_PER_YEAR - (interval * (t - 1))))]
                ]
            else
                # simply use the end of the previous timeseries as the new start
                new_start =
                    horizon-(
                        DEFAULT_HOURS_PER_YEAR-(
                            interval*(ceil(Int, DEFAULT_HOURS_PER_YEAR/interval)-1)
                        )
                    )
                rtseries = newtsdata[(new_start + (t - ceil(
                    Int,
                    DEFAULT_HOURS_PER_YEAR / interval,
                ) - 1) * interval + 1):(new_start + (t - ceil(
                    Int,
                    DEFAULT_HOURS_PER_YEAR / interval,
                ) - 1) * interval + horizon)]
            end
            push!(revisedts, datetimeindex => rtseries)
        end

        # convert to deterministic time series
        revisedts_deterministic = PSY.Deterministic(;
            name = "max_active_power",
            data = revisedts,
            resolution = Dates.Hour(1),
            scaling_factor_multiplier = get_max_active_power,
        )

        # remove old time series
        # remove_time_series!(sys_MD, Deterministic, d, "max_active_power")
        # add new time series to dataset
        add_time_series!(sys_MD, d, revisedts_deterministic)
    end

    #--------------------------------------------
    # Load Forecasts !!!!!!!!!!!!! CHECK SYSTEM BASE !!!!!!!!!
    #--------------------------------------------
    if canonical_load_dir !== nothing
        system_cfg === nothing &&
            error("system_cfg is required when using canonical_load_dir")
        load_filename = if market_stage == "dayahead"
            "DAY_AHEAD_regional_Load.csv"
        else
            "REAL_TIME_regional_Load.csv"
        end
        raw_profile = DataFrame(CSV.File(joinpath(canonical_load_dir, load_filename))) # already MW
        profile = _canonical_zone_load_frame(system_cfg, raw_profile)
        loadscaler = market_stage == "dayahead" ? loadscaler_da : loadscaler_rt
    elseif market_stage == "dayahead"
        profile=DataFrame(
            CSV.File(
                joinpath(
                    data_dir,
                    "load_forecasts_processed",
                    "preds_$(loadyear)0101_$(scenario)_365days.csv",
                ),
            ),
        ) #in GW; original command: profile=DataFrame(CSV.File(joinpath(data_dir, "Load_Forecast_from_Local", "$(scenario)", "$(loadyear)", "preds_$(weatheryear)0101_365days.csv"))) #in GW
        loadscaler = loadscaler_da
    elseif market_stage == "realtime"
        profile=DataFrame(
            CSV.File(
                joinpath(
                    data_dir,
                    "load_actuals_processed",
                    "sup3rcc_ecearth3_load_gwh_ercot_$(scenario)_e$(loadyear)_w$(weatheryear)_cst.csv",
                ),
            ),
        ) #in GW
        loadscaler = loadscaler_rt
    end

    for d in get_components(PSY_LOADS, sys_MD)
        @info "Processing load: $(get_name(d))"
        # create dictionary
        bus = PSY.get_bus(d)
        zone = PSY.get_area(bus)
        revisedts = DataStructures.SortedDict{DateTime, Vector{Float64}}()

        # Canonical mode builds `profile` with zones.csv's zone_name columns (via
        # _canonical_zone_load_frame), which may differ from the PSY area's own name;
        # resolve through the same zones.csv alias table rather than assuming they match.
        zone_column = if canonical_load_dir !== nothing
            lowercase(get_zone_name(system_cfg, PSY.get_name(zone)))
        else
            lowercase(PSY.get_name(zone))
        end
        newtsdata = profile[!, zone_column]
        baseload = get_max_active_power(d)

        # Get the loads in the zone and caculate the proportion that this load represents
        loads_in_zone =
            PSY.get_components(x -> PSY.get_area(PSY.get_bus(x)) == zone, PSY_LOADS, sys_MD)
        zonal_load_sum = sum(get_max_active_power.(loads_in_zone))
        proportion = baseload / zonal_load_sum

        newtsdata = newtsdata .* proportion
        canonical_load_dir === nothing && (newtsdata = newtsdata .* 1000) # legacy ERCOT files are in GW; canonical load is already MW
        newtsdata = newtsdata ./ loadscaler # scale to system_config's default_rts_load peak
        # TODO: The legacy path may have the same normalization issue unless its
        # load data is already normalized for get_max_active_power. Leave legacy
        # behavior unchanged pending a separate investigation.
        if canonical_load_dir !== nothing
            # Canonical profiles are MW; store dimensionless values because the
            # forecast multiplier supplies this component's maximum MW. Keep the
            # reference-year scaling and growth already present in the input data.
            newtsdata = baseload == 0 ? zero.(newtsdata) : newtsdata ./ baseload
        end

        for t in 1:length(timestep)
            rtseries = Vector{Float64}()
            datetimeindex = timestep[t]
            if t < DEFAULT_HOURS_PER_YEAR/interval
                rtseries =
                    newtsdata[(interval * (t - 1) + 1):(interval * (t - 1) + horizon)]
            elseif t == ceil(Int, DEFAULT_HOURS_PER_YEAR/interval)
                rtseries = [
                    newtsdata[(interval * (t - 1) + 1):DEFAULT_HOURS_PER_YEAR];
                    newtsdata[1:(horizon - (DEFAULT_HOURS_PER_YEAR - (interval * (t - 1))))]
                ]
            else
                # simply use the end of the previous timeseries as the new start
                new_start =
                    horizon-(
                        DEFAULT_HOURS_PER_YEAR-(
                            interval*(ceil(Int, DEFAULT_HOURS_PER_YEAR/interval)-1)
                        )
                    )
                rtseries = newtsdata[(new_start + (t - ceil(
                    Int,
                    DEFAULT_HOURS_PER_YEAR / interval,
                ) - 1) * interval + 1):(new_start + (t - ceil(
                    Int,
                    DEFAULT_HOURS_PER_YEAR / interval,
                ) - 1) * interval + horizon)]
            end
            push!(revisedts, datetimeindex => rtseries)
        end

        # convert to deterministic time series
        revisedts_deterministic = PSY.Deterministic(;
            name = "max_active_power",
            data = revisedts,
            resolution = Dates.Hour(1),
            scaling_factor_multiplier = get_max_active_power,
        )

        # remove old time series
        # remove_time_series!(sys_DA, Deterministic, d, "max_active_power")
        # add new time series to dataset
        add_time_series!(sys_MD, d, revisedts_deterministic)
    end

    #-----------------------------------------------------------------
    # Regulation/reserve time series update
    #-----------------------------------------------------------------
    # Only the raw-data source differs between canonical and legacy mode; both build a
    # product-name -> scaling-factor series map (MW / (requirement * base power), see
    # reserve_requirement_scaling_factors), then share
    # the same forecast-window wraparound/attachment loop below.
    reserve_data = Dict{String, Vector{Float64}}()
    if canonical_reserves_dir !== nothing
        stage_prefix = market_stage == "dayahead" ? "DAY_AHEAD" : "REAL_TIME"
        for d in get_components(Service, sys_MD)
            product = PSY.get_name(d)
            reserve_file =
                _canonical_reserve_file(canonical_reserves_dir, product, stage_prefix)
            if reserve_file === nothing
                @warn "No canonical reserve time series file for service \"$(product)\" in $(canonical_reserves_dir); skipping time series attachment"
                continue
            end
            reserve_data[product] = reserve_requirement_scaling_factors(
                _canonical_daily_hourly_series(reserve_file), d, sys_MD)
        end
    else
        if market_stage == "dayahead"
            regdown_ts = DataFrame(
                CSV.File(
                    joinpath(
                        data_dir,
                        "regulation_reserves",
                        scenario,
                        "DA_regDown_$(scenario)_gmlc$(loadyear).csv",
                    ),
                ),
            ) #in MW; previous command: regdown_ts = DataFrame(CSV.File(joinpath(data_dir, "TS_for_Regulation_Req_Calc", "RegulationTS_Bethany", "DA_regDown_baseline_gmlc$(weatheryear).csv")))
            regup_ts = DataFrame(
                CSV.File(
                    joinpath(
                        data_dir,
                        "regulation_reserves",
                        scenario,
                        "DA_regUp_$(scenario)_gmlc$(loadyear).csv",
                    ),
                ),
            ) #in MW; previous command: regup_ts = DataFrame(CSV.File(joinpath(data_dir, "TS_for_Regulation_Req_Calc", "RegulationTS_Bethany", "DA_regUp_baseline_gmlc$(weatheryear).csv")))
        else
            regdown_ts = DataFrame(
                CSV.File(
                    joinpath(
                        data_dir,
                        "regulation_reserves",
                        scenario,
                        "RT_regDown_$(scenario)_gmlc$(loadyear).csv",
                    ),
                ),
            ) #in MW; previous command: regdown_ts = DataFrame(CSV.File(joinpath(data_dir, "TS_for_Regulation_Req_Calc", "RegulationTS_Bethany", "DA_regDown_baseline_gmlc$(weatheryear).csv")))
            regup_ts = DataFrame(
                CSV.File(
                    joinpath(
                        data_dir,
                        "regulation_reserves",
                        scenario,
                        "RT_regUp_$(scenario)_gmlc$(loadyear).csv",
                    ),
                ),
            ) #in MW; previous command: regup_ts = DataFrame(CSV.File(joinpath(data_dir, "TS_for_Regulation_Req_Calc", "RegulationTS_Bethany", "DA_regUp_baseline_gmlc$(weatheryear).csv")))
        end

        regdown_ts = select!(regdown_ts, Not(:DATETIME))
        regup_ts = select!(regup_ts, Not(:DATETIME))
        regdown_ts[!, "RegDown"] = sum(eachcol(regdown_ts))
        regup_ts[!, "RegUp"] = sum(eachcol(regup_ts))

        for d in
            get_components(x -> PSY.get_name(x) in ["REG_DN", "REG_UP"], Service, sys_MD)
            product = PSY.get_name(d)
            raw = product == "REG_DN" ? regdown_ts[!, "RegDown"] : regup_ts[!, "RegUp"]
            reserve_data[product] = reserve_requirement_scaling_factors(raw, d, sys_MD)
        end
    end

    for d in get_components(Service, sys_MD)
        product = PSY.get_name(d)
        haskey(reserve_data, product) || continue
        newtsdata = reserve_data[product]
        revisedts = DataStructures.SortedDict{DateTime, Vector{Float64}}()

        for t in 1:length(timestep)
            rtseries = Vector{Float64}()
            datetimeindex = timestep[t]
            if t < DEFAULT_HOURS_PER_YEAR/interval
                rtseries =
                    newtsdata[(interval * (t - 1) + 1):(interval * (t - 1) + horizon)]
            elseif t == ceil(Int, DEFAULT_HOURS_PER_YEAR/interval)
                rtseries = [
                    newtsdata[(interval * (t - 1) + 1):DEFAULT_HOURS_PER_YEAR];
                    newtsdata[1:(horizon - (DEFAULT_HOURS_PER_YEAR - (interval * (t - 1))))]
                ]
            else
                # simply use the end of the previous timeseries as the new start
                new_start =
                    horizon-(
                        DEFAULT_HOURS_PER_YEAR-(
                            interval*(ceil(Int, DEFAULT_HOURS_PER_YEAR/interval)-1)
                        )
                    )
                rtseries = newtsdata[(new_start + (t - ceil(
                    Int,
                    DEFAULT_HOURS_PER_YEAR / interval,
                ) - 1) * interval + 1):(new_start + (t - ceil(
                    Int,
                    DEFAULT_HOURS_PER_YEAR / interval,
                ) - 1) * interval + horizon)]
            end
            push!(revisedts, datetimeindex => rtseries)
        end

        # convert to deterministic time series
        revisedts_deterministic = PSY.Deterministic(;
            name = "requirement",
            data = revisedts,
            resolution = Dates.Hour(1),
            scaling_factor_multiplier = get_requirement,
        )

        # remove old time series
        # remove_time_series!(sys_MD, Deterministic, d, "requirement")
        # add new time series to dataset
        add_time_series!(sys_MD, d, revisedts_deterministic)
    end

    # Add outage supplemental attributes and time series
    add_outages_to_system!(sys_MD, outages_dir, dates)

    PSY.set_units_base_system!(sys_MD, PSY.IS.UnitSystem.SYSTEM_BASE)
    to_json(sys_MD, output_file; force = true)

    number_of_forecast = get_forecast_window_count(sys_MD)
    if first_stage
        open(first_stage_number_of_forecast_filename, "w") do file
            write(first_stage_number_of_forecast_filename, string(number_of_forecast))
        end
    end

    return
end

function create_sys_w_updated_ts_ny(
    data_dir::String,
    initial_sys::PSY.System,
    weatheryear::Int64,
    loadyear::Int64,
    market_stage::String, # dayahead, realtime
    scenario::String,
    loadscaler_base::Float64, #GW
    horizon::Int64, # hours
    interval::Int64, # hours
    output_file::String,
    first_stage::Bool = false,
    first_stage_horizon::Union{Nothing, Integer} = nothing, # hour (only need input if first_stage is false)
    first_stage_interval::Union{Nothing, Integer} = nothing, # hour (only need input if first_stage is false)
    first_stage_number_of_forecast_filename::Union{Nothing, String} = nothing, # (only need input if first_stage is false)
)
    sys_MD = initial_sys
    PSY.set_units_base_system!(sys_MD, PSY.IS.UnitSystem.SYSTEM_BASE)
    to_json(sys_MD, output_file; force = true)

    return
end

"""
Logs what SiennaPRASInterface will read from a PRAS PSY system: year-1 load (peak, energy) and
wind/solar/hydro capacity, as MW, and how many of their `max_active_power` series carry a
scaling multiplier. SPI reads series without a multiplier as raw MW, so normalized data
without one shows up as ~1 MW per device. The system's units setting is left unchanged.
"""
function _log_PRAS_sys_summary(sys::PSY.System, label::AbstractString)
    units = PSY.get_units_base(sys)
    PSY.set_units_base_system!(sys, PSY.IS.UnitSystem.NATURAL_UNITS)
    try
        groups = (
            ("load", collect(PSY.get_components(PSY_LOADS, sys))),
            (
                "wind/solar/hydro",
                collect(
                    PSY.get_components(
                        x -> PSY.get_prime_mover_type(x) in
                             [PrimeMovers.PVe, PrimeMovers.WT, PrimeMovers.HY],
                        PSY.Generator,
                        sys,
                    ),
                ),
            ),
        )
        lines = String[]
        missing_multiplier = 0
        for (kind, devices) in groups
            total = zeros(Float64, DEFAULT_HOURS_PER_YEAR)
            n_ts = 0
            n_mult = 0
            for d in devices
                PSY.has_time_series(d, PSY.SingleTimeSeries, "max_active_power") || continue
                ts = PSY.get_time_series(PSY.SingleTimeSeries, d, "max_active_power")
                n_ts += 1
                isnothing(PSY.IS.get_scaling_factor_multiplier(ts)) || (n_mult += 1)
                # Values as SPI reads them: multiplied by the stored multiplier, if any
                total .+= PSY.get_time_series_values(
                    PSY.SingleTimeSeries,
                    d,
                    "max_active_power";
                    len = DEFAULT_HOURS_PER_YEAR,
                )
            end
            missing_multiplier += n_ts - n_mult
            push!(
                lines,
                "  $(kind): $(length(devices)) devices, $(n_ts) max_active_power series " *
                "($(n_mult) with scaling multiplier); year 1 peak $(round(maximum(total) / 1e3; digits = 1)) GW, " *
                "mean $(round(sum(total) / DEFAULT_HOURS_PER_YEAR / 1e3; digits = 1)) GW, " *
                "energy $(round(sum(total) / 1e6; digits = 1)) TWh",
            )
        end
        thermal = sum(
            (PSY.get_max_active_power(g) for g in PSY.get_components(PSY.ThermalGen, sys));
            init = 0.0,
        )
        storage = sum(
            (
                PSY.get_output_active_power_limits(s).max for
                s in PSY.get_components(PSY.Storage, sys)
            );
            init = 0.0,
        )
        push!(
            lines,
            "  thermal $(round(thermal / 1e3; digits = 1)) GW, storage discharge $(round(storage / 1e3; digits = 1)) GW",
        )
        @info "PRAS system summary ($(label)):\n" * join(lines, "\n")
        if missing_multiplier > 0
            @warn "$(missing_multiplier) load/wind/solar/hydro max_active_power series in the PRAS system have no scaling multiplier; SiennaPRASInterface reads them as raw MW ($(label))."
        end
    finally
        PSY.set_units_base_system!(sys, units)
    end
    return
end

function create_PRAS_sys_json(
    sys_EDs::Vector{PSY.System},
    output_file::String,
    outages_dir::Union{Nothing, String} = nothing,
)
    sys_PRAS = deepcopy(first(sys_EDs))

    start_datetime_PRAS = PSY.get_forecast_initial_timestamp(sys_PRAS)
    sys_PRAS_res = PSY.get_time_series_resolutions(sys_PRAS)[1]
    sys_PRAS_interval = Int(PSY.get_forecast_interval(sys_PRAS).value / sys_PRAS_res.value)
    sys_PRAS_horizon = Int(PSY.get_forecast_horizon(sys_PRAS).value / sys_PRAS_res.value)
    finish_datetime_PRAS =
        start_datetime_PRAS +
        Dates.Hour(DEFAULT_HOURS_PER_YEAR * sys_PRAS_res * length(sys_EDs) - sys_PRAS_res)

    timestep = StepRange(
        start_datetime_PRAS,
        sys_PRAS_res * sys_PRAS_interval,
        finish_datetime_PRAS,
    )

    ts_objects = Dict{String, Any}()
    ts_objects["gens"] = collect(
        PSY.get_components(
            x ->
                has_time_series(x, Deterministic) && PSY.get_prime_mover_type(x) in
                [PrimeMovers.PVe, PrimeMovers.WT, PrimeMovers.HY],
            Generator,
            sys_PRAS,
        ),
    )
    ts_objects["loads"] = collect(
        PSY.get_components(x -> has_time_series(x, Deterministic), PSY_LOADS, sys_PRAS),
    )

    for (key, devices) in ts_objects
        for component_PRAS in devices
            name = PSY.get_name(component_PRAS)
            reconstruct_single_ts = Float64[]
            for sys in sys_EDs
                component = first(PSY.get_components_by_name(PSY.Device, sys, name))
                forecast = PSY.get_time_series(Deterministic, component, "max_active_power")
                weather_year = Dates.year(first(keys(forecast.data)))
                for (key, value) in forecast.data
                    if Dates.year(key) == weather_year
                        append!(reconstruct_single_ts, value[1:sys_PRAS_interval])
                    end
                end
            end
            # append!(reconstruct_single_ts, reconstruct_single_ts[1:sys_PRAS_horizon - 1])
            # dates = range(DateTime("2018-01-01T00:00:00"), step = sys_PRAS_res, length = length(timestep) + sys_PRAS_horizon - 1)
            dates = range(SIM_START_DATE; step = sys_PRAS_res, length = length(timestep))
            data = TS.TimeArray(dates, reconstruct_single_ts)
            single_time_series = SingleTimeSeries(
                "max_active_power",
                data;
                scaling_factor_multiplier = get_max_active_power,
            )
            add_time_series!(sys_PRAS, component_PRAS, single_time_series)
        end
    end

    services = collect(
        PSY.get_components(
            x -> PSY.get_name(x) in ["Reg_Down", "Reg_Up"],
            Service,
            sys_PRAS,
        ),
    )
    for service_PRAS in services
        name = PSY.get_name(service_PRAS)
        reconstruct_single_ts = Float64[]
        for sys in sys_EDs
            service = first(PSY.get_components_by_name(PSY.Service, sys, name))
            forecast = PSY.get_time_series(Deterministic, service, "requirement")
            weather_year = Dates.year(first(keys(forecast.data)))
            for (key, value) in forecast.data
                if Dates.year(key) == weather_year
                    append!(reconstruct_single_ts, value[1:sys_PRAS_interval])
                end
            end
        end
        # append!(reconstruct_single_ts, reconstruct_single_ts[1:sys_PRAS_horizon - 1])
        # dates = range(DateTime("2018-01-01T00:00:00"), step = sys_PRAS_res, length = length(timestep) + sys_PRAS_horizon - 1)
        dates = range(SIM_START_DATE; step = sys_PRAS_res, length = length(timestep))
        data = TS.TimeArray(dates, reconstruct_single_ts)
        single_time_series = SingleTimeSeries("requirement", data)
        add_time_series!(sys_PRAS, service_PRAS, single_time_series)
    end
    remove_time_series!(sys_PRAS, Deterministic)
    remove_time_series!(sys_PRAS, DeterministicSingleTimeSeries)

    for (key, devices) in ts_objects
        for component in devices
            revisedts = DataStructures.SortedDict{DateTime, Vector{Float64}}()
            newtsdata = values(
                get_time_series(SingleTimeSeries, component, "max_active_power").data,
            )

            for t in 1:(length(timestep) - 1)
                rtseries=Vector{Float64}()
                datetimeindex = timestep[t]
                rtseries =
                    newtsdata[(sys_PRAS_interval * (t - 1) + 1):(sys_PRAS_interval * (t - 1) + sys_PRAS_horizon)]
                push!(revisedts, datetimeindex => rtseries)
            end

            # convert to deterministic time series
            revisedts_deterministic = PSY.Deterministic(;
                name = "max_active_power",
                data = revisedts,
                resolution = Dates.Hour(1),
                scaling_factor_multiplier = get_max_active_power,
            )

            add_time_series!(sys_PRAS, component, revisedts_deterministic)
        end
    end

    for service in services
        revisedts = DataStructures.SortedDict{DateTime, Vector{Float64}}()
        newtsdata = values(get_time_series(SingleTimeSeries, service, "requirement").data)

        for t in 1:(length(timestep) - 1)
            rtseries=Vector{Float64}()
            datetimeindex = timestep[t]
            rtseries =
                newtsdata[(sys_PRAS_interval * (t - 1) + 1):(sys_PRAS_interval * (t - 1) + sys_PRAS_horizon)]
            push!(revisedts, datetimeindex => rtseries)
        end

        # convert to deterministic time series
        revisedts_deterministic = PSY.Deterministic(;
            name = "requirement",
            data = revisedts,
            resolution = Dates.Hour(1),
            scaling_factor_multiplier = get_requirement,
        )

        add_time_series!(sys_PRAS, service, revisedts_deterministic)
    end

    remove_time_series!(sys_PRAS, Deterministic)

    # sys_PRAS was deepcopied from an ED system that already has GeometricDistributionForcedOutage
    # supplemental attributes (with single-year time series) embedded. Strip them here at the
    # call site before re-adding with the full multi-year PRAS date range.
    # Note: remove_supplemental_attribute! calls prepare_for_removal! which clears time series too.
    for comp in PSY.get_components(PSY.Generator, sys_PRAS)
        for attr in collect(
            PSY.get_supplemental_attributes(PSY.GeometricDistributionForcedOutage, comp),
        )
            PSY.remove_supplemental_attribute!(sys_PRAS, comp, attr)
        end
    end
    for comp in PSY.get_components(PSY.Storage, sys_PRAS)
        for attr in collect(
            PSY.get_supplemental_attributes(PSY.GeometricDistributionForcedOutage, comp),
        )
            PSY.remove_supplemental_attribute!(sys_PRAS, comp, attr)
        end
    end

    dates = range(SIM_START_DATE; step = sys_PRAS_res, length = length(timestep))
    add_outages_to_system!(sys_PRAS, outages_dir, dates)

    to_json(sys_PRAS, output_file; force = true)

    return
end

function create_PRAS_sys_NY_json(
    sys_EDs::Vector{PSY.System},
    output_file::String,
)
    sys_PRAS = deepcopy(first(sys_EDs))

    first_ts_temp_PRAS = first(PSY.get_time_series_multiple(sys_PRAS))
    start_datetime_PRAS = PSY.IS.get_initial_timestamp(first_ts_temp_PRAS)
    sys_PRAS_res = PSY.get_time_series_resolutions(sys_PRAS)[1]
    finish_datetime_PRAS =
        start_datetime_PRAS +
        Dates.Hour(DEFAULT_HOURS_PER_YEAR * sys_PRAS_res * length(sys_EDs) - sys_PRAS_res)
    timestep = StepRange(start_datetime_PRAS, sys_PRAS_res, finish_datetime_PRAS)

    ts_objects = Dict{String, Any}()

    # ts_objects["gens"] = collect(PSY.get_components(x -> PSY.get_prime_mover_type(x) in [PrimeMovers.PVe, PrimeMovers.WT, PrimeMovers.HY], Generator, sys_PRAS))
    ts_objects["gens"] = collect(
        PSY.get_components(x -> PSY.has_time_series(x) == true, Generator, sys_PRAS),
    )
    ts_objects["loads"] = collect(PSY.get_components(PSY_LOADS, sys_PRAS))

    for (key, devices) in ts_objects
        if key == "gens"
            ts_name = "fuel_cost"
        elseif key == "loads"
            ts_name = "max_active_power"
        end

        for component_PRAS in devices
            name = PSY.get_name(component_PRAS)
            reconstruct_single_ts = Float64[]
            for sys in sys_EDs
                component = first(PSY.get_components_by_name(PSY.Device, sys, name))
                ts_year = PSY.get_time_series(SingleTimeSeries, component, ts_name)
                append!(reconstruct_single_ts, values(ts_year.data))
            end
            dates = timestep
            data = TS.TimeArray(dates, reconstruct_single_ts)
            single_time_series = SingleTimeSeries(ts_name, data)
            remove_time_series!(sys_PRAS, SingleTimeSeries, component_PRAS, ts_name)
            add_time_series!(sys_PRAS, component_PRAS, single_time_series)
        end
    end

    to_json(sys_PRAS, output_file; force = true)

    return
end

function fix_multistart_cost_curves!(sys::PSY.System)
    base_power = PSY.get_base_power(sys)
    for unit in PSY.get_components(PSY.ThermalMultiStart, sys)
        cost = PSY.get_operation_cost(unit)
        vc = PSY.get_variable(cost)
        curve = PSY.get_value_curve(vc)
        pmax_mw = PSY.get_active_power_limits(unit).max * base_power

        if curve isa PSY.PiecewisePointCurve
            points = PSY.get_points(curve)
            if points[end].x < pmax_mw
                # @warn "$(PSY.get_name(unit)): PiecewisePointCurve ends at $(points[end].x) MW < Pmax $(pmax_mw) MW — extending"
                slope = points[end].x > 0 ? points[end].y / points[end].x : 1.0
                new_points = vcat(points, [(x = pmax_mw, y = pmax_mw * slope)])
                new_curve = PSY.PiecewisePointCurve(new_points)
                new_vc =
                    PSY.CostCurve(new_curve, PSY.get_power_units(vc), PSY.get_vom_cost(vc))
                PSY.set_operation_cost!(
                    unit,
                    PSY.ThermalGenerationCost(
                        new_vc, PSY.get_fixed(cost), PSY.get_start_up(cost),
                        PSY.get_shut_down(cost),
                    ),
                )
            end

        elseif curve isa PSY.PiecewiseIncrementalCurve
            x_coords = PSY.get_x_coords(curve)
            if x_coords[end] < pmax_mw - 1e-3 # allow small numerical tolerance
                # @warn "$(PSY.get_name(unit)): PiecewiseIncrementalCurve ends at $(x_coords[end]) MW < Pmax $(pmax_mw) MW — extending"
                slopes = PSY.get_slopes(curve)
                new_x = vcat(x_coords, pmax_mw)
                new_slopes = vcat(slopes, slopes[end])  # extend with last slope
                new_curve = PSY.PiecewiseIncrementalCurve(
                    PSY.get_initial_input(curve), new_x, new_slopes,
                )
                new_vc =
                    PSY.CostCurve(new_curve, PSY.get_power_units(vc), PSY.get_vom_cost(vc))
                PSY.set_operation_cost!(
                    unit,
                    PSY.ThermalGenerationCost(
                        new_vc, PSY.get_fixed(cost), PSY.get_start_up(cost),
                        PSY.get_shut_down(cost),
                    ),
                )
            end
        else
        end
    end
end
