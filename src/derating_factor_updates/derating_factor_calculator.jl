"""
function for ifelse elementwise treatment
"""
function elementwise_ifelse(x, y)
    if x <= 0
        z = x
    else
        z = y
    end
    return z
end

"""
Calculates raw (unscaled) capacity credit values for existing and new renewable generation
and storage using the top-N net-load-hour methodology, then writes them to
`derating_dict.csv`. Per-type scalars are applied later in `update_derating_factor!`.
"""
function calculate_derating_data(simulation::Union{AgentSimulation, AgentSimulationData},
    simulation_dir::String,
    scenario::String,
    iteration_year::Int64,
    active_projects::Vector{Project},
    marginal_cc::Bool,
    timeseries_data_dir::String)
    @info "Calculating derating data using top net load hour methodology - iteration year: $(iteration_year), scenario: $(scenario)"
    cap_mkt_params = read_data(joinpath(simulation_dir, "markets_data", "Capacity.csv"))

    renewable_existing =
        filter(p -> typeof(p) == RenewableGenEMIS{Existing}, active_projects)
    renewable_options = filter(p -> typeof(p) == RenewableGenEMIS{Option}, active_projects)

    zones = unique(get_zone.(get_tech.(renewable_existing)))
    types = unique(get_type.(get_tech.(renewable_existing)))

    extract_year(str) = parse(Int, split(str, "_")[end])

    simulation_years = get_total_horizon(get_case(simulation))

    load_n_vg_data = vcat(
        [
            read_data(
                joinpath(
                    timeseries_data_dir,
                    scenario,
                    "sim_year_$(sim_year)",
                    "Net Load Data",
                    "load_n_vg_data_rt.csv",
                ),
            ) for sim_year in 1:simulation_years
        ]...,
    )
    availability_data =
        get_availability_df(timeseries_data_dir, scenario, simulation_years, "REAL_TIME")

    num_hours = DataFrames.nrow(load_n_vg_data)
    num_top_hours = cap_mkt_params.num_top_hours[1] * simulation_years

    existing_vg_power = zeros(num_hours)

    load = vec(sum(Matrix(load_n_vg_data[:, r"load"]); dims = 2))

    load_n_vg_cols = Set(names(load_n_vg_data))
    missing_cols =
        [get_name(g) for g in renewable_existing if !(get_name(g) in load_n_vg_cols)]
    if !isempty(missing_cols)
        @warn "calculate_derating_data (year=$iteration_year, scenario=$scenario): columns missing from net-load CSV: $missing_cols"
    end
    for g in renewable_existing
        existing_vg_power += load_n_vg_data[!, get_name(g)]
    end

    net_load_df = load_n_vg_data[:, 1:4]
    net_load_df[:, "net_load"] = load - existing_vg_power

    net_load_sorted_df = deepcopy(DataFrames.sort(net_load_df, "net_load"; rev = true))

    derating_factors = read_data(
        joinpath(
            simulation_dir,
            "markets_data",
            "derating_data",
            scenario,
            "derating_dict.csv",
        ),
    )

    type_zone_max_cap = Dict{String, Float64}()
    for zone in zones
        for type in types
            type_zone_id = "$(type)_$(zone)"
            type_zone_max_cap[type_zone_id] = 0.0
            net_load_df[:, "net_load_w/o_existing_$(type_zone_id)"] =
                deepcopy(net_load_df[:, "net_load"])
            for g in renewable_existing
                gen_name = get_name(g)
                tech = get_tech(g)
                if "$(get_type(tech))_$(get_zone(tech))" == type_zone_id
                    net_load_df[:, "net_load_w/o_existing_$(type_zone_id)"] +=
                        load_n_vg_data[:, gen_name]
                    type_zone_max_cap[type_zone_id] += get_maxcap(g)
                end
            end
        end
    end

    for zone in zones
        for type in types
            type_zone_id = "$(type)_$(zone)"
            gen_sorted_df = deepcopy(
                DataFrames.sort(
                    net_load_df,
                    "net_load_w/o_existing_$(type_zone_id)";
                    rev = true,
                ),
            )

            load_reduction =
                gen_sorted_df[1:num_top_hours, "net_load_w/o_existing_$(type_zone_id)"] -
                gen_sorted_df[1:num_top_hours, "net_load"]
            derating_factors[:, "existing_$(type_zone_id)"] .= min(
                sum(load_reduction) / type_zone_max_cap[type_zone_id] /
                num_top_hours,
                1.0,
            )
        end
    end

    for g in renewable_options
        gen_name = get_name(g)
        tech = get_tech(g)
        type_zone_id = "$(get_type(tech))_$(get_zone(tech))"
        gen_cap = get_maxcap(g)

        net_load_df[:, "net_load_with_$(gen_name)"] = deepcopy(
            net_load_df[:, "net_load"] - availability_data[:, "$(type_zone_id)"] * gen_cap,
        )
        gen_sorted_df =
            deepcopy(DataFrames.sort(net_load_df, "net_load_with_$(gen_name)"; rev = true))

        load_reduction =
            net_load_sorted_df[1:num_top_hours, "net_load"] -
            gen_sorted_df[1:num_top_hours, "net_load_with_$(gen_name)"]

        derating_factors[:, "new_$(type_zone_id)"] .=
            min(sum(load_reduction) / gen_cap / num_top_hours, 1.0)
    end

    # Storage CC script
    stor_buffer_minutes = cap_mkt_params.stor_buffer_minutes[1]
    all_battery_existing = filter(p -> typeof(p) == BatteryEMIS{Existing}, active_projects)
    all_battery_options = filter(p -> typeof(p) == BatteryEMIS{Option}, active_projects)

    # Define a dictionary to store batteries with their corresponding storage durations
    existing_storage_duration_dict = Dict{Int, Vector{BatteryEMIS{Existing}}}()
    option_storage_duration_dict = Dict{Int, Vector{BatteryEMIS{Option}}}()

    # Iterate over each existing battery
    for battery in all_battery_existing
        stor_duration =
            Int(round(get_storage_capacity(get_tech(battery))[:max] / get_maxcap(battery)))
        if haskey(existing_storage_duration_dict, stor_duration)
            push!(existing_storage_duration_dict[stor_duration], battery)
        else
            existing_storage_duration_dict[stor_duration] = [battery]
        end
    end

    # Iterate over each option battery
    for battery in all_battery_options
        stor_duration =
            Int(round(get_storage_capacity(get_tech(battery))[:max] / get_maxcap(battery)))
        if haskey(option_storage_duration_dict, stor_duration)
            push!(option_storage_duration_dict[stor_duration], battery)
        else
            option_storage_duration_dict[stor_duration] = [battery]
        end
    end

    peak_reductions_existing = Dict(
        sd => sum(get_maxcap.(existing_storage_duration_dict[sd])) for
        sd in keys(existing_storage_duration_dict)
    )
    init_CC = Dict(
        sd => derating_factors[1, "STOR_$sd"] for
        sd in keys(existing_storage_duration_dict)
    )

    function calculate_average_storage_cc(
        stor_duration::Int64,
        peak_reductions_existing::Dict{Int64, Float64},
        init_CC::Dict{Int64, Float64},
        average_efficiency::Float64,
        net_load_df::DataFrame,
        num_hours::Int64,
        stor_buffer_minutes::Int64,
    )
        inc = 1 #set to 1 for system-wide, but will need to be replaced with zonal level array if/when convert to zonal

        peak_reduction = peak_reductions_existing[stor_duration]

        max_demands =
            repeat([maximum(net_load_df[:, "net_load"]) - peak_reduction], num_hours)

        batt_powers = repeat([peak_reduction], num_hours)

        poss_charges = min.(
            batt_powers .* average_efficiency,
            (max_demands - net_load_df[:, "net_load"]) .* average_efficiency,
        )

        necessary_discharges = (max_demands - net_load_df[:, "net_load"])

        poss_batt_changes = zeros(size(necessary_discharges)[1])
        for n in collect(1:1:size(necessary_discharges)[1])
            poss_batt_changes[n] =
                elementwise_ifelse(necessary_discharges[n], poss_charges[n])
        end

        batt_e_level = zeros((inc, num_hours))
        batt_e_level[1] = min(poss_batt_changes[1], 0)
        for n in collect(2:1:num_hours)
            batt_e_level[n] = batt_e_level[n - 1] + poss_batt_changes[n]
            batt_e_level[n] = min(batt_e_level[n], 0.0)
        end

        required_MWhs = -minimum(batt_e_level)

        # This line of code will implement a buffer on all storage duration
        # requirements, i.e. if the stor_buffer_minutes is set to 60 minutes
        # then a 2-hour peak would be served by a 3-hour device, a 3-hour peak
        # by a 4-hour device, etc.

        stor_buffer_hrs = stor_buffer_minutes / 60
        required_MWhs = required_MWhs + (batt_powers[1] * stor_buffer_hrs)[1]
        stor_CC = peak_reduction * stor_duration / required_MWhs
        stor_CC = min(stor_CC, 1.0)

        return stor_CC
    end

    function calculate_marginal_storage_cc(
        stor_duration::Int64,
        peak_reductions_existing::Dict{Int64, Float64},
        peak_reduction_new::Float64,
        init_CC::Union{Dict{Any, Any}, Dict{Int64, Float64}},
        average_efficiency::Float64,
        net_load_df::DataFrame,
        num_hours::Int64,
        stor_buffer_minutes::Int64,
    )
        inc = 1 #set to 1 for system-wide, but will need to be replaced with zonal level array if/when convert to zon

        existing_peak_reduction = sum(values(peak_reductions_existing))

        max_demands = repeat(
            [maximum(net_load_df[:, "net_load"]) - existing_peak_reduction],
            num_hours,
        )

        batt_powers = repeat([peak_reduction_new], num_hours)

        poss_charges = min.(
            batt_powers .* average_efficiency,
            (max_demands - net_load_df[:, "net_load"]) .* average_efficiency,
        )

        necessary_discharges = (max_demands - net_load_df[:, "net_load"])

        poss_batt_changes = zeros(size(necessary_discharges)[1])
        for n in collect(1:1:size(necessary_discharges)[1])
            poss_batt_changes[n] =
                elementwise_ifelse(necessary_discharges[n], poss_charges[n])
        end

        batt_e_level = zeros((inc, num_hours))
        batt_e_level[1] = min(poss_batt_changes[1], 0)
        for n in collect(2:1:num_hours)
            batt_e_level[n] = batt_e_level[n - 1] + poss_batt_changes[n]
            batt_e_level[n] = min(batt_e_level[n], 0.0)
        end

        required_MWhs = -minimum(batt_e_level)

        # This line of code will implement a buffer on all storage duration
        # requirements, i.e. if the stor_buffer_minutes is set to 60 minutes
        # then a 2-hour peak would be served by a 3-hour device, a 3-hour peak
        # by a 4-hour device, etc.

        stor_buffer_hrs = stor_buffer_minutes / 60
        required_MWhs = required_MWhs + (batt_powers[1] * stor_buffer_hrs)[1]
        stor_CC = peak_reduction_new * stor_duration / required_MWhs
        stor_CC = min(stor_CC, 1.0)

        return stor_CC
    end

    for (stor_duration, battery_existing) in existing_storage_duration_dict
        efficiencies = get_efficiency.(get_tech.(battery_existing))
        average_efficiency =
            (
                mean([eff.in for eff in efficiencies]) +
                mean([eff.out for eff in efficiencies])
            ) / 2

        stor_CC = calculate_average_storage_cc(
            stor_duration,
            peak_reductions_existing,
            init_CC,
            average_efficiency,
            net_load_df,
            num_hours,
            stor_buffer_minutes,
        )

        derating_factors[:, "existing_STOR_$(stor_duration)"] .= stor_CC
    end

    if marginal_cc
        for (stor_duration, battery_option) in option_storage_duration_dict
            efficiencies = get_efficiency.(get_tech.(battery_option))
            average_efficiency =
                (
                    mean([eff.in for eff in efficiencies]) +
                    mean([eff.out for eff in efficiencies])
                ) / 2
            peak_reduction_new = sum(get_maxcap.(battery_option))
            stor_CC = calculate_marginal_storage_cc(
                stor_duration,
                peak_reductions_existing,
                peak_reduction_new,
                init_CC,
                average_efficiency,
                net_load_df,
                num_hours,
                stor_buffer_minutes,
            )
            derating_factors[:, "new_STOR_$(stor_duration)"] .= stor_CC
        end
    else
        for (stor_duration, battery_option) in option_storage_duration_dict
            if "existing_STOR_$(stor_duration)" in names(derating_factors)
                derating_factors[:, "new_STOR_$(stor_duration)"] .=
                    derating_factors[:, "existing_STOR_$(stor_duration)"]
            else
                derating_factors[:, "new_STOR_$(stor_duration)"] .=
                    derating_factors[:, "STOR_$(stor_duration)"]
            end
        end
    end

    write_data(
        joinpath(simulation_dir, "markets_data", "derating_data", scenario),
        "derating_dict.csv",
        derating_factors,
    )
    return
end

"""
Deepcopy base_system, remove all projects in projects_to_remove via
remove_system_component!, and return the resulting PRAS.SystemModel.
The intermediate PSY system is freed at function return, reducing peak memory
before any subsequent PRAS.assess call.
"""
function build_pruned_pras_system(
    base_system::PSY.System,
    projects_to_remove::AbstractVector{<:Project},
)::PRAS.SystemModel
    pruned_sys = deepcopy(base_system)
    for project in projects_to_remove
        remove_system_component!(pruned_sys, project)
    end
    return make_pras_system_spi(
        pruned_sys,
        PSY.Area,
        nothing;
        copper_plate = false,
        copy_system = false,
    )
end

"""
Deepcopy base_system, add all projects in projects_to_add via
add_capacity_market_project!, and return the resulting PRAS.SystemModel.
The caller is responsible for pre-configuring projects (deepcopy, set_name!, etc.)
before passing them. The intermediate PSY system is freed at function return,
reducing peak memory before any subsequent PRAS.assess call.
"""
function build_augmented_pras_system(
    base_system::PSY.System,
    projects_to_add::AbstractVector{<:Project},
    simulation_dir::String,
    scenario::String,
    capacity_market_year::Int64,
    rt_resolution,
    simulation_years,
    timeseries_data_dir::String,
    availability_df_rt::DataFrame,
)::PRAS.SystemModel
    augmented_sys = deepcopy(base_system)
    for project in projects_to_add
        add_capacity_market_project!(
            augmented_sys,
            project,
            simulation_dir,
            scenario,
            capacity_market_year,
            rt_resolution,
            simulation_years,
            timeseries_data_dir,
            availability_df_rt,
        )
    end
    return make_pras_system_spi(
        augmented_sys,
        PSY.Area,
        nothing;
        copper_plate = false,
        copy_system = false,
    )
end

const MRI_PERFECT_CATEGORY = "MRI_perfect"

"""
Counts and wall-clock time of the PRAS assessments run during one call to
`calculate_derating_factors`, split into accreditation (ELCC/EFC) and shortfall (MRI) calls.
Reset at the start of each call and logged at the end, so ELCC and MRI runs can be compared.
"""
mutable struct PRASCallStats
    accreditation_calls::Int
    accreditation_seconds::Float64
    shortfall_calls::Int
    shortfall_seconds::Float64
end

PRASCallStats() = PRASCallStats(0, 0.0, 0, 0.0)

const PRAS_CALL_STATS = PRASCallStats()

function reset_pras_call_stats!()
    PRAS_CALL_STATS.accreditation_calls = 0
    PRAS_CALL_STATS.accreditation_seconds = 0.0
    PRAS_CALL_STATS.shortfall_calls = 0
    PRAS_CALL_STATS.shortfall_seconds = 0.0
    return
end

"""
Runs a PRAS ELCC/EFC accreditation for one resource group and returns the capacity
credit as a fraction of the group's nameplate `capacity` (MW).
"""
function pras_group_credit(
    accreditation,
    ra_metric,
    base_system::PRAS.SystemModel,
    augmented_system::PRAS.SystemModel,
    capacity::Real,
    regional_load_shares,
)
    cc_result, elapsed = @timed PRAS.assess(
        base_system,
        augmented_system,
        accreditation{ra_metric}(Int(ceil(capacity)), regional_load_shares),
        PRAS.SequentialMonteCarlo(;
            samples = PRAS_N_SAMPLES,
            seed = PRAS_MONTE_CARLO_SEED,
        ),
    )
    PRAS_CALL_STATS.accreditation_calls += 1
    PRAS_CALL_STATS.accreditation_seconds += elapsed
    cc_lower, cc_upper = extrema(cc_result)
    return (cc_lower + cc_upper) / (2 * capacity)
end

"""
Runs one PRAS shortfall assessment and returns the system-wide `ra_metric`
(`PRAS.LOLE` or `PRAS.EUE`) as a PRAS metric holding the estimate and its standard error.
"""
function assess_reliability_metric(pras_system::PRAS.SystemModel, ra_metric)
    results, elapsed = @timed PRAS.assess(
        pras_system,
        PRAS.SequentialMonteCarlo(;
            samples = PRAS_N_SAMPLES,
            seed = PRAS_MONTE_CARLO_SEED,
        ),
        PRAS.Shortfall(),
    )
    PRAS_CALL_STATS.shortfall_calls += 1
    PRAS_CALL_STATS.shortfall_seconds += elapsed
    shortfall = first(results)
    return ra_metric(shortfall)
end

"""
Returns a copy of `sys` with perfectly available firm capacity added in each region of
`area_mw` (region name => MW). Perfect capacity never has a forced outage and is available
in every timestep. Capacity is rounded to whole MW; regions with no capacity are skipped.
"""
function add_perfect_capacity(
    sys::PRAS.SystemModel{N, L, T, P, E},
    area_mw::AbstractDict{String, <:Real},
) where {N, L, T, P, E}
    region_names = sys.regions.names
    unknown_regions = setdiff(collect(keys(area_mw)), region_names)
    isempty(unknown_regions) ||
        error("Perfect capacity requested in unknown PRAS regions: $(unknown_regions)")

    gens = sys.generators
    perfect_mw = [round(Int, get(area_mw, region, 0.0)) for region in region_names]
    n_new = length(gens) + count(>(0), perfect_mw)

    # Fill preallocated matrices region by region: one full copy instead of several.
    names = String[]
    categories = String[]
    capacity = Matrix{Int}(undef, n_new, N)
    outage = Matrix{Float64}(undef, n_new, N)
    recovery = Matrix{Float64}(undef, n_new, N)
    region_idxs = UnitRange{Int}[]
    row = 0

    for (r, region) in enumerate(region_names)
        first_idx = row + 1
        old_idxs = sys.region_gen_idxs[r]
        if !isempty(old_idxs)
            new_rows = (row + 1):(row + length(old_idxs))
            append!(names, view(gens.names, old_idxs))
            append!(categories, view(gens.categories, old_idxs))
            capacity[new_rows, :] .= view(gens.capacity, old_idxs, :)
            outage[new_rows, :] .= view(gens.λ, old_idxs, :)
            recovery[new_rows, :] .= view(gens.μ, old_idxs, :)
            row += length(old_idxs)
        end
        if perfect_mw[r] > 0
            row += 1
            push!(names, "MRI_perfect_$(region)")
            push!(categories, MRI_PERFECT_CATEGORY)
            capacity[row, :] .= perfect_mw[r]
            outage[row, :] .= 0.0
            recovery[row, :] .= 1.0
        end
        push!(region_idxs, first_idx:row)
    end

    generators = PRAS.Generators{N, L, T, P}(names, categories, capacity, outage, recovery)

    return PRAS.SystemModel(
        sys.regions,
        sys.interfaces,
        generators,
        region_idxs,
        sys.storages,
        sys.region_stor_idxs,
        sys.generatorstorages,
        sys.region_genstor_idxs,
        sys.demandresponses,
        sys.region_dr_idxs,
        sys.lines,
        sys.interface_line_idxs,
        sys.timestamps,
        sys.attrs,
    )
end

"""
Sums the nameplate MW of `projects` by PRAS region (the PSY area of each project's bus,
matched by bus number or name). Projects whose bus cannot be matched to an area are
spread over all regions in proportion to `regional_load_shares`.
"""
function group_area_capacity(
    sys::PSY.System,
    projects::AbstractVector{<:Project},
    regional_load_shares,
)
    # One pass over the buses instead of one search per project.
    bus_area = Dict{String, String}()
    for bus in PSY.get_components(PSY.Bus, sys)
        area = PSY.get_area(bus)
        isnothing(area) && continue
        area_name = PSY.get_name(area)
        get!(bus_area, string(PSY.get_number(bus)), area_name)
        get!(bus_area, PSY.get_name(bus), area_name)
    end

    area_mw = Dict{String, Float64}()
    unplaced_mw = 0.0
    for project in projects
        area_name = get(bus_area, get_bus(get_tech(project)), nothing)
        if isnothing(area_name)
            unplaced_mw += get_maxcap(project)
        else
            area_mw[area_name] = get(area_mw, area_name, 0.0) + get_maxcap(project)
        end
    end
    if unplaced_mw > 0
        @warn "MRI: could not match every project bus to an area; spreading $(unplaced_mw) MW of perfect capacity by regional load share."
        for (region, share) in regional_load_shares
            area_mw[region] = get(area_mw, region, 0.0) + unplaced_mw * share
        end
    end
    return area_mw
end

"""
MRI capacity credit fraction: the reduction in the reliability metric from adding the
resource, divided by the reduction from adding perfect capacity of the same nameplate.
Returns `nothing` when perfect capacity does not reduce the metric (ratio undefined).
"""
function mri_capacity_credit(base::Real, with_resource::Real, with_perfect::Real)
    perfect_reduction = base - with_perfect
    perfect_reduction > 0 || return nothing
    return (base - with_resource) / perfect_reduction
end

"""
Calculates the MRI capacity credit (fraction of nameplate) for one resource group.
`base_metric` and `with_metric` are the reliability metric without and with the group;
the perfect-capacity case adds `area_mw` of perfect capacity to `perfect_base_system`.
Returns `nothing` if the credit is undefined, so the caller keeps the previous factor.
"""
function mri_group_credit(
    base_metric,
    with_metric,
    perfect_base_system::PRAS.SystemModel,
    area_mw::AbstractDict{String, <:Real},
    ra_metric,
    label::String,
)
    if sum(values(area_mw)) <= 0
        @warn "MRI $(label): group has no nameplate capacity; keeping previous derating factor."
        return nothing
    end
    perfect_metric = assess_reliability_metric(
        add_perfect_capacity(perfect_base_system, area_mw),
        ra_metric,
    )
    base, with_resource, with_perfect =
        val(base_metric), val(with_metric), val(perfect_metric)
    fraction = mri_capacity_credit(base, with_resource, with_perfect)
    if isnothing(fraction)
        @warn "MRI $(label): perfect capacity does not reduce $(ra_metric) (base=$(base), perfect=$(with_perfect)); keeping previous derating factor."
        return nothing
    end
    noise = sqrt(PRAS.stderror(base_metric)^2 + PRAS.stderror(perfect_metric)^2)
    if base - with_perfect < 2 * noise
        @warn "MRI $(label): perfect-capacity reduction ($(base - with_perfect)) is within 2 standard errors ($(noise)); the credit is unreliable."
    end
    credit = clamp(fraction, 0.0, 1.0)
    credit == fraction || @warn "MRI $(label): credit $(fraction) clamped to $(credit)."
    @info "MRI $(label): $(ra_metric) base=$(base), with resource=$(with_resource), with perfect=$(with_perfect), credit=$(credit)"
    return credit
end

"""
Calculates raw (unscaled) capacity credit values for existing and new renewable generation
and storage using PRAS (ELCC, EFC or MRI methodology), then writes them to `derating_dict.csv`.
Per-type scalars are applied later in `update_derating_factor!`.

For MRI, the credit of each group is the `ra_metric` (LOLE or EUE) reduction from adding the
group, relative to the reduction from adding the same nameplate of perfect capacity.
"""

function calculate_derating_factors(
    simulation::Union{AgentSimulation, AgentSimulationData},
    scenario::String,
    iteration_year::Int64,
    methodology::String,
    ra_metric::String,
    marginal_cc::Bool,
    timeseries_data_dir::String)
    derating_start_time = time()
    reset_pras_call_stats!()
    use_mri = methodology == "MRI"
    if methodology == "ELCC"
        methodology = PRAS.ELCC
    elseif methodology == "EFC"
        methodology = PRAS.EFC
    elseif !use_mri
        @error "Capacity Accreditation methodology should be either ELCC, EFC, MRI or TopNetLoad"
    end

    if ra_metric == "LOLE"
        ra_metric = PRAS.LOLE
    elseif ra_metric == "EUE"
        ra_metric = PRAS.EUE
    else
        @error "Resource Adequacy metric should be either LOLE or EUE"
    end

    simulation_dir = get_data_dir(get_case(simulation))
    simulation_years = get_total_horizon(get_case(simulation))
    outage_dir = get_outage_dir(get_case(simulation))
    rt_resolution = get_rt_resolution(get_case(simulation))
    zones = get_zones(simulation)

    availability_df_rt =
        get_availability_df(timeseries_data_dir, scenario, simulation_years, "REAL_TIME")

    derating_factors = read_data(
        joinpath(
            simulation_dir,
            "markets_data",
            "derating_data",
            scenario,
            "derating_dict.csv",
        ),
    )

    active_projects = get_activeprojects(simulation)
    existing = filter(p -> typeof(p) == RenewableGenEMIS{Existing}, active_projects)
    options = filter(p -> typeof(p) == RenewableGenEMIS{Option}, active_projects)
    existing_types = unique(get_type.(get_tech.(existing)))
    new_types = unique(get_type.(get_tech.(options)))

    capacity_forward_years = get_capacity_forward_years(simulation)
    capacity_market_year = iteration_year + capacity_forward_years - 1
    resource_adequacy = get_resource_adequacy(simulation)
    sys_PRAS = get_system_PRAS(simulation)[scenario]

    # No deepcopy needed here: create_base_system -> create_capacity_mkt_system performs
    # deepcopy(initial_system) internally, so copying here would be redundant.
    base_sys = sys_PRAS

    # create adjusted base system (by iteratively adding or removing generators) such that it meets the RA targets
    base_system_start_time = time()
    adjusted_base_system = create_base_system(sys_PRAS,
        active_projects,
        capacity_forward_years,
        scenario,
        resource_adequacy[scenario],
        iteration_year,
        simulation_dir,
        outage_dir,
        rt_resolution,
        simulation,
        availability_df_rt,
    )

    create_base_system_seconds = time() - base_system_start_time
    @info "Created base system for derating factor calculation in $(round(create_base_system_seconds; digits = 2)) s"

    # create "Base" PRAS system to be used for calculation of ELCC or EFC.
    base_pras_system = make_pras_system_spi(
        adjusted_base_system,
        PSY.Area,
        nothing;
        copper_plate = false,
        copy_system = false,
    )

    # Compute regional load shares once; reused in all PRAS assess calls below.
    regional_load_shares = collect(get_regional_load_shares(base_pras_system))

    setup_seconds = time() - derating_start_time
    derating_loop_start_time = time()

    # MRI: the adjusted base system is the shared "full" system, so assess it once.
    full_system_metric = Ref{Any}(nothing)
    function full_metric()
        isnothing(full_system_metric[]) &&
            (full_system_metric[] = assess_reliability_metric(base_pras_system, ra_metric))
        return full_system_metric[]
    end

    @info "Calculating derating factors for new projects"

    if marginal_cc
        for zone in zones
            for type in new_types
                @info "Adding to capacity market: $(type)_$(zone)"
                idx = findfirst(
                    x -> (
                        (get_type(get_tech(x)) == type) && (get_zone(get_tech(x)) == zone)
                    ),
                    options,
                )
                if !isnothing(idx)
                    build_size = 4 # set to 4 considering that there are 4 investors, so if a project is viable, there could be 4 such units coming online together.
                    max_cap = get_maxcap(options[idx]) * build_size
                    new_projects = Project[]
                    for i in 1:build_size
                        p = deepcopy(options[idx])
                        set_name!(p, "$(get_name(p))_$i")
                        push!(new_projects, p)
                    end
                    augmented_pras_system = build_augmented_pras_system(
                        adjusted_base_system,
                        new_projects,
                        simulation_dir,
                        scenario,
                        capacity_market_year,
                        rt_resolution,
                        simulation_years,
                        timeseries_data_dir,
                        availability_df_rt,
                    )

                    # Call PRAS accreditation methodology. Adjust sample size, seed, etc. here.
                    cc_final = if use_mri
                        mri_group_credit(
                            full_metric(),
                            assess_reliability_metric(augmented_pras_system, ra_metric),
                            base_pras_system,
                            group_area_capacity(
                                adjusted_base_system,
                                new_projects,
                                regional_load_shares,
                            ),
                            ra_metric,
                            "new_$(type)_$(zone)",
                        )
                    else
                        pras_group_credit(
                            methodology,
                            ra_metric,
                            base_pras_system,
                            augmented_pras_system,
                            max_cap,
                            regional_load_shares,
                        )
                    end
                    isnothing(cc_final) ||
                        (derating_factors[!, "new_$(type)_$(zone)"] .= cc_final)
                end
            end
        end
    end

    @info "Finished calculating derating factors for new projects"
    @info "Calculating derating factors for existing projects"

    # For average ELCC/EFC, existing units are removed. The new system with reduced units now becomes the base PRAS system.
    # No deepcopy needed here: SPI.generate_pras_system only reads the PSY system to build a
    # PRAS struct and does not mutate it. The resulting augmented_pras_system is a fresh object.
    augmented_pras_system = make_pras_system_spi(
        adjusted_base_system,
        PSY.Area,
        nothing;
        copper_plate = false,
        copy_system = false,
    )

    for zone in zones
        for type in existing_types
            zone_tech_units = existing[findall(
                x -> ((get_type(get_tech(x)) == type) && (get_zone(get_tech(x)) == zone)),
                existing,
            )]
            if !isempty(zone_tech_units)
                total_capacity = sum(get_maxcap.(zone_tech_units))
                @assert total_capacity > 0
                pruned_base_pras_system =
                    build_pruned_pras_system(adjusted_base_system, zone_tech_units)
                #  Call PRAS accreditation methodology. Adjust sample size, seed, etc. here.
                cc_final = if use_mri
                    mri_group_credit(
                        assess_reliability_metric(pruned_base_pras_system, ra_metric),
                        full_metric(),
                        pruned_base_pras_system,
                        group_area_capacity(
                            adjusted_base_system,
                            zone_tech_units,
                            regional_load_shares,
                        ),
                        ra_metric,
                        "existing_$(type)_$(zone)",
                    )
                else
                    pras_group_credit(
                        PRAS.ELCC,
                        ra_metric,
                        pruned_base_pras_system,
                        augmented_pras_system,
                        total_capacity,
                        regional_load_shares,
                    )
                end
                isnothing(cc_final) ||
                    (derating_factors[!, "existing_$(type)_$(zone)"] .= cc_final)
            end
        end
    end

    @info "Finished calculating derating factors for existing projects"

    all_battery_existing = filter(p -> typeof(p) == BatteryEMIS{Existing}, active_projects)
    all_battery_options = filter(p -> typeof(p) == BatteryEMIS{Option}, active_projects)

    # Define a dictionary to store batteries with their corresponding storage durations
    existing_storage_duration_dict = Dict{Int, Vector{BatteryEMIS{Existing}}}()
    option_storage_duration_dict = Dict{Int, Vector{BatteryEMIS{Option}}}()

    # Iterate over each existing battery
    for battery in all_battery_existing
        stor_duration =
            Int(round(get_storage_capacity(get_tech(battery))[:max] / get_maxcap(battery)))
        @info "calculate_derating_factors - Existing Battery $(get_name(battery)) has storage duration of $(stor_duration) hours"
        if haskey(existing_storage_duration_dict, stor_duration)
            push!(existing_storage_duration_dict[stor_duration], battery)
        else
            existing_storage_duration_dict[stor_duration] = [battery]
        end
    end

    # Iterate over each option battery
    for battery in all_battery_options
        stor_duration =
            Int(round(get_storage_capacity(get_tech(battery))[:max] / get_maxcap(battery)))
        @info "calculate_derating_factors - Option Battery $(get_name(battery)) has storage duration of $(stor_duration) hours"
        if haskey(option_storage_duration_dict, stor_duration)
            push!(option_storage_duration_dict[stor_duration], battery)
        else
            option_storage_duration_dict[stor_duration] = [battery]
        end
    end

    @info "Starting calculation of derating factors for existing storage durations"

    for (stor_duration, battery_existing) in existing_storage_duration_dict
        total_capacity = sum(get_maxcap.(battery_existing))
        pruned_base_pras_system =
            build_pruned_pras_system(adjusted_base_system, battery_existing)

        # Call PRAS accreditation methodology. Adjust sample size, seed, etc. here.
        cc_final = if use_mri
            mri_group_credit(
                assess_reliability_metric(pruned_base_pras_system, ra_metric),
                full_metric(),
                pruned_base_pras_system,
                group_area_capacity(
                    adjusted_base_system,
                    battery_existing,
                    regional_load_shares,
                ),
                ra_metric,
                "existing_STOR_$(stor_duration)",
            )
        else
            pras_group_credit(
                PRAS.ELCC,
                ra_metric,
                pruned_base_pras_system,
                augmented_pras_system,
                total_capacity,
                regional_load_shares,
            )
        end
        isnothing(cc_final) ||
            (derating_factors[!, "existing_STOR_$(stor_duration)"] .= cc_final)
    end
    @info "Finished calculation of derating factors for existing storage durations"

    # augmented_pras_system is no longer needed after the existing storage loop above.
    # Release it before the battery marginal CC block to reduce peak memory.
    augmented_pras_system = nothing

    @info "Starting calculation of derating factors for new storage durations"

    if marginal_cc
        new_project_names = []
        for (stor_duration, battery_options) in option_storage_duration_dict
            max_cap = 0.0 # per duration: the augmented system only holds this duration's batteries
            new_projects = Project[]
            for project in battery_options
                new_project = deepcopy(project)
                project_name = get_name(new_project)
                if !(project_name in new_project_names)
                    push!(new_project_names, project_name)
                    max_cap += get_maxcap(project)
                    push!(new_projects, new_project)
                end
            end
            augmented_pras_system = build_augmented_pras_system(
                adjusted_base_system,
                new_projects,
                simulation_dir,
                scenario,
                capacity_market_year,
                rt_resolution,
                simulation_years,
                timeseries_data_dir,
                availability_df_rt,
            )

            # Call PRAS accreditation methodology. Adjust sample size, seed, etc. here.
            cc_final = if use_mri
                # Nameplate is this duration's batteries only, unlike the running max_cap used by ELCC.
                mri_group_credit(
                    full_metric(),
                    assess_reliability_metric(augmented_pras_system, ra_metric),
                    base_pras_system,
                    group_area_capacity(
                        adjusted_base_system,
                        new_projects,
                        regional_load_shares,
                    ),
                    ra_metric,
                    "new_STOR_$(stor_duration)",
                )
            else
                pras_group_credit(
                    methodology,
                    ra_metric,
                    base_pras_system,
                    augmented_pras_system,
                    max_cap,
                    regional_load_shares,
                )
            end
            isnothing(cc_final) ||
                (derating_factors[!, "new_STOR_$(stor_duration)"] .= cc_final)
        end

    else
        for (stor_duration, battery_options) in option_storage_duration_dict
            if "existing_STOR_$(stor_duration)" in names(derating_factors)
                derating_factors[:, "new_STOR_$(stor_duration)"] .=
                    derating_factors[:, "existing_STOR_$(stor_duration)"]
            else
                derating_factors[:, "new_STOR_$(stor_duration)"] .=
                    derating_factors[:, "STOR_$(stor_duration)"]
            end
        end
    end

    @info "Finished calculation of derating factors for new storage durations"

    derating_loop_seconds = time() - derating_loop_start_time

    # Overwrite file with new derating factors.
    write_data(
        joinpath(simulation_dir, "markets_data", "derating_data", scenario),
        "derating_dict.csv",
        derating_factors,
    )

    stats = PRAS_CALL_STATS
    total_seconds = time() - derating_start_time
    @info "Derating factor timing - scenario: $(scenario), iteration year: $(iteration_year), methodology: $(use_mri ? "MRI" : methodology), RA metric: $(ra_metric): " *
          "setup (data load, create_base_system, base PRAS system) = $(round(setup_seconds; digits = 2)) s " *
          "(create_base_system = $(round(create_base_system_seconds; digits = 2)) s), " *
          "derating factor loop = $(round(derating_loop_seconds; digits = 2)) s " *
          "(PRAS assess = $(round(stats.accreditation_seconds + stats.shortfall_seconds; digits = 2)) s, " *
          "remainder is augmented/pruned system construction), " *
          "total PRAS calls = $(stats.accreditation_calls + stats.shortfall_calls) " *
          "($(stats.accreditation_calls) ELCC/EFC accreditation in $(round(stats.accreditation_seconds; digits = 2)) s, " *
          "$(stats.shortfall_calls) shortfall in $(round(stats.shortfall_seconds; digits = 2)) s), " *
          "total derating factor calculation time = $(round(total_seconds; digits = 2)) s"
end

"""
Reads the per-type capacity credit scalar from `CC_SCALAR_FILENAME` for the given
scenario. Returns the value in column `type_key` (row 1) if the file and column exist,
otherwise returns `1.0` so that missing entries are a no-op.
"""
function read_cc_scalar(simulation_dir::String, scenario::String, type_key::String)::Float64
    filepath = joinpath(
        simulation_dir,
        "markets_data",
        "derating_data",
        scenario,
        CC_SCALAR_FILENAME,
    )
    if !isfile(filepath)
        return 1.0
    end
    df = read_data(filepath)
    if nrow(df) == 0 || !(type_key in names(df))
        return 1.0
    end
    val = df[1, type_key]
    return ismissing(val) ? 1.0 : Float64(val)
end

"""
This function does nothing is project is not of ThermalGenEMIS, HydroGenEMIS, RenewableGenEMIS or BatteryEMIS type.
"""
function update_derating_factor!(project::P,
    simulation_dir::String,
    scenario::String,
    marginal_cc::Bool,
) where {P <: Project{<:BuildPhase}}
    return
end

"""
Updates the derating factors of ThermalGenEMIS and HydroGenEMIS projects.
Reads the raw derating factor from `derating_dict.csv` and multiplies by the
per-type scalar from `cc_scalar.csv` (defaults to 1.0 if absent).
"""
function update_derating_factor!(
    project::Union{ThermalGenEMIS{<:BuildPhase}, HydroGenEMIS{<:BuildPhase}},
    simulation_dir::String,
    scenario::String,
    marginal_cc::Bool,
)
    derating_data = read_data(
        joinpath(
            simulation_dir,
            "markets_data",
            "derating_data",
            scenario,
            "derating_dict.csv",
        ),
    )
    derating_factor = derating_data[1, get_type(get_tech(project))]
    scalar = read_cc_scalar(simulation_dir, scenario, get_type(get_tech(project)))
    for product in get_products(project)
        set_derating!(product, scenario, derating_factor * scalar)
    end
    return
end

"""
Updates the derating factors of existing RenewableGenEMIS projects.
Reads the raw CC from `derating_dict.csv` (written unscaled by the calculate step)
and multiplies by the per-type scalar from `cc_scalar.csv` (defaults to 1.0).
"""
function update_derating_factor!(project::RenewableGenEMIS{Existing},
    simulation_dir::String,
    scenario::String,
    marginal_cc::Bool,
)
    derating_data = read_data(
        joinpath(
            simulation_dir,
            "markets_data",
            "derating_data",
            scenario,
            "derating_dict.csv",
        ),
    )
    name = get_name(project)
    tech = get_tech(project)
    type_zone_id = "$(get_type(tech))_$(get_zone(tech))"

    if in("existing_$(type_zone_id)", names(derating_data))
        derating_factor = derating_data[1, "existing_$(type_zone_id)"]
    else
        error("Derating data not found")
    end

    scalar = read_cc_scalar(simulation_dir, scenario, get_type(tech))
    for product in get_products(project)
        set_derating!(product, scenario, derating_factor * scalar)
    end

    return
end

"""
Updates the derating factors of new/option RenewableGenEMIS projects.
Reads the raw marginal or average CC from `derating_dict.csv` and multiplies by
the per-type scalar from `cc_scalar.csv` (defaults to 1.0).
"""
function update_derating_factor!(project::RenewableGenEMIS{<:BuildPhase},
    simulation_dir::String,
    scenario::String,
    marginal_cc::Bool,
)
    derating_data = read_data(
        joinpath(
            simulation_dir,
            "markets_data",
            "derating_data",
            scenario,
            "derating_dict.csv",
        ),
    )
    name = get_name(project)
    tech = get_tech(project)
    type_zone_id = "$(get_type(tech))_$(get_zone(tech))"

    if marginal_cc
        if in("new_$(type_zone_id)", names(derating_data))
            derating_factor = derating_data[1, "new_$(type_zone_id)"]
        else
            error("Derating data not found")
        end
    else
        if in("existing_$(type_zone_id)", names(derating_data))
            derating_factor = derating_data[1, "existing_$(type_zone_id)"]
        else
            error("Derating data not found")
        end
    end

    scalar = read_cc_scalar(simulation_dir, scenario, get_type(tech))
    for product in get_products(project)
        set_derating!(product, scenario, derating_factor * scalar)
    end

    return
end

"""
Updates the derating factors of existing BatteryEMIS projects.
Reads the raw CC from `derating_dict.csv` (written unscaled) and multiplies by the
duration-based scalar `STOR_N` from `cc_scalar.csv` (defaults to 1.0). No cap
at 1.0 — scalars above 1.0 are supported.
"""
function update_derating_factor!(project::BatteryEMIS{Existing},
    simulation_dir::String,
    scenario::String,
    marginal_cc::Bool,
)
    tech = get_tech(project)
    duration = Int(round(get_storage_capacity(tech)[:max] / get_maxcap(project)))
    project_type = "existing_STOR_$(duration)"

    derating_data = read_data(
        joinpath(
            simulation_dir,
            "markets_data",
            "derating_data",
            scenario,
            "derating_dict.csv",
        ),
    )

    derating_factor = derating_data[1, project_type]
    scalar = read_cc_scalar(simulation_dir, scenario, "STOR_$(duration)")
    for product in get_products(project)
        set_derating!(product, scenario, derating_factor * scalar)
    end
    return
end

"""
Updates the derating factors of new/option BatteryEMIS projects.
Reads the raw CC from `derating_dict.csv` (written unscaled) and multiplies by the
duration-based scalar `STOR_N` from `cc_scalar.csv` (defaults to 1.0). No cap
at 1.0 — scalars above 1.0 are supported.
"""
function update_derating_factor!(project::BatteryEMIS{<:BuildPhase},
    simulation_dir::String,
    scenario::String,
    marginal_cc::Bool,
)
    tech = get_tech(project)
    duration = Int(round(get_storage_capacity(tech)[:max] / get_maxcap(project)))

    if marginal_cc
        project_type = "new_STOR_$(duration)"
    else
        project_type = "existing_STOR_$(duration)"
    end

    derating_data = read_data(
        joinpath(
            simulation_dir,
            "markets_data",
            "derating_data",
            scenario,
            "derating_dict.csv",
        ),
    )
    derating_factor = derating_data[1, project_type]
    scalar = read_cc_scalar(simulation_dir, scenario, "STOR_$(duration)")
    for product in get_products(project)
        set_derating!(product, scenario, derating_factor * scalar)
    end
    return
end

"""
Writes raw (unscaled) capacity credit values to `derating_dict.csv` for a single
scenario and iteration year. Dispatches to `calculate_derating_data` (TopNetLoad)
or `calculate_derating_factors` (ELCC/EFC/MRI). Per-type scalars from `cc_scalar.csv`
are applied separately by the caller via `update_derating_factor!`.
"""
function update_simulation_derating_data!(
    simulation::Union{AgentSimulation, AgentSimulationData},
    scenario::String,
    iteration_year::Int64,
    timeseries_data_dir::String;
    methodology::String = "ELCC",
    ra_metric::String = "LOLE",
    marginal_cc::Bool = true)
    @info "Updating derating factors for scenario $(scenario) and iteration year $(iteration_year) using methodology $(methodology) and RA metric $(ra_metric). Marginal CC is set to $(marginal_cc)."
    data_dir = get_data_dir(get_case(simulation))
    active_projects = get_activeprojects(simulation)

    if methodology == "TopNetLoad"
        calculate_derating_data(
            simulation,
            data_dir,
            scenario,
            iteration_year,
            active_projects,
            marginal_cc,
            timeseries_data_dir,
        )
    else
        calculate_derating_factors(
            simulation,
            scenario,
            iteration_year,
            methodology,
            ra_metric,
            marginal_cc,
            timeseries_data_dir,
        )
    end

    return
end
