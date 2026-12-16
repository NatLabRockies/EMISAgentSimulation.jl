
function cem(system::MarketClearingProblem{Z, T},
    solver::JuMP.MOI.OptimizerWithAttributes,
    jump_model_dir::String,
    resultfile::String = "") where {Z, T}
    lines = [line.name for line in system.lines] # Lines
    projects = [project.name for project in system.projects] # Projects
    invperiods = 1:length(system.inv_periods)     # Investment periods
    ophours = 1:T
    rep_period_interval = system.rep_period_interval
    rep_hour_weight = system.rep_hour_weight
    avg_block_size = system.avg_block_size
    fixed_block_size = system.fixed_block_size
    chron_weights = system.chron_weights
    capital_cost_multiplier = system.capital_cost_multiplier
    carbon_tax = system.carbon_tax

    tech_type,                                # technology type of project
    project_type,                             # is the project of storage type or generator type
    marginal_energy_cost,                      # $/MW
    marginal_reserve_cost,
    emission_intensity,
    fixed_cost,                                # $/unit
    queue_cost,                                # $/unit/year
    expansion_cost,                            # $/unit
    project_discount_rate,                    # discount rate
    min_gen, max_gen,                           # MW/unit
    min_input, max_input,                       # MW/unit
    efficiency_in, efficiency_out,            # percentage
    min_storage, max_storage,                   # MWh/unit
    init_storage,                              # MWh/unit
    availability,                             # percentage
    derating_factor,                           # percentage
    ramp_limits,                               # MW/unit/hour
    max_reserve_limits,
    existing_units,                            # existing units
    units_in_queue,                             # units in queue
    build_lead_time, remaining_buildtime,       # construction lag times
    max_new_options,                            # maximum units
    base_cost_units,                            # base cost units (for capital cost multiplier)
    capex_years,                               # for investment cost annualization
    life_time,                                 # total possible life_time
    remaining_life_time,                       # remaining life_time
    capacity_eligible,                        # project eligible for capacity market
    rec_eligible,                             # project eligible for REC market
    rec_correction,                           # project's rec correction factor
    inertia_constant, synchronous_inertia,    # project inertia details
    location =                                # project zone location
        make_parameter_vector.(
            Ref(system.projects), :name,
            [:tech_type, :project_type, :marginal_energy_cost, :marginal_reserve_cost,
                :emission_intensity,
                :fixed_cost, :queue_cost, :expansion_cost, :discount_rate,
                :min_gen, :max_gen, :min_input, :max_input,
                :efficiency_in, :efficiency_out, :min_storage, :max_storage, :init_storage,
                :availability, :derating_factor,
                :ramp_limits, :max_reserve_limits,
                :existing_units, :units_in_queue, :build_lead_time, :remaining_build_time,
                :max_new_options, :base_cost_units, :capex_years, :life_time,
                :remaining_life,
                :capacity_eligible, :rec_eligible, :rec_correction,
                :inertia_constant, :synchronous_inertia, :zone])
    life_range = AxisArrays.AxisArray(convert.(Int64, ones(length(projects))), projects)
    tech_types = unique(tech_type)
    option_projects = String[]
    decided_projects = String[]
    option_projects_by_type = Dict(t => Vector{String}() for t in tech_types)

    for g in projects
        if sum(units_in_queue[g]) <= 0
            push!(option_projects, g)

            for t in tech_types
                if tech_type[g] == t
                    push!(option_projects_by_type[t], g)
                end
            end

            if remaining_life_time[g] >= length(invperiods)
                life_range[g] = length(invperiods) - 1
            else
                life_range[g] = remaining_life_time[g] - 1
            end
        else
            push!(decided_projects, g)
        end
    end

    social_discount_rate = maximum(project_discount_rate)   # Social discount rate is kept as the max of all projects' discount rates
    social_npv_array = [(1 / (1 + social_discount_rate)) ^ p for p in invperiods]

    α = AxisArrays.AxisArray(zeros(length(projects)), projects)
    adjusted_investment_cost = AxisArrays.AxisArray(
        zeros(length(projects), length(invperiods)),
        projects,
        invperiods,
    )
    adjusted_queue_cost = AxisArrays.AxisArray(zeros(length(projects)), projects)

    annualized_cap_cost = AxisArrays.AxisArray(
        zeros(length(projects), length(invperiods)),
        projects,
        invperiods,
    )

    for g in projects
        α[g] =
            project_discount_rate[g] /
            (1 - (1 + project_discount_rate[g]) ^ (- (capex_years[g])))

        for q in 1:length(queue_cost[g])
            adjusted_queue_cost[g] +=
                queue_cost[g][q] *
                (1 + project_discount_rate[g]) ^
                (build_lead_time[g] + (length(queue_cost[g]) - q))
        end
        for p in invperiods
            adjusted_investment_cost[g, p] =
                expansion_cost[g][p] *
                (1 + project_discount_rate[g]) ^ (build_lead_time[g] - 1)
            annualized_cap_cost[g, p] = α[g] * (adjusted_investment_cost[g, p])
        end
    end

    capcost_segmentsize,
    capcost_segmentgrad,
    capcost_price_points,
    capcost_numsegments = make_capital_cost_curve(option_projects_by_type,
        annualized_cap_cost,
        base_cost_units,
        max_new_options,
        capital_cost_multiplier)

    # Populate markets data
    zones = system.zones
    price_cap_e =
        AxisArrays.AxisArray(zeros(length(zones), length(invperiods)), zones, invperiods)
    demand_e = AxisArrays.AxisArray(
        zeros(length(zones), length(invperiods), T),
        zones,
        invperiods,
        ophours,
    )

    reserve_up_products =
        unique(keys(getproperty(system.inv_periods[p], :reserveup)) for p in invperiods)[1]
    reserve_down_products =
        unique(keys(getproperty(system.inv_periods[p], :reservedown)) for p in invperiods)[1]
    ordc_products =
        unique(keys(getproperty(system.inv_periods[p], :ordc)) for p in invperiods)[1]

    all_reserves = append!(
        append!(append!([], reserve_up_products), reserve_down_products),
        ordc_products,
    )

    demand_ru = Dict(
        product =>
            AxisArrays.AxisArray(zeros(length(invperiods), T), invperiods, ophours) for
        product in reserve_up_products
    )
    demand_rd = Dict(
        product =>
            AxisArrays.AxisArray(zeros(length(invperiods), T), invperiods, ophours) for
        product in reserve_down_products
    )

    price_cap_ru = Dict(
        product => AxisArrays.AxisArray(zeros(length(invperiods)), invperiods) for
        product in reserve_up_products
    )
    price_cap_rd = Dict(
        product => AxisArrays.AxisArray(zeros(length(invperiods)), invperiods) for
        product in reserve_down_products
    )

    ordc_segmentsize, ordc_segmentgrad, ordc_price_points, ordc_numsegments =
        make_ORDC_vectors(getproperty.(system.inv_periods, :ordc))

    price_cap_rec = AxisArrays.AxisArray(zeros(length(invperiods)), invperiods)
    rec_requirement = AxisArrays.AxisArray(zeros(length(invperiods)), invperiods)
    rec_binding = AxisArrays.AxisArray(falses(length(invperiods)), invperiods)

    price_cap_inertia = AxisArrays.AxisArray(zeros(length(invperiods)), invperiods)
    inertia_requirement = AxisArrays.AxisArray(zeros(length(invperiods)), invperiods)

    for p in invperiods
        price_cap_rec[p] = getproperty(getproperty(system.inv_periods[p], :rec), :price_cap)
        rec_requirement[p] = getproperty(getproperty(system.inv_periods[p], :rec), :rec_req)
        # rec_binding[p] = getproperty(getproperty(system.inv_periods[p], :rec), :binding)

        price_cap_inertia[p] =
            getproperty(getproperty(system.inv_periods[p], :inertia), :price_cap)
        inertia_requirement[p] =
            getproperty(getproperty(system.inv_periods[p], :inertia), :inertia_req)

        for z in zones
            price_cap_e[z, p] =
                getproperty(getproperty(system.inv_periods[p], :energy), :price_cap)[z]
            demand_e[z, p, :] =
                getproperty(getproperty(system.inv_periods[p], :energy), :demand)[z, :]
        end

        for product in reserve_up_products
            product_data = getproperty(system.inv_periods[p], :reserveup)[product]
            demand_ru[product][p, :] = getproperty(product_data, :demand)
            price_cap_ru[product][p] = getproperty(product_data, :price_cap)
        end

        for product in reserve_down_products
            product_data = getproperty(system.inv_periods[p], :reservedown)[product]
            demand_rd[product][p, :] = getproperty(product_data, :demand)
            price_cap_rd[product][p] = getproperty(product_data, :price_cap)
        end
    end

    cap_segmentsize, cap_segmentgrad, cap_price_points, cap_numsegments =
        make_capacity_demand_vectors(getproperty.(system.inv_periods, :capacity))

    reserve_up_projects = Dict(
        product => getproperty(
            getproperty(system.inv_periods[1], :reserveup)[product],
            :eligible_projects,
        ) for product in reserve_up_products
    )
    reserve_down_projects = Dict(
        product => getproperty(
            getproperty(system.inv_periods[1], :reservedown)[product],
            :eligible_projects,
        ) for product in reserve_down_products
    )
    ordc_projects = Dict(
        product => getproperty(
            getproperty(system.inv_periods[1], :ordc)[product],
            :eligible_projects,
        ) for product in ordc_products
    )

    capacity_mkt_projects = Vector{String}()
    rps_compliant_projects = Vector{String}()

    generator_projects = Vector{String}()
    storage_projects = Vector{String}()

    zone_projects = Dict(z => Vector{String}() for z in zones)
    zone_storage = Dict(z => Vector{String}() for z in zones)

    ramp_lim_projects = Vector{String}()

    for project in projects
        if ramp_limits[project] !== nothing
            push!(ramp_lim_projects, project)
        end

        for zone in zones
            if location[project] == zone
                push!(zone_projects[zone], project)

                if project_type[project] == "generator"
                    push!(generator_projects, project)
                elseif project_type[project] == "storage"
                    push!(storage_projects, project)
                    push!(zone_storage[zone], project)
                end
            end
        end

        if capacity_eligible[project]
            push!(capacity_mkt_projects, project) # Find Capacity market eligible projects
        end

        if rec_eligible[project]
            push!(rps_compliant_projects, project) # Find REC eligible projects
        end

        project_products = keys(max_reserve_limits[project])

        for product in all_reserves
            if !(product in project_products)
                marginal_reserve_cost[project][product] = 0.0
                max_reserve_limits[project][product] = 0.0
            end
        end
    end

    total_reserve_capacity = Dict(product => 0.0 for product in all_reserves)

    for g in projects
        for product in all_reserves
            total_reserve_capacity[product] += max_reserve_limits[g][product]
        end
    end

    # Populate line data
    from_zone,
    to_zone,
    linepowerlimit =
        make_parameter_vector.(
            Ref(system.lines), :name,
            [:from_zone, :to_zone, :active_power_limit],
        )

    lines_from_zone = Dict(z => Vector{String}() for z in zones)
    lines_to_zone = Dict(z => Vector{String}() for z in zones)

    for line in lines
        for zone in zones
            if from_zone[line] == zone
                push!(lines_from_zone[zone], line)
            elseif to_zone[line] == zone
                push!(lines_to_zone[zone], line)
            end
        end
    end

    if fixed_block_size
        start_index = 2
        if avg_block_size == 1
            start_index = 0
        end
        block_size = avg_block_size
        @assert start_index <= avg_block_size

        TB, opperiods,
        availability_agg,
        demand_e_agg,
        demand_ru_agg,
        demand_rd_agg,
        ordc_numsegments_agg,
        ordc_segmentsize_agg,
        ordc_segmentgrad_agg,
        ordc_pricepoints_agg,
        rep_block_weight,
        time_blocks = aggregate_timeseries(
            block_size,
            start_index,
            T,
            invperiods,
            generator_projects, availability,
            zones, demand_e,
            reserve_up_products, demand_ru,
            reserve_down_products, demand_rd,
            ordc_products, ordc_numsegments, ordc_segmentsize, ordc_segmentgrad,
            ordc_price_points,
            rep_hour_weight,
        )

        block_size_vec = [block_size .* ones(TB) for p in invperiods]
    else
        K = Int(T / avg_block_size)

        time_blocks = generate_variable_blocks(
            K,
            T, ophours,
            invperiods,
            rep_period_interval,
            zones, demand_e,
            generator_projects, tech_type, availability, max_gen)

        TB, opperiods,
        availability_agg,
        demand_e_agg,
        demand_ru_agg,
        demand_rd_agg,
        ordc_numsegments_agg,
        ordc_segmentsize_agg,
        ordc_segmentgrad_agg,
        ordc_pricepoints_agg,
        rep_block_weight = aggregate_timeseries(
            time_blocks,
            invperiods,
            generator_projects, availability,
            zones, demand_e,
            reserve_up_products, demand_ru,
            reserve_down_products, demand_rd,
            ordc_products, ordc_numsegments, ordc_segmentsize, ordc_segmentgrad,
            ordc_price_points,
            rep_hour_weight,
        )

        block_size_vec = [[length(i) for i in time_blocks[p]] for p in invperiods]
    end

    interval_blocks = Int(rep_period_interval / avg_block_size)

    end_of_period = collect(interval_blocks:interval_blocks:Int(T / avg_block_size))

    opperiod_map = [[find_index(i, time_blocks[p]) for i in ophours] for p in invperiods]

    m = JuMP.Model(solver)
    JuMP.set_optimizer_attribute(m, "PRESOLVE", 1)

    # INVESTMENT DECISION VARIABLES
    JuMP.@variable(m, n[g in projects, p in invperiods] >= 0)  # New units built
    JuMP.@variable(
        m,
        n_by_type[
            type in tech_types,
            p in invperiods,
            s in 1:capcost_numsegments[type, p],
        ] >= 0
    ) # New units by technology type for capital cost multiplier
    JuMP.@variable(m, r[g in projects, p in invperiods] >= 0)  # Units retired
    JuMP.@variable(m, c[g in projects, p in invperiods] >= 0)  # Unit cleared in capacity market
    JuMP.@variable(m, temp == 0) # For avoiding add_to_expression errors

    # ORDC DEMAND VARIABLE
    JuMP.@variable(
        m,
        d_ordc[
            rp in ordc_products,
            p in invperiods,
            t in opperiods,
            s in 1:ordc_numsegments_agg[rp][p, t],
        ] >= 0
    )

    # CAPACITY MARKET ELASTIC DEMAND
    JuMP.@variable(m, d_cap[p in invperiods, s in 1:cap_numsegments[p]] >= 0)

    # OPERATION DECISION VARIABLES
    JuMP.@variable(m, p_e[g in projects, p in invperiods, t in opperiods] >= 0) # Unit energy production [MW]
    JuMP.@variable(m, p_in[g in storage_projects, p in invperiods, t in opperiods] >= 0) # Storage charging [MW]
    JuMP.@variable(
        m,
        p_ru[g in projects, rp in reserve_up_products, p in invperiods, t in opperiods] >=
        0
    ) # reserve up provided [MW]
    JuMP.@variable(
        m,
        p_rd[g in projects, rp in reserve_down_products, p in invperiods, t in opperiods] >=
        0
    ) # reserve down provided [MW]
    JuMP.@variable(
        m,
        p_ordc[g in projects, rp in ordc_products, p in invperiods, t in opperiods] >= 0
    ) # ORDC reserve provided [MW]

    JuMP.@variable(
        m,
        p_in_ru[
            g in storage_projects,
            rp in reserve_up_products,
            p in invperiods,
            t in opperiods,
        ] >= 0
    ) # reserve up provided by storage charging [MW]
    JuMP.@variable(
        m,
        p_in_rd[
            g in storage_projects,
            rp in reserve_down_products,
            p in invperiods,
            t in opperiods,
        ] >= 0
    ) # reserve down provided by storage charging [MW]
    JuMP.@variable(
        m,
        p_in_ordc[
            g in storage_projects,
            rp in ordc_products,
            p in invperiods,
            t in opperiods,
        ] >= 0
    ) # ORDC reserve provided by storage charging [MW]

    JuMP.@variable(
        m,
        p_out_ru[
            g in storage_projects,
            rp in reserve_up_products,
            p in invperiods,
            t in opperiods,
        ] >= 0
    ) # reserve up provided by storage discharging [MW]
    JuMP.@variable(
        m,
        p_out_rd[
            g in storage_projects,
            rp in reserve_down_products,
            p in invperiods,
            t in opperiods,
        ] >= 0
    ) # reserve down provided by storage discharging [MW]
    JuMP.@variable(
        m,
        p_out_ordc[
            g in storage_projects,
            rp in ordc_products,
            p in invperiods,
            t in opperiods,
        ] >= 0
    ) # ORDC reserve provided by storage discharging [MW]

    JuMP.@variable(m, p_inertia[g in projects, p in invperiods, t in opperiods] >= 0) # inertia provided by project [MW-s]
    JuMP.@variable(
        m,
        p_out_inertia[g in storage_projects, p in invperiods, t in opperiods] >= 0
    ) # inertia provided by storage project discharging [MW-s]
    JuMP.@variable(
        m,
        p_in_inertia[g in storage_projects, p in invperiods, t in opperiods] >= 0
    ) # inertia provided by project charging[MW-s]

    JuMP.@variable(m, flow[l in lines, p in invperiods, t in opperiods])     # Line flow

    # SHORTFALL VARIABLES
    JuMP.@variable(m, v_e[z in zones, p in invperiods, t in opperiods] >= 0) # Load shortfall [MW]
    JuMP.@variable(m, v_ru[rp in reserve_up_products, p in invperiods, t in opperiods] >= 0) # reserve down shortfall [MW]
    JuMP.@variable(
        m,
        v_rd[rp in reserve_down_products, p in invperiods, t in opperiods] >= 0
    ) # reserve down shortfall [MW]
    JuMP.@variable(m, v_rec[p in invperiods] >= 0) # REC shortfall [MWh]
    JuMP.@variable(m, v_inertia[p in invperiods, t in opperiods] >= 0) # Inertia shortfall [MWh]

    # Units built and finished by period p (moved out of unitsdispatchable so it can be reused)
    JuMP.@expression(m, built[g in projects, p in invperiods],
        0 + sum(n[g, i] for i in 1:(p - remaining_buildtime[g])))

    # Helper function to check if project g has a remaining life time
    _past_life(g, p) = p >= remaining_life_time[g] + 1

    # Populate units dispatchable expression based on remaining build/construction time
    JuMP.@expression(
        m,
        unitsdispatchable[g in projects, p in invperiods],
        _past_life(g, p) ? zero(JuMP.AffExpr) : built[g, p] - r[g, p]
    )

    # Retired units: the decision r[g, p] while the plant can still run; everything built once its life is over
    JuMP.@expression(
        m,
        retired[g in projects, p in invperiods],
        _past_life(g, p) ? built[g, p] : 1.0 * r[g, p]
    )

    # r[g, p] past life is replaced by built[g, p] everywhere; fix it so it is not a free variable
    for g in projects, p in invperiods
        _past_life(g, p) && JuMP.fix(r[g, p], 0.0; force = true)
    end

    JuMP.@expression(m, unitsmustretire[g in projects, p in invperiods], 0 + temp)
    JuMP.@expression(
        m,
        yearly_cap_cost_decided[g in decided_projects, p in invperiods],
        0 + temp
    )
    JuMP.@expression(
        m,
        yearly_cap_cost_options[type in tech_types, p in invperiods],
        0 + temp ^ 2
    )
    JuMP.@expression(m, yearly_queue_cost[g in projects, p in invperiods], 0 + temp)

    # Storage level evolution
    JuMP.@expression(m,
        storage_level[g in storage_projects, p in invperiods, t in opperiods],
        (p_in[g, p, t] * efficiency_in[g] - p_e[g, p, t] / efficiency_out[g]) *
        block_size_vec[p][t])

    for g in projects
        min_life_time = min(life_time[g], remaining_life_time[g])
        remaining_queuetime = max(0, remaining_buildtime[g] - build_lead_time[g])
        total_queuetime = length(queue_cost[g])

        # Units must retire after their life_time
        for p in invperiods[1:(end - min_life_time)]
            JuMP.add_to_expression!(
                unitsmustretire[g, p + min_life_time],
                built[g, p],
            )
        end

        # Calculate yearly capital costs allowing different technology costs each year
        for p in invperiods
            start_year = max(1, p - remaining_buildtime[g] - min_life_time + 1)
            for i in start_year:(p - remaining_buildtime[g])
                JuMP.add_to_expression!(
                    yearly_queue_cost[g, p],
                    α[g] * adjusted_queue_cost[g] * n[g, i],
                )
                if in(g, decided_projects)
                    JuMP.add_to_expression!(
                        yearly_cap_cost_decided[g, p],
                        n[g, i] * annualized_cap_cost[g, i + remaining_queuetime],
                    )
                end
            end
            if in(g, storage_projects)
                for t in opperiods
                    if t == 1 || in(t, end_of_period + ones(length(end_of_period)))
                        JuMP.add_to_expression!(
                            storage_level[g, p, t],
                            init_storage[g] * max_storage[g] * unitsdispatchable[g, p],
                        )
                    else
                        JuMP.add_to_expression!(
                            storage_level[g, p, t],
                            storage_level[g, p, t - 1],
                        )
                    end
                end
            end
        end
    end

    for type in tech_types
        if length(option_projects_by_type[type]) >= 1
            g = option_projects_by_type[type][1]
            min_life_time = min(life_time[g], remaining_life_time[g])
            remaining_queuetime = max(0, remaining_buildtime[g] - build_lead_time[g])
            for p in invperiods
                start_year = max(1, p - remaining_buildtime[g] - min_life_time + 1)
                for i in start_year:(p - remaining_buildtime[g])
                    JuMP.add_to_expression!(yearly_cap_cost_options[type, p],
                        sum(
                            n_by_type[type, i, s] *
                            capcost_price_points[type, i + remaining_queuetime][s] for
                            s in 1:capcost_numsegments[type, i]
                        )
                        +
                        1/2 * sum(
                            capcost_segmentgrad[type, i + remaining_queuetime][s] *
                            (n_by_type[type, i, s]^2) for
                            s in 1:capcost_numsegments[type, i]
                        ))
                end
            end
        end
    end

    JuMP.@expression(
        m,
        carbon_emissions[g in projects, p in invperiods, t in opperiods],
        p_e[g, p, t] * emission_intensity[g]
    )

    JuMP.@expression(
        m,
        annual_project_costs[g in projects, p in invperiods],
        0
        + yearly_queue_cost[g, p]                               # yearly queue_cost
        + fixed_cost[g] * unitsdispatchable[g, p]                # fixed operating costs
        +
        sum(
            (
                p_e[g, p, t] * marginal_energy_cost[g]               # project operating costs
                + carbon_emissions[g, p, t] * carbon_tax[p]
                +
                sum(
                    p_ru[g, rp, p, t] * marginal_reserve_cost[g][rp] for
                    rp in reserve_up_products
                )
                +
                sum(
                    p_rd[g, rp, p, t] * marginal_reserve_cost[g][rp] for
                    rp in reserve_down_products
                )
                +
                sum(
                    p_ordc[g, rp, p, t] * marginal_reserve_cost[g][rp] for
                    rp in ordc_products
                )
            ) * rep_block_weight[p][t] for t in opperiods
        )
    )

    # OBJECTIVE FUNCTION
    JuMP.@objective(m, Max,
        # OBJ_SCALE * (

        # Capacity market welfare
        sum(
            sum(d_cap[p, s] * cap_price_points[p][s] for s in 1:cap_numsegments[p]) *
            social_npv_array[p] for p in invperiods
        )
        +
        1/2 * sum(
            sum(cap_segmentgrad[p][s] * d_cap[p, s]^2 for s in 1:cap_numsegments[p]) *
            social_npv_array[p] for p in invperiods
        )

        # ORDC welfare
        +
        sum(
            sum(
                d_ordc[rp, p, t, s] * rep_block_weight[p][t] *
                ordc_pricepoints_agg[rp][p, t][s] for
                rp in ordc_products, t in opperiods, s in 1:ordc_numsegments_agg[rp][p, t]
            )
            *
            social_npv_array[p] for p in invperiods
        )
        +
        1/2 * sum(
            sum(
                ordc_segmentgrad_agg[rp][p, t][s] * (d_ordc[rp, p, t, s])^2 *
                rep_block_weight[p][t] for
                rp in ordc_products, t in opperiods, s in 1:ordc_numsegments_agg[rp][p, t]
            )
            *
            social_npv_array[p] for p in invperiods
        )

        # REC market Alternative Compliance Payment
        -
        sum(v_rec[p] * price_cap_rec[p] * social_npv_array[p] for p in invperiods)

        #Capital Costs Incurred by the Projects
        -
        sum(
            yearly_cap_cost_decided[g, p] * social_npv_array[p] for
            g in decided_projects, p in invperiods
        )
        -
        sum(
            yearly_cap_cost_options[type, p] * social_npv_array[p] for
            type in tech_types, p in invperiods
        )

        # Annual costs incurred by the project
        -
        sum(
            annual_project_costs[g, p] * social_npv_array[p]
            for g in projects, p in invperiods
        )
        +
        (# weigh operations according to actual duration
            # operations market shortfall penalties
            - sum(
                v_e[z, p, t] * price_cap_e[z, p] * rep_block_weight[p][t] *
                social_npv_array[p]
                for z in zones, p in invperiods, t in opperiods
            )
            -
            sum(
                v_ru[rp, p, t] * price_cap_ru[rp][p] * rep_block_weight[p][t] *
                social_npv_array[p]
                for rp in reserve_up_products, p in invperiods, t in opperiods
            )
            -
            sum(
                v_rd[rp, p, t] * price_cap_rd[rp][p] * rep_block_weight[p][t] *
                social_npv_array[p]
                for rp in reserve_down_products, p in invperiods, t in opperiods
            )
            -
            sum(
                v_inertia[p, t] * price_cap_inertia[p] * rep_block_weight[p][t] *
                social_npv_array[p]
                for p in invperiods, t in opperiods
            ))
        # )
    )

    # CONSTRAINTS
    JuMP.@constraint(m, maxoptions[g in projects],
        sum(n[g, p] for p in invperiods) - max_new_options[g] <= 0) # Maximum options purchased

    for p in invperiods
        for type in tech_types
            JuMP.@constraint(
                m,
                sum(n_by_type[type, p, s] for s in 1:capcost_numsegments[type, p]) ==
                sum(n[g, p] for g in option_projects_by_type[type])
            )

            for s in 1:capcost_numsegments[type, p]
                JuMP.@constraint(
                    m,
                    n_by_type[type, p, s] <= capcost_segmentsize[type, p][s]
                )
            end
        end
        # Planning Constraints
        for g in projects
            _past_life(g, p) ||
                JuMP.@constraint(m, unitsmustretire[g, p] - retired[g, p] <= 0)  # Must retire units

            # Units should not become dispatchable after being retired
            if p < length(invperiods) && !_past_life(g, p)
                JuMP.@constraint(m, retired[g, p] - retired[g, p + 1] <= 0)
            end

            if in(g, capacity_mkt_projects)
                JuMP.@constraint(m, c[g, p] - unitsdispatchable[g, p] <= 0) # Maximum capacity cleared in the capacity market
            end
        end

        # Capacity Demand constraints
        for s in 1:cap_numsegments[p]
            JuMP.@constraint(m, d_cap[p, s] <= cap_segmentsize[p][s]) # Capacity market demand curve segment limit
        end

        for t in opperiods
            # Unit operating constraints (dispatch, reserves and ramping)
            for g in projects
                if in(g, generator_projects)
                    # Generator technical constraints
                    JuMP.@constraint(
                        m,
                        p_e[g, p, t] -
                        sum(p_rd[g, rp, p, t] for rp in reserve_down_products) >=
                        unitsdispatchable[g, p] * 0.0
                    ) # Minimum dispatch

                    if synchronous_inertia[g]
                        JuMP.@constraint(
                            m,
                            p_e[g, p, t] +
                            sum(p_ru[g, rp, p, t] for rp in reserve_up_products) +
                            sum(p_ordc[g, rp, p, t] for rp in ordc_products) <=
                            unitsdispatchable[g, p] * max_gen[g] *
                            availability_agg[g][p, t]
                        ) # Maximum dispatch

                        JuMP.@constraint(m, p_inertia[g, p, t] == p_e[g, p, t]) # Inertia provision
                    else
                        JuMP.@constraint(
                            m,
                            p_e[g, p, t] +
                            sum(p_ru[g, rp, p, t] for rp in reserve_up_products) +
                            sum(p_ordc[g, rp, p, t] for rp in ordc_products) +
                            p_inertia[g, p, t] <=
                            unitsdispatchable[g, p] * max_gen[g] *
                            availability_agg[g][p, t]
                        ) # Maximum dispatch
                    end

                    for rp in reserve_up_products
                        JuMP.@constraint(
                            m,
                            p_ru[g, rp, p, t] <=
                            unitsdispatchable[g, p] * max_reserve_limits[g][rp]
                        ) # Maximum reserve up
                    end

                    for rp in ordc_products
                        JuMP.@constraint(
                            m,
                            p_ordc[g, rp, p, t] <=
                            unitsdispatchable[g, p] * max_reserve_limits[g][rp]
                        ) # Maximum reserve ordc
                    end

                    for rp in reserve_down_products
                        JuMP.@constraint(
                            m,
                            p_rd[g, rp, p, t] <=
                            unitsdispatchable[g, p] * max_reserve_limits[g][rp]
                        ) # Maximum reserve down
                    end

                elseif in(g, storage_projects)
                    # Storage technical constraints
                    JuMP.@constraint(
                        m,
                        p_e[g, p, t] -
                        sum(p_out_rd[g, rp, p, t] for rp in reserve_down_products) >=
                        unitsdispatchable[g, p] * 0.0
                    ) # Minimum output dispatch

                    JuMP.@constraint(
                        m,
                        p_e[g, p, t] +
                        sum(p_out_ru[g, rp, p, t] for rp in reserve_up_products) +
                        sum(p_out_ordc[g, rp, p, t] for rp in ordc_products) +
                        p_out_inertia[g, p, t] <=
                        unitsdispatchable[g, p] * max_gen[g]
                    ) # Maximum output dispatch

                    JuMP.@constraint(
                        m,
                        p_in[g, p, t] -
                        sum(p_in_ru[g, rp, p, t] for rp in reserve_up_products) -
                        sum(p_in_ordc[g, rp, p, t] for rp in ordc_products) -
                        p_in_inertia[g, p, t] >=
                        unitsdispatchable[g, p] * 0.0
                    ) # Minimum input dispatch

                    JuMP.@constraint(
                        m,
                        p_in[g, p, t] +
                        sum(p_in_rd[g, rp, p, t] for rp in reserve_down_products) <=
                        unitsdispatchable[g, p] * max_input[g]
                    ) # Maximum input dispatch

                    for rp in reserve_up_products
                        JuMP.@constraint(
                            m,
                            p_ru[g, rp, p, t] <=
                            p_out_ru[g, rp, p, t] + p_in_ru[g, rp, p, t]
                        ) # Total storage reserve up
                    end

                    for rp in ordc_products
                        JuMP.@constraint(
                            m,
                            p_ordc[g, rp, p, t] <=
                            p_out_ordc[g, rp, p, t] + p_in_ordc[g, rp, p, t]
                        ) # Total storage reserve up
                    end

                    for rp in reserve_down_products
                        JuMP.@constraint(
                            m,
                            p_rd[g, rp, p, t] <=
                            p_out_rd[g, rp, p, t] + p_in_rd[g, rp, p, t]
                        ) # Total storage reserve down
                    end

                    JuMP.@constraint(
                        m,
                        p_inertia[g, p, t] <=
                        p_out_inertia[g, p, t] + p_in_inertia[g, p, t]
                    ) # Total storage inertia

                    JuMP.@constraint(
                        m,
                        p_out_inertia[g, p, t] * inertia_constant[g] <=
                        storage_level[g, p, t]
                    ) # Minimum storage level

                    JuMP.@constraint(
                        m,
                        storage_level[g, p, t] >= unitsdispatchable[g, p] * min_storage[g]
                    ) # Minimum storage level
                    JuMP.@constraint(
                        m,
                        storage_level[g, p, t] <= unitsdispatchable[g, p] * max_storage[g]
                    ) # Maximum storage level

                    if in(t, end_of_period)
                        JuMP.@constraint(
                            m,
                            storage_level[g, p, t] ==
                            init_storage[g] * max_storage[g] * unitsdispatchable[g, p]
                        )
                    end
                end
            end

            # Line flow constraints
            for l in lines
                JuMP.@constraint(m, flow[l, p, t] >= -linepowerlimit[l])
                JuMP.@constraint(m, flow[l, p, t] <= linepowerlimit[l])
            end

            for rp in ordc_products
                for s in 1:ordc_numsegments_agg[rp][p, t]
                    JuMP.@constraint(
                        m,
                        d_ordc[rp, p, t, s] <= ordc_segmentsize_agg[rp][p, t][s]
                    ) #ORDC segment limit
                end
            end
        end

        if rec_binding[p]
            JuMP.@constraint(m, v_rec[p] == 0)
        end
    end

    if isempty(first(values(chron_weights)))
        @info "no checkpoints"
    else
        num_chron_checkpoints = size(first(values(chron_weights))s, 1)
        @info "number of chronological checkpoints: $(num_chron_checkpoints)"

        JuMP.@expression(m,
            chron_storage_level[
                g in storage_projects,
                p in invperiods,
                c in 1:num_chron_checkpoints,
            ],
            sum(
                (p_in[g, p, t] * efficiency_in[g] - p_e[g, p, t] / efficiency_out[g]) *
                chron_weights[p][c, t] * block_size_vec[p][t] for t in opperiods
            ))

        for g in storage_projects
            for p in invperiods
                for c in 1:num_chron_checkpoints
                    if c == 1
                        JuMP.add_to_expression!(
                            chron_storage_level[g, p, 1],
                            init_storage[g] * max_storage[g] * unitsdispatchable[g, p],
                        )
                    else
                        JuMP.add_to_expression!(
                            chron_storage_level[g, p, c],
                            chron_storage_level[g, p, c - 1],
                        )
                        #JuMP.add_to_expression!(chron_storage_level[g, p, c], init_storage[g] * max_storage[g] * unitsdispatchable[g, p])
                    end

                    JuMP.@constraint(
                        m,
                        chron_storage_level[g, p, c] >=
                        unitsdispatchable[g, p] * min_storage[g]
                    ) # Minimum storage level
                    JuMP.@constraint(
                        m,
                        chron_storage_level[g, p, c] <=
                        unitsdispatchable[g, p] * max_storage[g]
                    ) # Maximum storage level
                end
            end
        end
    end

    # Market Clearing Constraints:
    # Energy market
    JuMP.@constraint(m, energy_market[z in zones, p in invperiods, t in opperiods], # Power balance
        sum(p_e[g, p, t] for g in zone_projects[z])
        +
        sum(flow[l, p, t] for l in lines_to_zone[z])
        -
        sum(flow[l, p, t] for l in lines_from_zone[z])
        +
        v_e[z, p, t] >= demand_e_agg[z, p, t] + sum(p_in[g, p, t] for g in zone_storage[z]))

    # reserve up markets
    JuMP.@constraint(m,
        reserve_up_market[rp in reserve_up_products, p in invperiods, t in opperiods], # reserve up balance
        sum(p_ru[g, rp, p, t] for g in reserve_up_projects[rp]) + v_ru[rp, p, t] >=
        demand_ru_agg[rp][p, t])

    # reserve down markets
    JuMP.@constraint(m,
        reserve_down_market[rp in reserve_down_products, p in invperiods, t in opperiods], # reserve down balance
        sum(p_rd[g, rp, p, t] for g in reserve_down_projects[rp]) + v_rd[rp, p, t] >=
        demand_rd_agg[rp][p, t])

    # ordc markets
    JuMP.@constraint(m, ordc_market[rp in ordc_products, p in invperiods, t in opperiods], # ordc market balance
        sum(p_ordc[g, rp, p, t] for g in ordc_projects[rp]) >=
        sum(d_ordc[rp, p, t, s] for s in 1:ordc_numsegments_agg[rp][p, t]))

    # Capacity market
    JuMP.@constraint(m, capacity_market[p in invperiods],
        sum(c[g, p] * max_gen[g] * derating_factor[g] for g in capacity_mkt_projects) ==
        sum(d_cap[p, s] for s in 1:cap_numsegments[p]))

    # REC market
    JuMP.@constraint(m, rps_compliance[p in invperiods],
        sum(
            p_e[g, p, t] * rec_correction[g] * rep_block_weight[p][t] for
            g in rps_compliant_projects, t in opperiods
        ) + v_rec[p]
        >=
        (sum(
            demand_e_agg[z, p, t] * rep_block_weight[p][t] for z in zones, t in opperiods
        )) * rec_requirement[p])

    # Inertia market
    JuMP.@constraint(m, inertia_market[p in invperiods, t in opperiods],
        sum(p_inertia[g, p, t] * inertia_constant[g] for g in projects) + v_inertia[p, t] >=
        inertia_requirement[p])

    _cem_log(msg) = println(
        stderr,
        "[CEM worker $(Distributed.myid())] $(Dates.format(Dates.now(), "HH:MM:SS")) | $msg",
    )

    # Diagnostics (Dec 2026, benchmark clone only): if EMIS_CEM_DUMP_DIR is set, write each CEM to MPS before solving
    # (generic names; file named after resultfile + worker pid) so it can be solved offline with other settings.
    _dump_dir = get(ENV, "EMIS_CEM_DUMP_DIR", "")
    if !isempty(_dump_dir)
        mkpath(_dump_dir)
        _tag = if isempty(resultfile)
            "cem"
        else
            replace(splitext(basename(resultfile))[1], r"[^A-Za-z0-9_.-]" => "_")
        end
        _dump_file =
            joinpath(_dump_dir, "$(_tag)_w$(Distributed.myid())_pid$(getpid()).mps.gz")
        @info "Writing CEM to $(_dump_file) (resultfile: $(resultfile))"
        # Same as JuMP.write_to_file(m, _dump_file; generic_names = true), keeping the index map so the generic
        # names of the price rows and investment columns can be written to <dump>.map.csv (kind,container,key,name).
        # Mirrors JuMP._copy_to_bridged_model (JuMP 1.32) so the file is the one write_to_file would write.
        _MOI = JuMP.MOI
        _inner = _MOI.instantiate(
            () -> _MOI.FileFormats.Model(; filename = _dump_file, generic_names = true);
            with_bridge_type = Float64)
        _imap = _MOI.copy_to(_inner, JuMP.backend(m))
        _lower = _inner.model
        _cmap = nothing
        if _lower isa _MOI.Utilities.CachingOptimizer
            _MOI.Utilities.attach_optimizer(_lower)
            _cmap = _lower.model_to_optimizer_map
        end
        _dest = JuMP.unsafe_backend(_inner)
        @time _MOI.write_to_file(_dest, _dump_file)
        _to_dest(i) = (
            j = _imap[i];
            if _MOI.Bridges.is_bridged(_inner, j)
                nothing
            else
                (_cmap === nothing ? j : _cmap[j])
            end
        )
        # the MPS writer names columns C<i> by position in ListOfVariableIndices (MOI create_generic_variable_names)
        _colpos = Dict(
            v => i for (i, v) in enumerate(_MOI.get(_dest, _MOI.ListOfVariableIndices()))
        )
        _key(k) = if k isa JuMP.Containers.DenseAxisArrayKey
            join(string.(k.I), "|")
        elseif k isa Tuple
            join(string.(k), "|")
        else
            string(k)
        end
        open(replace(_dump_file, ".mps.gz" => ".map.csv"), "w") do io
            println(io, "kind,container,key,name")
            for (kind, syms, attr) in (
                ("row",
                    (:capacity_market, :energy_market, :reserve_up_market,
                        :reserve_down_market, :ordc_market,
                        :rps_compliance, :inertia_market), _MOI.ConstraintName()),
                ("col", (:n, :r, :c, :d_cap), _MOI.VariableName()))
                for s in syms
                    haskey(JuMP.object_dictionary(m), s) || continue
                    A = m[s]
                    for (k, ref) in zip(keys(A), A)
                        _d = _to_dest(JuMP.index(ref))
                        nm = if _d === nothing
                            "BRIDGED"
                        elseif kind == "col"
                            "C$(_colpos[_d])"
                        else
                            _MOI.get(_dest, attr, _d)
                        end
                        println(io, kind, ",", s, ",\"", _key(k), "\",", nm)
                    end
                end
            end
        end
    end

    @info "Price Projection:"
    @time JuMP.optimize!(m)
    _s1 = JuMP.termination_status(m)
    @info "Initial solve termination status: $(_s1)"
    if Int(_s1) != 1
        @info "Attempting to resolve with PRESOLVE = 0"
        JuMP.set_optimizer_attribute(m, "PRESOLVE", 0)
        JuMP.set_optimizer_attribute(m, "TIMELIMIT", 7200)
        @time JuMP.optimize!(m)
        _s2 = JuMP.termination_status(m)
        @info "Retry-2 (PRESOLVE=0) termination status: $(_s2)"
    end

    objective_value = JuMP.objective_value(m) / OBJ_SCALE
    @info "Objective value: $objective_value"

    #Post processing--------------------------------------------------------------------------------------------------------
    capacity_price = JuMP.dual.(capacity_market) ./ OBJ_SCALE
    energy_price = JuMP.dual.(energy_market) ./ OBJ_SCALE
    reserve_up_price = JuMP.dual.(reserve_up_market) ./ OBJ_SCALE
    reserve_down_price = JuMP.dual.(reserve_down_market) ./ OBJ_SCALE
    ordc_price = JuMP.dual.(ordc_market) ./ OBJ_SCALE
    REC_price = JuMP.dual.(rps_compliance) ./ OBJ_SCALE
    inertia_price = JuMP.dual.(inertia_market) ./ OBJ_SCALE

    capacity_factor =
        Dict([g => zeros(length(invperiods), length(ophours)) for g in projects])
    total_utilization =
        Dict([g => zeros(length(invperiods), length(ophours)) for g in projects])
    capacity_accepted_perc = Dict([g => zeros(length(invperiods)) for g in projects])

    # Number of new options invested in the first year of the CEM.
    new_options = Dict([g => 0 for g in option_projects])
    new_options_by_type = Dict([t => 0.0 for t in tech_types])

    ϵ = 2e-1

    for g in projects
        for p in invperiods
            if value.(unitsdispatchable[g, p]) < 0.0001
                capacity_accepted_perc[g][p] = 0.0
            else
                capacity_accepted_perc[g][p] =
                    value.(c[g, p]) / value.(unitsdispatchable[g, p])
            end
            for t in ophours
                tb = opperiod_map[p][t]
                if (value.(unitsdispatchable[g, p]) < 0.0001) ||
                   (value.(p_e[g, p, tb]) < 0.0)
                    capacity_factor[g][p, t] = 0.0
                    total_utilization[g][p, t] = 0.0
                else
                    capacity_factor[g][p, t] = max(
                        0.0,
                        value.(p_e[g, p, tb]) /
                        (value.(unitsdispatchable[g, p]) * max_gen[g]),
                    )
                    total_utilization[g][p, t] = max(0.0, value.(p_e[g, p, tb]))
                    if length(reserve_up_products) > 0
                        total_utilization[g][p, t] +=
                            sum(value.(p_ru[g, rp, p, tb]) for rp in reserve_up_products)
                    end

                    if length(ordc_products) > 0
                        total_utilization[g][p, t] +=
                            sum(value.(p_ordc[g, rp, p, tb]) for rp in ordc_products)
                    end

                    total_utilization[g][p, t] =
                        total_utilization[g][p, t] /
                        (value.(unitsdispatchable[g, p]) * max_gen[g])
                end
            end
        end

        if in(g, option_projects)
            for i in 0:base_cost_units[g]:(max_new_options[g] + base_cost_units[g])
                if value.(n[g, 1]) > i + ϵ
                    new_options[g] += 1
                end
            end

            if value.(n[g, 1]) > 0.0
                new_options_by_type[tech_type[g]] += value.(n[g, 1]) / base_cost_units[g]
            end
        end
    end

    for (key, value) in new_options_by_type
        if value < ϵ
            new_options_by_type[key] = 0.0
        end
    end

    new_options_by_type = Dict(key => ceil(value) for (key, value) in new_options_by_type)

    nominal_capacity_price = AxisArrays.AxisArray(zeros(length(capacity_price)), invperiods)
    nominal_REC_price = AxisArrays.AxisArray(zeros(length(REC_price)), invperiods)
    nominal_energy_price = AxisArrays.AxisArray(
        zeros(length(zones), length(invperiods), T),
        zones,
        invperiods,
        ophours,
    )
    nominal_reserve_price = Dict(
        product => zeros(length(invperiods), length(ophours)) for product in all_reserves
    )
    nominal_inertia_price =
        AxisArrays.AxisArray(zeros(length(invperiods), T), invperiods, ophours)
    REC_slack = AxisArrays.AxisArray(zeros(length(REC_price)), invperiods)
    REC_supply = AxisArrays.AxisArray(zeros(length(REC_price)), invperiods)
    REC_demand = AxisArrays.AxisArray(zeros(length(REC_price)), invperiods)
    # Energy_supply = AxisArrays.AxisArray(zeros(length(zones), length(invperiods), T), zones, invperiods, ophours)
    # Energy_demand = AxisArrays.AxisArray(zeros(length(zones), length(invperiods), T), zones, invperiods, ophours)
    investment = AxisArrays.AxisArray(zeros(size(n)), projects, invperiods)
    retirement = AxisArrays.AxisArray(zeros(size(r)), projects, invperiods)

    p_e_print = AxisArrays.AxisArray(
        zeros(length(zones), length(invperiods), T),
        zones,
        invperiods,
        ophours,
    )
    in_flow_print = AxisArrays.AxisArray(
        zeros(length(zones), length(invperiods), T),
        zones,
        invperiods,
        ophours,
    )
    out_flow_print = AxisArrays.AxisArray(
        zeros(length(zones), length(invperiods), T),
        zones,
        invperiods,
        ophours,
    )
    v_e_print = AxisArrays.AxisArray(
        zeros(length(zones), length(invperiods), T),
        zones,
        invperiods,
        ophours,
    )
    p_in_print = AxisArrays.AxisArray(
        zeros(length(zones), length(invperiods), T),
        zones,
        invperiods,
        ophours,
    )
    p_e_storage_print = AxisArrays.AxisArray(
        zeros(length(zones), length(invperiods), T),
        zones,
        invperiods,
        ophours,
    )

    p_e_detail = AxisArrays.AxisArray(
        zeros(length(projects), length(invperiods), T),
        projects,
        invperiods,
        ophours,
    )

    p_in_ru_detail = AxisArrays.AxisArray(
        zeros(length(storage_projects), length(invperiods), T),
        storage_projects,
        invperiods,
        ophours,
    )
    p_in_ordc_detail = AxisArrays.AxisArray(
        zeros(length(storage_projects), length(invperiods), T),
        storage_projects,
        invperiods,
        ophours,
    )
    p_in_inertia_detail = AxisArrays.AxisArray(
        zeros(length(storage_projects), length(invperiods), T),
        storage_projects,
        invperiods,
        ophours,
    )
    p_in_rd_detail = AxisArrays.AxisArray(
        zeros(length(storage_projects), length(invperiods), T),
        storage_projects,
        invperiods,
        ophours,
    )
    p_out_ru_detail = AxisArrays.AxisArray(
        zeros(length(storage_projects), length(invperiods), T),
        storage_projects,
        invperiods,
        ophours,
    )
    p_out_ordc_detail = AxisArrays.AxisArray(
        zeros(length(storage_projects), length(invperiods), T),
        storage_projects,
        invperiods,
        ophours,
    )
    p_out_inertia_detail = AxisArrays.AxisArray(
        zeros(length(storage_projects), length(invperiods), T),
        storage_projects,
        invperiods,
        ophours,
    )
    p_out_rd_detail = AxisArrays.AxisArray(
        zeros(length(storage_projects), length(invperiods), T),
        storage_projects,
        invperiods,
        ophours,
    )

    for p in invperiods
        nominal_capacity_price[p] = capacity_price[p] / social_npv_array[p]
        nominal_REC_price[p] = REC_price[p] / social_npv_array[p]
        REC_slack[p] = value.(v_rec[p])
        REC_supply[p] =
            sum(
                value.(p_e[g, p, t]) * rec_correction[g] * rep_block_weight[p][t] for
                g in rps_compliant_projects, t in opperiods
            ) + value.(v_rec[p])
        REC_demand[p] =
            (sum(
                demand_e_agg[z, p, t] * rep_block_weight[p][t] for
                z in zones, t in opperiods
            )) * rec_requirement[p]
        for t in ophours
            tb = opperiod_map[p][t]
            nominal_energy_price[:, p, t] =
                (energy_price[:, p, tb] / (rep_block_weight[p][tb])) / social_npv_array[p]

            for product in all_reserves
                if product in reserve_up_products
                    nominal_reserve_price[product][p, t] =
                        (reserve_up_price[product, p, tb] / (rep_block_weight[p][tb])) /
                        social_npv_array[p]
                elseif product in reserve_down_products
                    nominal_reserve_price[product][p, t] =
                        (reserve_down_price[product, p, tb] / (rep_block_weight[p][tb])) /
                        social_npv_array[p]
                elseif product in ordc_products
                    nominal_reserve_price[product][p, t] =
                        (ordc_price[product, p, tb] / (rep_block_weight[p][tb])) /
                        social_npv_array[p]
                end
            end

            for g in projects
                p_e_detail[g, p, t] = value.(p_e[g, p, tb])
            end

            nominal_inertia_price[p, t] =
                (inertia_price[p, tb] / (rep_block_weight[p][tb])) / social_npv_array[p]
        end
        for g in projects
            investment[g, p] = value.(n[g, p])
            retirement[g, p] = value(retired[g, p])
        end
    end

    @info "Nominal capacity price: $(nominal_capacity_price)"
    @info "Nominal REC price: $(nominal_REC_price)"
    @info "New options by type: $(new_options_by_type)"

    for z in zones
        for p in invperiods
            for t in ophours
                tb = opperiod_map[p][t]
                if nominal_energy_price[z, p, t] <= 1e-5
                    nominal_energy_price[z, p, t] = 1e-5 # replace zeros with 1e-5, to avoid no energy production by renewables when price is 0.
                end
                p_e_print[z, p, t] = if !isempty(zone_projects[z])
                    sum(value.(p_e[g, p, tb]) for g in zone_projects[z])
                else
                    0.0
                end
                in_flow_print[z, p, t] = if !isempty(lines_to_zone[z])
                    sum(value.(flow[l, p, tb]) for l in lines_to_zone[z])
                else
                    0.0
                end
                out_flow_print[z, p, t] = if !isempty(lines_from_zone[z])
                    sum(value.(flow[l, p, tb]) for l in lines_from_zone[z])
                else
                    0.0
                end
                v_e_print[z, p, t] = value.(v_e[z, p, tb])
                p_in_print[z, p, t] = if !isempty(zone_storage[z])
                    sum(value.(p_in[g, p, tb]) for g in zone_storage[z])
                else
                    0.0
                end
                p_e_storage_print[z, p, t] = if !isempty(zone_storage[z])
                    sum(value.(p_e[g, p, tb]) for g in zone_storage[z])
                else
                    0.0
                end
            end
        end
    end

    for p in invperiods
        for t in ophours
            tb = opperiod_map[p][t]
            for g in storage_projects
                p_in_inertia_detail[g, p, t] = value.(p_in_inertia[g, p, tb])
                p_out_inertia_detail[g, p, t] = value.(p_out_inertia[g, p, tb])
                p_in_ru_detail[g, p, t] =
                    sum(value.(p_in_ru[g, rp, p, tb]) for rp in reserve_up_products)
                p_out_ru_detail[g, p, t] =
                    sum(value.(p_out_ru[g, rp, p, tb]) for rp in reserve_up_products)
                p_in_rd_detail[g, p, t] =
                    sum(value.(p_in_rd[g, rp, p, tb]) for rp in reserve_down_products)
                p_out_rd_detail[g, p, t] =
                    sum(value.(p_out_rd[g, rp, p, tb]) for rp in reserve_down_products)
                # p_in_ordc_detail[g, p, t] = sum(value.(p_in_ordc[g, rp, p, tb]) for rp in ordc_products)
                # p_out_ordc_detail[g, p, t] = sum(value.(p_out_ordc[g, rp, p, tb]) for rp in ordc_products)
            end
        end
    end

    return nominal_capacity_price,
    nominal_energy_price,
    nominal_reserve_price,
    nominal_REC_price,
    nominal_inertia_price,
    capacity_factor,
    total_utilization,
    capacity_accepted_perc,
    new_options,
    new_options_by_type,
    REC_slack,
    REC_supply,
    REC_demand,
    rps_compliant_projects,
    rec_requirement,
    investment,
    retirement,
    max_new_options,
    max_gen,
    demand_e,
    rep_hour_weight,
    p_e_print,
    in_flow_print,
    out_flow_print,
    v_e_print,
    p_in_print,
    linepowerlimit,
    rec_correction,
    p_e_storage_print,
    zone_storage,
    zone_projects,
    lines_to_zone,
    lines_from_zone,
    init_storage,
    p_e_detail,
    remaining_buildtime,
    projects,
    generator_projects,
    storage_projects,
    reserve_up_products,
    ordc_products,
    reserve_down_products,
    p_in_ru_detail,
    p_in_ordc_detail,
    p_in_inertia_detail,
    p_in_rd_detail,
    p_out_ru_detail,
    p_out_ordc_detail,
    p_out_inertia_detail,
    p_out_rd_detail
end
