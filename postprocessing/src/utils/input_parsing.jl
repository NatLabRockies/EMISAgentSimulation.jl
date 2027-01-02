# include realized_profit_recalibration.jl before this


# Constants used in calculations

num_siip_steps = 365
energy_penalty = 1e4
inertia_panelty = 4e3
max_capacity_mkt_price = 176059.575 #$/MW

function _get_average_zonal_price(hourly_prices_by_zone)
    return collect(mean(hourly_prices_by_zone, dims=1)[1, 1, :])
end
function get_marginal_cost_corrected(
    heat_rate_curve::Vector{Tuple{Float64, Float64}}, 
    output::Array{Float64}, 
    fuel_cost::Float64)

    marginal_cost = zeros(length(output))

    for t in 1:length(output)
        for s in 2:length(heat_rate_curve)
            if (output[1, t] > heat_rate_curve[s - 1][2]) &&  (output[1, t] <= heat_rate_curve[s][2])
                slope = (heat_rate_curve[s][1] - heat_rate_curve[s - 1][1])/(heat_rate_curve[s][2] - heat_rate_curve[s - 1][2])
                ihr = heat_rate_curve[s - 1][1] + slope * (output[1, t] - heat_rate_curve[s - 1][2])
                marginal_cost[t] = ihr * fuel_cost
            end
        end
        # If output is greater than the second segment of the heat rate curve, use the last segment's value
        # assumes heat_rate_curve is has three segments with the last segment being a duplicate of the first
        # For example, [(12.09, 0), (12.09, 275.4), (12.09, 0)]
        if output[1, t] > heat_rate_curve[2][2]
            marginal_cost[t] = heat_rate_curve[2][1] * fuel_cost
        end
    end
    return marginal_cost
end

function get_carbon_emissions_corrected(
    emission_intensity::Float64,
    heat_rate_curve::Vector{Tuple{Float64, Float64}}, 
    output::Array{Float64})

    carbon_emissions = zeros(length(output))

    for t in 1:length(output)
        for s in 2:length(heat_rate_curve)
            if (output[1, t] > heat_rate_curve[s - 1][2]) &&  (output[1, t] <= heat_rate_curve[s][2])
                slope = (heat_rate_curve[s][1] - heat_rate_curve[s - 1][1])/(heat_rate_curve[s][2] - heat_rate_curve[s - 1][2])
                ihr = heat_rate_curve[s - 1][1] + slope * (output[1, t] - heat_rate_curve[s - 1][2])
                carbon_emissions[t] = ihr * emission_intensity * output[1, t]
            end
        end
        # If output is greater than the second segment of the heat rate curve, use the last segment's value
        # assumes heat_rate_curve is has three segments with the last segment being a duplicate of the first
        # For example, [(12.09, 0), (12.09, 275.4), (12.09, 0)]
        if output[1, t] > heat_rate_curve[2][2]
            carbon_emissions[t] = heat_rate_curve[2][1] * emission_intensity * output[1, t]
        end
    end
    return carbon_emissions
end



function calculate_uplift(
    realized_market_data_dict::Dict, 
    scenario::String, 
    rt_resolution::Number, 
    projects_all::Vector{Project}, 
    carbon_tax_vector::Vector{<:Number}, 
    reserve_products::Vector{T}, 
    case_data::CaseDefinition, 
    case_data_dir::String) where {T<:AbstractString}
    
    
    @info "Calculating Uplift"
    cost_revenue_uplift_dict = Dict{AbstractString,Dict}()
    cost_revenue_uplift_by_investor = Dict{AbstractString,Dict}()
    hourly_revenue_breakdown_dict = Dict{AbstractString,Dict}()
    cost_revenue_uplift_first_stage_dict = Dict{AbstractString,Dict}()
    cost_revenue_uplift_first_stage_by_investor = Dict{AbstractString,Dict}()
    hourly_cashflows_df = DataFrame()

    price_df = DataFrame()
    price_md_columns = []
    price_uc_columns = []
    price_ed_columns = []

    numcols = ["investment", "queue", "O_n_M", "fuel", "carbon", "start_up", "shut_down", "lost_load", "insufficient_reserve", "gen", "reg_up", "reg_down", "primary", "sync"]
    uplift_columns = ["fuel", "carbon", "start_up", "shut_down", "gen", "reg_up", "reg_down", "primary", "sync"]

    for (year, scenario_name) in keys(realized_market_data_dict)
        if scenario_name == scenario

            realized_market_data = realized_market_data_dict[(year, scenario)]
            # derating_data = derating_data_dict[year]
            num_hours = size(realized_market_data["energy_price_md"])[3]

            if occursin("w_md", scenario)
                period_length = 72
                first_stage = "md"
            else
                period_length = 24
                first_stage = "uc"
            end

            if !(scenario in keys(cost_revenue_uplift_dict))
                cost_revenue_uplift_dict[scenario] = Dict()
                hourly_revenue_breakdown_dict[scenario] = Dict()
                cost_revenue_uplift_by_investor[scenario] = Dict()
                cost_revenue_uplift_first_stage_dict[scenario] = Dict()
                cost_revenue_uplift_first_stage_by_investor[scenario] = Dict()
            end

            prices_md = Dict("prices_md_zone_$(zone)" => collect(realized_market_data["energy_price_md"][zone, 1, :]) for zone in 1:size(realized_market_data["energy_price_md"])[1])
            prices_uc = Dict("prices_uc_zone_$(zone)" => collect(realized_market_data["energy_price_uc"][zone, 1, :]) for zone in 1:size(realized_market_data["energy_price_uc"])[1])
            prices_ed = Dict("prices_ed_zone_$(zone)" => collect(realized_market_data["energy_price_ed"][zone, 1, :]) for zone in 1:size(realized_market_data["energy_price_ed"])[1])

            price_md_columns = sort!(collect(keys(prices_md)))
            price_uc_columns = sort!(collect(keys(prices_uc)))
            price_ed_columns = sort!(collect(keys(prices_ed)))

            avg_price_md = _get_average_zonal_price(realized_market_data["energy_price_md"])
            avg_price_uc = _get_average_zonal_price(realized_market_data["energy_price_uc"])
            avg_price_ed = _get_average_zonal_price(realized_market_data["energy_price_ed"])

            reg_up_price_md =  realized_market_data["reserve_price_md"]["Reg_Up"][1, :]
            reg_up_price_uc = realized_market_data["reserve_price_uc"]["Reg_Up"][1, :]
            reg_up_price_ed = realized_market_data["reserve_price_ed"]["Reg_Up"][1, :]

            reg_down_price_md =  realized_market_data["reserve_price_md"]["Reg_Down"][1, :]
            reg_down_price_uc = realized_market_data["reserve_price_uc"]["Reg_Down"][1, :]
            reg_down_price_ed = realized_market_data["reserve_price_ed"]["Reg_Down"][1, :]

            primary_price_md =  realized_market_data["reserve_price_md"]["Primary"][1, :]
            primary_price_uc = realized_market_data["reserve_price_uc"]["Primary"][1, :]
            primary_price_ed = realized_market_data["reserve_price_ed"]["Primary"][1, :]

            sync_price_md =  realized_market_data["reserve_price_md"]["Synchronous"][1, :]
            sync_price_uc = realized_market_data["reserve_price_uc"]["Synchronous"][1, :]
            sync_price_ed = realized_market_data["reserve_price_ed"]["Synchronous"][1, :]

            append!(price_df,
                DataFrame(
                    "year" => year,
                    "hour" => collect(1:num_hours),
                    prices_md...,
                    "avg_price_md" => avg_price_md,
                    prices_uc...,
                    "avg_price_uc" => avg_price_uc,
                    prices_ed...,
                    "avg_price_ed" => avg_price_ed,
                    "reg_up_price_md" => reg_up_price_md,
                    "reg_up_price_uc" => reg_up_price_uc,
                    "reg_up_price_ed" => reg_up_price_ed,
                    "reg_down_price_md" => reg_down_price_md,
                    "reg_down_price_uc" => reg_down_price_uc,
                    "reg_down_price_ed" => reg_down_price_ed,
                    "primary_price_md" => primary_price_md,
                    "primary_price_uc" => primary_price_uc,
                    "primary_price_ed" => primary_price_ed,
                    "sync_price_md" => sync_price_md,
                    "sync_price_uc" => sync_price_uc,
                    "sync_price_ed" => sync_price_ed,
                )
            )

            lost_load_cost = zeros(num_hours)
            insufficient_reserve_cost = zeros(num_hours)
            hourly_fuel_cost = zeros(num_hours)
            hourly_carbon_cost = zeros(num_hours)
            hourly_start_up_cost = zeros(num_hours)
            hourly_shut_down_cost = zeros(num_hours)
            hourly_queue_cost = zeros(num_hours)
            hourly_investment_cost = zeros(num_hours)
            hourly_o_n_m_cost = zeros(num_hours)
            hourly_total_gen_out = zeros(num_hours)
            hourly_total_reg_up = zeros(num_hours)
            hourly_total_flex_up = zeros(num_hours)
            hourly_total_reg_down = zeros(num_hours)
            hourly_total_flex_down = zeros(num_hours)
            hourly_total_primary = zeros(num_hours)
            hourly_total_sync = zeros(num_hours)

            # calculate lost load cost
            lost_load_cost = collect(sum(realized_market_data["energy_voll"], dims=1)[1, 1, :]) * energy_penalty * 100 / Int(round((60 / rt_resolution)))

            # calculate insufficient reserve cost

            for r in reserve_products
                if r == "Flex_Up" || r == "Reg_Up" || r == "Flex_Down" || r == "Reg_Down"
                    reserve_penalty = read_data(joinpath(case_data_dir, "markets_data", "$(EIS.get_reserve_penalty(case_data))_reserve_penalty", "$(r).csv"))[1, "price_cap"]
                elseif r == "Primary" || r == "Synchronous"
                    reserve_penalty = read_data(joinpath(case_data_dir, "markets_data", "$(EIS.get_reserve_penalty(case_data))_reserve_penalty", "$(r).csv"))[1, "penalty"]
                end
                insufficient_reserve_cost += realized_market_data["reserve_voll"][r][1, :] * reserve_penalty * 100
            end

            insufficient_reserve_cost += realized_market_data["inertia_voll"][1, :] * inertia_panelty * 100 / Int(round((60 / rt_resolution)))


            for project in projects_all

                # initialize costs by project
                fuel_cost = zeros(num_hours)
                carbon_cost = zeros(num_hours)
                start_up_cost = zeros(num_hours)
                shut_down_cost = zeros(num_hours)
                queue_cost = zeros(num_hours)
                investment_cost = zeros(num_hours)
                o_n_m_cost = zeros(num_hours)
                fuel_cost_first_stage = zeros(num_hours)
                carbon_cost_first_stage = zeros(num_hours)

                # initialize generation output for each market stage
                gen_out_md = zeros(num_hours)
                gen_out_uc = zeros(num_hours)
                gen_out_ed = zeros(num_hours)
                total_gen_out = zeros(num_hours)
                gen_out_first_stage = zeros(num_hours)

                # initialize reserve outputs for each market stage
                reg_up_md = zeros(num_hours)
                reg_up_uc = zeros(num_hours)
                reg_up_ed = zeros(num_hours)
                total_reg_up = zeros(num_hours)
                reg_up_first_stage = zeros(num_hours)

                flex_up_md = zeros(num_hours)
                flex_up_uc = zeros(num_hours)
                flex_up_ed = zeros(num_hours)
                total_flex_up = zeros(num_hours)
                flex_up_first_stage = zeros(num_hours)

                reg_down_md = zeros(num_hours)
                reg_down_uc = zeros(num_hours)
                reg_down_ed = zeros(num_hours)
                total_reg_down = zeros(num_hours)
                reg_down_first_stage = zeros(num_hours)

                flex_down_md = zeros(num_hours)
                flex_down_uc = zeros(num_hours)
                flex_down_ed = zeros(num_hours)
                total_flex_down = zeros(num_hours)
                flex_down_first_stage = zeros(num_hours)

                primary_md = zeros(num_hours)
                primary_uc = zeros(num_hours)
                primary_ed = zeros(num_hours)
                total_primary = zeros(num_hours)
                primary_first_stage = zeros(num_hours)

                sync_md = zeros(num_hours)
                sync_uc = zeros(num_hours)
                sync_ed = zeros(num_hours)
                total_sync = zeros(num_hours)
                sync_first_stage = zeros(num_hours)

                project_type = EIS.get_type(EIS.get_tech(project))
                project_zone = EIS.get_zone(EIS.get_tech(project))
                construction_year = EIS.get_construction_year(project)
                retirement_year = EIS.get_retirement_year(project)
                project_name = EIS.get_name(project)
                finance_data = EIS.get_finance_data(project)
                investor = EIS.get_ownedby(finance_data)
                retirement_year = EIS.get_retirement_year(project)
                annual_cashflow = EIS.get_annual_cashflow(finance_data)
                init_year = findfirst(x -> x < 0, annual_cashflow)

                if !(project_type in keys(cost_revenue_uplift_dict[scenario]))
                    cost_revenue_uplift_dict[scenario][project_type] = DataFrame()
                    hourly_revenue_breakdown_dict[scenario][project_type] = DataFrame()
                    cost_revenue_uplift_first_stage_dict[scenario][project_type] = DataFrame()
                end

                if !(investor in keys(cost_revenue_uplift_by_investor[scenario]))
                    cost_revenue_uplift_by_investor[scenario][investor] = DataFrame()
                    cost_revenue_uplift_first_stage_by_investor[scenario][investor] = DataFrame()
                end

                # Add interconnection/ queue cost and investment cost
                # cashflow in the first two years of a project's lifetime is the cost paid in the interconnection queue, 
                # and then the construction/investment cost is paid the year after that.

                if !(isnothing(init_year)) && (annual_cashflow[1] <= 0) && year == init_year
                    if !isnan(annual_cashflow[init_year])
                        queue_cost[1] += annual_cashflow[init_year]
                    end
                    if !isnan(annual_cashflow[init_year + 1])
                        queue_cost[1] += annual_cashflow[init_year + 1]
                    end
                    if !isnan(annual_cashflow[init_year + 2])
                        investment_cost[1] += annual_cashflow[init_year + 2]
                    end
                end

                #----- load project FOM cost -----
                if retirement_year > construction_year
                    if year < retirement_year
                        o_n_m_cost[1] = EIS.get_fixed_OM_cost(finance_data)
                    end
                end

                if year >= construction_year && year < retirement_year
                    if project_type != "BA" || project_type != "LDES"
                        emission_intensity = EIS.get_emission_intensity(project)
                        if project_name in keys(realized_market_data["capacity_factors_ed"])
                            output = realized_market_data["capacity_factors_ed"][project_name] * EIS.get_maxcap(project)
                            output_first_stage = realized_market_data["capacity_factors_$(first_stage)"][project_name] * EIS.get_maxcap(project)
                            heat_rate_curve = EIS.get_heat_rate_curve(EIS.get_tech(project))
                            marginal_cost = EIS.calculate_marginal_cost(heat_rate_curve, output, EIS.get_fuel_cost(EIS.get_tech(project))) ./ Int(round((60 / rt_resolution)))#12
                            marginal_cost_first_stage = EIS.calculate_marginal_cost(heat_rate_curve, output_first_stage, EIS.get_fuel_cost(EIS.get_tech(project))) ./ Int(round((60 / rt_resolution)))#12
                            fuel_price = EIS.get_fuel_cost(EIS.get_tech(project))
                            if !isnothing(heat_rate_curve)
                                marginal_cost_first_stage = get_marginal_cost_corrected(heat_rate_curve, output_first_stage, fuel_price) ./ Int(round((60 / rt_resolution))) #12
                            end

                            carbon_emissions = EIS.calculate_carbon_emissions(emission_intensity, heat_rate_curve, output) ./ Int(round((60 / rt_resolution))) #12
                            carbon_emissions_first_stage = EIS.calculate_carbon_emissions(emission_intensity, heat_rate_curve, output_first_stage) ./ Int(round((60 / rt_resolution))) #12
                            carbon_emissions_test_first_stage = zeros(size(output_first_stage, 2))
                            if !isnothing(heat_rate_curve)
                                carbon_emissions_first_stage = get_carbon_emissions_corrected(emission_intensity, heat_rate_curve, output_first_stage) ./ Int(round((60 / rt_resolution))) #12
                            end
                            carbon_tax = carbon_tax_vector[year]
                            if year >= 1
                                fuel_cost = marginal_cost .* reshape(output, num_hours)
                                if !isnan(carbon_tax) && !isnan(sum(carbon_emissions))
                                    carbon_cost = carbon_emissions * carbon_tax
                                else
                                    carbon_cost = zeros(num_hours)
                                end
                                fuel_cost_first_stage = marginal_cost_first_stage .* reshape(output_first_stage, num_hours)
                                if !isnan(carbon_tax) && !isnan(sum(carbon_emissions_first_stage))
                                    carbon_cost_first_stage = carbon_emissions_first_stage * carbon_tax
                                else
                                    carbon_cost_first_stage = zeros(num_hours)
                                end
                            end
                        end
                    end
                    if haskey(realized_market_data["start_up_costs"], project_name)
                        if year >= 1
                            start_up_cost = reshape(realized_market_data["start_up_costs"][project_name], num_hours)
                            shut_down_cost = reshape(realized_market_data["shut_down_costs"][project_name], num_hours)
                        end
                    end
                end

                # calculate generator dispatch cost and revenue
                if project_name in keys(realized_market_data["capacity_factors_md"])
                    gen_out_md = realized_market_data["capacity_factors_md"][project_name][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                end

                if project_name in keys(realized_market_data["capacity_factors_uc"])
                    gen_out_uc = realized_market_data["capacity_factors_uc"][project_name][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                end

                if project_name in keys(realized_market_data["capacity_factors_ed"])
                    gen_out_ed = realized_market_data["capacity_factors_ed"][project_name][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                end
                gen_out_md_revenue = reshape(gen_out_md .* realized_market_data["energy_price_md"][project_zone, 1, :], num_hours)
                gen_out_ed_revenue = reshape(gen_out_ed .* realized_market_data["energy_price_ed"][project_zone, 1, :], num_hours)
                gen_out_uc_revenue = reshape(gen_out_uc .* realized_market_data["energy_price_uc"][project_zone, 1, :], num_hours)
                gen_out_uc_md_diff = reshape((gen_out_uc - gen_out_md) .* realized_market_data["energy_price_uc"][project_zone, 1, :], num_hours)
                gen_out_ed_uc_diff = reshape((gen_out_ed - gen_out_uc) .* realized_market_data["energy_price_ed"][project_zone, 1, :], num_hours)

                total_gen_out = gen_out_md_revenue + gen_out_uc_md_diff + gen_out_ed_uc_diff

                # calculate reserve revenues

                if project_name in keys(realized_market_data["reserve_perc_md"])
                    reg_up_md = realized_market_data["reserve_perc_md"][project_name]["Reg_Up"][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                    reg_down_md = realized_market_data["reserve_perc_md"][project_name]["Reg_Down"][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                    primary_md = realized_market_data["reserve_perc_md"][project_name]["Primary"][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                    sync_md = realized_market_data["reserve_perc_md"][project_name]["Synchronous"][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                end

                if project_name in keys(realized_market_data["reserve_perc_uc"])
                    reg_up_uc = realized_market_data["reserve_perc_uc"][project_name]["Reg_Up"][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                    reg_down_uc = realized_market_data["reserve_perc_uc"][project_name]["Reg_Down"][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                    primary_uc = realized_market_data["reserve_perc_uc"][project_name]["Primary"][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                    sync_uc = realized_market_data["reserve_perc_uc"][project_name]["Synchronous"][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                end

                if project_name in keys(realized_market_data["reserve_perc_ed"])
                    reg_up_ed = realized_market_data["reserve_perc_ed"][project_name]["Reg_Up"][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                    reg_down_ed = realized_market_data["reserve_perc_ed"][project_name]["Reg_Down"][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                    primary_ed = realized_market_data["reserve_perc_ed"][project_name]["Primary"][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                    sync_ed = realized_market_data["reserve_perc_ed"][project_name]["Synchronous"][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                end

                reg_up_md_revenue = reshape(reg_up_md .* realized_market_data["reserve_price_md"]["Reg_Up"][1, :], num_hours)
                reg_up_ed_revenue = reshape(reg_up_ed .* realized_market_data["reserve_price_ed"]["Reg_Up"][1, :], num_hours)
                reg_up_uc_revenue = reshape(reg_up_uc .* realized_market_data["reserve_price_uc"]["Reg_Up"][1, :], num_hours)
                reg_up_uc_md_diff = reshape((reg_up_uc - reg_up_md) .* realized_market_data["reserve_price_uc"]["Reg_Up"][1, :], num_hours)
                reg_up_ed_uc_diff = reshape((reg_up_ed - reg_up_uc) .* realized_market_data["reserve_price_ed"]["Reg_Up"][1, :], num_hours)

                reg_down_md_revenue = reshape(reg_down_md .* realized_market_data["reserve_price_md"]["Reg_Down"][1, :], num_hours)
                reg_down_ed_revenue = reshape(reg_down_ed .* realized_market_data["reserve_price_ed"]["Reg_Down"][1, :], num_hours)
                reg_down_uc_revenue = reshape(reg_down_uc .* realized_market_data["reserve_price_uc"]["Reg_Down"][1, :], num_hours)
                reg_down_uc_md_diff = reshape((reg_down_uc - reg_down_md) .* realized_market_data["reserve_price_uc"]["Reg_Down"][1, :], num_hours)
                reg_down_ed_uc_diff = reshape((reg_down_ed - reg_down_uc) .* realized_market_data["reserve_price_ed"]["Reg_Down"][1, :], num_hours)

                primary_md_revenue = reshape(primary_md .* realized_market_data["reserve_price_md"]["Primary"][1, :], num_hours)
                primary_ed_revenue = reshape(primary_ed .* realized_market_data["reserve_price_ed"]["Primary"][1, :], num_hours)
                primary_uc_revenue = reshape(primary_uc .* realized_market_data["reserve_price_uc"]["Primary"][1, :], num_hours)
                primary_uc_md_diff = reshape((primary_uc - primary_md) .* realized_market_data["reserve_price_uc"]["Primary"][1, :], num_hours)
                primary_ed_uc_diff = reshape((primary_ed - primary_uc) .* realized_market_data["reserve_price_ed"]["Primary"][1, :], num_hours)

                sync_md_revenue = reshape(sync_md .* realized_market_data["reserve_price_md"]["Synchronous"][1, :], num_hours)
                sync_ed_revenue = reshape(sync_ed .* realized_market_data["reserve_price_ed"]["Synchronous"][1, :], num_hours)
                sync_uc_revenue = reshape(sync_uc .* realized_market_data["reserve_price_uc"]["Synchronous"][1, :], num_hours)
                sync_uc_md_diff = reshape((sync_uc - sync_md) .* realized_market_data["reserve_price_uc"]["Synchronous"][1, :], num_hours)
                sync_ed_uc_diff = reshape((sync_ed - sync_uc) .* realized_market_data["reserve_price_ed"]["Synchronous"][1, :], num_hours)

                total_reg_up = reg_up_md_revenue + reg_up_uc_md_diff + reg_up_ed_uc_diff
                total_reg_down = reg_down_md_revenue + reg_down_uc_md_diff + reg_down_ed_uc_diff
                total_primary = primary_md_revenue + primary_uc_md_diff + primary_ed_uc_diff
                total_sync = sync_md_revenue + sync_uc_md_diff + sync_ed_uc_diff
                total_flex_up = flex_up_md
                total_flex_down = flex_down_md

                if first_stage == "md"
                    gen_out_first_stage = gen_out_md_revenue
                    reg_up_first_stage = reg_up_md_revenue
                    reg_down_first_stage = reg_down_md_revenue
                    primary_first_stage = primary_md_revenue
                    sync_first_stage = sync_md_revenue
                else
                    gen_out_first_stage = gen_out_uc_revenue
                    reg_up_first_stage = reg_up_uc_revenue
                    reg_down_first_stage = reg_down_uc_revenue
                    primary_first_stage = primary_uc_revenue
                    sync_first_stage = sync_uc_revenue
                end

                # add all project wise costs to the hourly costs

                hourly_fuel_cost += fuel_cost
                hourly_carbon_cost += carbon_cost
                hourly_start_up_cost += start_up_cost
                hourly_shut_down_cost += shut_down_cost
                hourly_queue_cost += queue_cost
                hourly_investment_cost += investment_cost
                hourly_o_n_m_cost += o_n_m_cost
                hourly_total_gen_out += total_gen_out
                hourly_total_reg_up += total_reg_up
                hourly_total_flex_up += total_flex_up
                hourly_total_reg_down += total_reg_down
                hourly_total_flex_down += total_flex_down
                hourly_total_primary += total_primary
                hourly_total_sync += total_sync

                append!(cost_revenue_uplift_dict[scenario][project_type],
                    DataFrame(
                        "year" => repeat([year], num_hours),
                        "hour" => collect(1:num_hours),
                        "period" => map(x -> ceil(x / period_length), collect(1:num_hours)),
                        "project" => project_name,
                        "investment" => investment_cost,
                        "queue" => queue_cost,
                        "O_n_M" => -1 * o_n_m_cost,
                        "fuel" => -1 .* fuel_cost,
                        "carbon" => -1 .* carbon_cost,
                        "start_up" => -1 .* start_up_cost,
                        "shut_down" => -1 .* shut_down_cost,
                        "lost_load" => -1 * lost_load_cost,
                        "insufficient_reserve" => -1 * insufficient_reserve_cost,
                        "gen" => total_gen_out,
                        "reg_up" => total_reg_up,
                        "reg_down" => total_reg_down,
                        "primary" => total_primary,
                        "sync" => total_sync,
                    )
                )

                append!(cost_revenue_uplift_first_stage_dict[scenario][project_type],
                    DataFrame(
                        "year" => repeat([year], num_hours),
                        "hour" => collect(1:num_hours),
                        "period" => map(x -> ceil(x / period_length), collect(1:num_hours)),
                        "project" => project_name,
                        "investment" => investment_cost,
                        "queue" => queue_cost,
                        "O_n_M" => -1 * o_n_m_cost,
                        "fuel" => -1 .* fuel_cost_first_stage,
                        "carbon" => -1 .* carbon_cost_first_stage,
                        "start_up" => -1 .* start_up_cost,
                        "shut_down" => -1 .* shut_down_cost,
                        "lost_load" => -1 * lost_load_cost,
                        "insufficient_reserve" => -1 * insufficient_reserve_cost,
                        "gen" => gen_out_first_stage,
                        "reg_up" => reg_up_first_stage,
                        "reg_down" => reg_down_first_stage,
                        "primary" => primary_first_stage,
                        "sync" => sync_first_stage,
                    )
                )

                append!(cost_revenue_uplift_by_investor[scenario][investor],
                    DataFrame(
                        "year" => repeat([year], num_hours),
                        "hour" => collect(1:num_hours),
                        "period" => map(x -> ceil(x / period_length), collect(1:num_hours)),
                        "project" => project_name,
                        "investment" => investment_cost,
                        "queue" => queue_cost,
                        "O_n_M" => -1 * o_n_m_cost,
                        "fuel" => -1 .* fuel_cost,
                        "carbon" => -1 .* carbon_cost,
                        "start_up" => -1 .* start_up_cost,
                        "shut_down" => -1 .* shut_down_cost,
                        "lost_load" => -1 * lost_load_cost,
                        "insufficient_reserve" => -1 * insufficient_reserve_cost,
                        "gen" => total_gen_out,
                        "reg_up" => total_reg_up,
                        "reg_down" => total_reg_down,
                        "primary" => total_primary,
                        "sync" => total_sync,
                    )
                )

                append!(cost_revenue_uplift_first_stage_by_investor[scenario][investor],
                    DataFrame(
                        "year" => repeat([year], num_hours),
                        "hour" => collect(1:num_hours),
                        "period" => map(x -> ceil(x / period_length), collect(1:num_hours)),
                        "project" => project_name,
                        "investment" => investment_cost,
                        "queue" => queue_cost,
                        "O_n_M" => -1 * o_n_m_cost,
                        "fuel" => -1 .* fuel_cost_first_stage,
                        "carbon" => -1 .* carbon_cost_first_stage,
                        "start_up" => -1 .* start_up_cost,
                        "shut_down" => -1 .* shut_down_cost,
                        "lost_load" => lost_load_cost,
                        "insufficient_reserve" => insufficient_reserve_cost,
                        "gen" => gen_out_first_stage,
                        "reg_up" => reg_up_first_stage,
                        "reg_down" => reg_down_first_stage,
                        "primary" => primary_first_stage,
                        "sync" => sync_first_stage,
                    )
                )

                # append!(hourly_revenue_breakdown_dict[scenario][project_type],
                #     DataFrame(
                #         "year" => year,
                #         "hour" => collect(1:num_hours),
                #         "project" => project_name,
                #         "output_md" => gen_out_md,
                #         "prices_md * output_md" => gen_out_md_revenue,
                #         "output_uc" => gen_out_uc,
                #         "prices_uc * output_uc" => gen_out_uc_revenue,
                #         "output_ed" => gen_out_ed,
                #         "prices_ed * output_ed" => gen_out_ed_revenue,
                #         "prices_uc * (output_uc - output_md)" => gen_out_uc_md_diff,
                #         "prices_ed * (output_ed - output_uc)" => gen_out_ed_uc_diff,
                #         "total_net_gen_revenue" => total_gen_out,
                #         "reg_up_md" => reg_up_md,
                #         "reg_up_prices_md * reg_up_md" => reg_up_md_revenue,
                #         "reg_up_uc" => reg_up_uc,
                #         "reg_up_prices_uc * reg_up_uc" => reg_up_uc_revenue,
                #         "reg_up_ed" => reg_up_ed,
                #         "reg_up_prices_ed * reg_up_ed" => reg_up_ed_revenue,
                #         "reg_up_prices_uc * (reg_up_uc - reg_up_md)" => reg_up_uc_md_diff,
                #         "reg_up_prices_ed * (reg_up_ed - reg_up_uc)" => reg_up_ed_uc_diff,
                #         "total_net_reg_up_revenue" => total_reg_up,
                #         "reg_down_md" => reg_down_md,
                #         "reg_down_prices_md * reg_down_md" => reg_down_md_revenue,
                #         "reg_down_uc" => reg_down_uc,
                #         "reg_down_prices_uc * reg_down_uc" => reg_down_uc_revenue,
                #         "reg_down_ed" => reg_down_ed,
                #         "reg_down_prices_ed * reg_down_ed" => reg_down_ed_revenue,
                #         "reg_down_prices_uc * (reg_down_uc - reg_down_md)" => reg_down_uc_md_diff,
                #         "reg_down_prices_ed * (reg_down_ed - reg_down_uc)" => reg_down_ed_uc_diff,
                #         "total_net_reg_down_revenue" => total_reg_down,
                #         "primary_md" => primary_md,
                #         "primary_prices_md * primary_md" => primary_md_revenue,
                #         "primary_uc" => primary_uc,
                #         "primary_prices_uc * primary_uc" => primary_uc_revenue,
                #         "primary_ed" => primary_ed,
                #         "primary_prices_ed * primary_ed" => primary_ed_revenue,
                #         "primary_prices_uc * (primary_uc - primary_md)" => primary_uc_md_diff,
                #         "primary_prices_ed * (primary_ed - primary_uc)" => primary_ed_uc_diff,
                #         "total_net_primary_revenue" => total_primary,
                #         "sync_md" => sync_md,
                #         "sync_prices_md * sync_md" => sync_md_revenue,
                #         "sync_uc" => sync_uc,
                #         "sync_prices_uc * sync_uc" => sync_uc_revenue,
                #         "sync_ed" => sync_ed,
                #         "sync_prices_ed * sync_ed" => sync_ed_revenue,
                #         "sync_prices_uc * (sync_uc - sync_md)" => sync_uc_md_diff,
                #         "sync_prices_ed * (sync_ed - sync_uc)" => sync_ed_uc_diff,
                #         "total_net_sync_revenue" => total_sync,
                #     ),
                # )

            end

            # append!(hourly_cashflows_df,
            #     DataFrame(
            #         "year" => repeat([year], num_hours),
            #         "hour" => collect(1:num_hours),
            #         "period" => map(x -> ceil(x / period_length), collect(1:num_hours)),
            #         "investment" => hourly_investment_cost,
            #         "queue" => hourly_queue_cost,
            #         "O_n_M" => -1 * hourly_o_n_m_cost,
            #         "fuel" => -1 .* hourly_fuel_cost,
            #         "carbon" => -1 .* hourly_carbon_cost,
            #         "start_up" => -1 .* hourly_start_up_cost,
            #         "shut_down" => -1 .* hourly_shut_down_cost,
            #         "lost_load" => -1 .* lost_load_cost,
            #         "insufficient_reserve" => -1 .* insufficient_reserve_cost,
            #         "gen" => hourly_total_gen_out,
            #         "reg_up" => hourly_total_reg_up,
            #         "reg_down" => hourly_total_reg_down,
            #         "primary" => hourly_total_primary,
            #         "sync" => hourly_total_sync,
            #     )
            # )

        end
    end
    for (type, hourly_cost_revenue_df) in cost_revenue_uplift_dict[scenario]
        grouped_cost_by_type = groupby(hourly_cost_revenue_df, [:year, :period])
        grouped_cost_by_type = combine(grouped_cost_by_type, numcols .=> sum .=> numcols)
        grouped_cost_by_type[!, "uplift"] = map(x -> max(-x, 0), sum([grouped_cost_by_type[!, col] for col in uplift_columns]))
        cost_revenue_uplift_dict[scenario][type] = grouped_cost_by_type
    end

    for (type, hourly_cost_revenue_df) in cost_revenue_uplift_first_stage_dict[scenario]
        grouped_cost_by_type = groupby(hourly_cost_revenue_df, [:year, :period])
        grouped_cost_by_type = combine(grouped_cost_by_type, numcols .=> sum .=> numcols)
        grouped_cost_by_type[!, "uplift"] = map(x -> max(-x, 0), sum([grouped_cost_by_type[!, col] for col in uplift_columns]))
        cost_revenue_uplift_first_stage_dict[scenario][type] = grouped_cost_by_type
    end

    for (investor, hourly_cost_revenue_df) in cost_revenue_uplift_by_investor[scenario]
        grouped_cost_by_type = groupby(hourly_cost_revenue_df, [:year, :period])
        grouped_cost_by_type = combine(grouped_cost_by_type, numcols .=> sum .=> numcols)
        grouped_cost_by_type[!, "uplift"] = map(x -> max(-x, 0), sum([grouped_cost_by_type[!, col] for col in uplift_columns]))
        cost_revenue_uplift_by_investor[scenario][investor] = grouped_cost_by_type
    end

    for (investor, hourly_cost_revenue_df) in cost_revenue_uplift_first_stage_by_investor[scenario]
        grouped_cost_by_type = groupby(hourly_cost_revenue_df, [:year, :period])
        grouped_cost_by_type = combine(grouped_cost_by_type, numcols .=> sum .=> numcols)
        grouped_cost_by_type[!, "uplift"] = map(x -> max(-x, 0), sum([grouped_cost_by_type[!, col] for col in uplift_columns]))
        cost_revenue_uplift_first_stage_by_investor[scenario][investor] = grouped_cost_by_type
    end

    # for (type, hourly_revenue_breakdown_df) in hourly_revenue_breakdown_dict[scenario]
    #     revenue_numcols = [column for column in names(hourly_revenue_breakdown_df) if !(column in ["year", "hour", "project"])]
    #     grouped_hourly_revenue = groupby(hourly_revenue_breakdown_df, [:year, :hour])
    #     grouped_hourly_revenue = combine(grouped_hourly_revenue, revenue_numcols .=> sum .=> revenue_numcols)
    #     grouped_hourly_revenue = innerjoin(grouped_hourly_revenue, price_df, on=[:year, :hour], order=:left)
    #     select!(grouped_hourly_revenue,
    #         [
    #             "year",
    #             "hour",
    #             "output_md",
    #             price_md_columns...,
    #             "avg_price_md",
    #             "prices_md * output_md",
    #             "output_uc",
    #             price_uc_columns...,
    #             "avg_price_uc",
    #             "prices_uc * output_uc",
    #             "output_ed",
    #             price_ed_columns...,
    #             "avg_price_ed",
    #             "prices_ed * output_ed",
    #             "prices_uc * (output_uc - output_md)",
    #             "prices_ed * (output_ed - output_uc)",
    #             "total_net_gen_revenue",
    #             "reg_up_md",
    #             "reg_up_price_md",
    #             "reg_up_prices_md * reg_up_md",
    #             "reg_up_uc",
    #             "reg_up_price_uc",
    #             "reg_up_prices_uc * reg_up_uc",
    #             "reg_up_ed",
    #             "reg_up_price_ed",
    #             "reg_up_prices_ed * reg_up_ed",
    #             "reg_up_prices_uc * (reg_up_uc - reg_up_md)",
    #             "reg_up_prices_ed * (reg_up_ed - reg_up_uc)",
    #             "total_net_reg_up_revenue",
    #             "reg_down_md",
    #             "reg_down_price_md",
    #             "reg_down_prices_md * reg_down_md",
    #             "reg_down_uc",
    #             "reg_down_price_uc",
    #             "reg_down_prices_uc * reg_down_uc",
    #             "reg_down_ed",
    #             "reg_down_price_ed",
    #             "reg_down_prices_ed * reg_down_ed",
    #             "reg_down_prices_uc * (reg_down_uc - reg_down_md)",
    #             "reg_down_prices_ed * (reg_down_ed - reg_down_uc)",
    #             "total_net_reg_down_revenue",
    #             "primary_md",
    #             "primary_price_md",
    #             "primary_prices_md * primary_md",
    #             "primary_uc",
    #             "primary_price_uc",
    #             "primary_prices_uc * primary_uc",
    #             "primary_ed",
    #             "primary_price_ed",
    #             "primary_prices_ed * primary_ed",
    #             "primary_prices_uc * (primary_uc - primary_md)",
    #             "primary_prices_ed * (primary_ed - primary_uc)",
    #             "total_net_primary_revenue",
    #             "sync_md",
    #             "sync_price_md",
    #             "sync_prices_md * sync_md",
    #             "sync_uc",
    #             "sync_price_uc",
    #             "sync_prices_uc * sync_uc",
    #             "sync_ed",
    #             "sync_price_ed",
    #             "sync_prices_ed * sync_ed",
    #             "sync_prices_uc * (sync_uc - sync_md)",
    #             "sync_prices_ed * (sync_ed - sync_uc)",
    #             "total_net_sync_revenue",
    #         ]
    #     )
    #     hourly_revenue_breakdown_dict[scenario][type] = grouped_hourly_revenue
    # end

    # grouped_hourly_cashflows_df = groupby(hourly_cashflows_df, [:year, :period])
    # grouped_hourly_cashflows_df = combine(grouped_hourly_cashflows_df, numcols .=> sum .=> numcols)
    # grouped_hourly_cashflows_df[!, "uplift"] = map(x -> max(-x, 0), sum([grouped_hourly_cashflows_df[!, col] for col in uplift_columns]))

    # hourly_cashflows_df[!, "uplift"] .= 0.0
    # hourly_cashflows_df[!, "index"] = collect(1:nrow(hourly_cashflows_df))
    # last_indices = combine(groupby(hourly_cashflows_df, [:year, :period])) do subdf
    #     DataFrame(last_index = last(filter(row -> row.year == subdf.year[1] && row.period == subdf.period[1], hourly_cashflows_df)).index)
    # end

    # for i in eachrow(last_indices)
    #     hourly_cashflows_df[i.last_index, "uplift"] = first(filter(row -> row.year == i.year && row.period == i.period, grouped_hourly_cashflows_df)).uplift
    # end

    # hourly_cashflows_df = select!(hourly_cashflows_df, Not([:index]))

    return (cost_revenue_uplift_dict, cost_revenue_uplift_by_investor, hourly_revenue_breakdown_dict, cost_revenue_uplift_first_stage_dict, cost_revenue_uplift_first_stage_by_investor, hourly_cashflows_df)
end

"""
    load_realized_market_data_dict(results_dir, scenario, num_years)

Realized market data of years 1..num_years of one run, keyed by `(year, scenario)` and inserted in year order (the
order `calculate_uplift` iterates the keys in, so its row order is unchanged).
"""
function load_realized_market_data_dict(results_dir::String, scenario::String, num_years::Integer)
    d = Dict{Tuple{Int64,String},Dict{String,Any}}()
    for y in 1:num_years
        d[(y, scenario)] = @timeit TO "load_realized_market_data" EIS.load_realized_market_data(joinpath(results_dir, "$scenario", "realized_market_data", "year_$(y).h5"))
    end
    return d
end

function prepare_output(scena_value::String, scenario::String,
    work_dir::String,
    results_dir::String,
    categoryvector::Vector{String},
    resource_types::Vector{String},
    num_years::Number=15;
    case_data_dir::Union{Nothing,String}=nothing,
    # Data the caller already loaded for this run (emis_post_processing.jl loads it once and shares it with
    # extra_process and parse_net_load). `nothing` = load it here, as before.
    preloaded_simulation=nothing,          # EIS.load_simulation(run, num_years)
    preloaded_sample_simulation=nothing,   # EIS.load_simulation(run, 1)
    preloaded_market_data=nothing,         # load_realized_market_data_dict(results_dir, scenario, num_years)
)
    @timeit TO "datastructures initialization" begin
        sample_simulation_data = isnothing(preloaded_sample_simulation) ?
            (@timeit TO "load_simulation" EIS.load_simulation(joinpath(results_dir, scenario), 1)) : preloaded_sample_simulation

        sample_case = EIS.get_case(sample_simulation_data)
        rt_resolution = EIS.get_rt_resolution(sample_case)
        da_resolution = EIS.get_da_resolution(sample_case)
        
        gen_out_types = vcat(resource_types)

        # Determine scenario type, and first market settlement stage either with muti-day pr without multi-day
        # first market stage is md for with multi-day and uc for without multi-day
        if occursin("w_md", scenario)
            scenario_type = "w_md"
            first_stage = "md"
        else
            scenario_type = "wo_md"
            first_stage = "uc"
        end

        cost_types = ["investment", "queue", "O_n_M", "fuel", "carbon", "start_up", "shut_down", "lost_load", "insufficient_reserve"]
        @info "Creating empty dictionary and vector placeholders..."
        existing_projects_by_type = Dict(case => Dict(t => 0.0 for t in resource_types) for case in readdir(results_dir))
        gen_cap_stack_df_dict = Dict(case => Dict(t => 0.0 for t in resource_types) for case in readdir(results_dir))

        simulation_data_dict = Dict{String,Any}()
        case_name_dict = Dict{String,String}()
        cost_by_type = Dict(case => Dict(c => 0.0 for c in cost_types) for case in readdir(results_dir))
        cost_by_type_first_stage = Dict()
        cost_by_type_first_stage[first_stage] = Dict(case => Dict(c => 0.0 for c in cost_types) for case in readdir(results_dir))
        total_inertia_shortfall_magnitude = Dict((y, case) => 0.0 for case in readdir(results_dir), y in 1:num_years)
        total_inertia_shortfall_count = Dict((y, case) => 0.0 for case in readdir(results_dir), y in 1:num_years)
        total_inertia_shortfall_percentage = Dict((y, case) => 0.0 for case in readdir(results_dir), y in 1:num_years)

        investors = EIS.get_name.(EIS.get_investors(sample_simulation_data))
        markets = keys(EIS.get_markets(sample_simulation_data))

        realized_revenues_dict = Dict((m, y, c) => 0.0 for m in markets, y in 1:num_years, c in readdir(results_dir))
        realized_market_data_dict = isnothing(preloaded_market_data) ? Dict{Tuple{Int64,String},Dict{String,Any}}() : preloaded_market_data

        existing_new_projects_by_type = Dict(case => Dict(t => 0.0 for t in resource_types) for case in readdir(results_dir))
        gen_output_by_type = Dict(case => Dict(t => 0.0 for t in gen_out_types) for case in readdir(results_dir))

        #----- 2) Reporting parameters exporting to xlsx files: 8 parameters -----
        # Total installed Capacity for all cases
        gen_cap_stack_df_dict = Dict(cat => DataFrame() for cat in categoryvector)
        # New installed Capacity for all cases
        new_gen_cap_stack_df_dict = Dict(cat => DataFrame() for cat in categoryvector)
        # Generation Outputs for all cases
        gen_output_stack_df_dict = Dict(cat => DataFrame() for cat in categoryvector)
        # Realized Revenues for all cases
        realized_revenue_stack_df_dict = Dict(cat => DataFrame() for cat in categoryvector)
        realized_sum_revenue_stack_df_dict = Dict(cat => DataFrame() for cat in categoryvector)
        # Realized Revenues but only for the first market stage
        realized_revenue_first_stage_stack_df_dict = Dict()
        realized_revenue_first_stage_stack_df_dict[first_stage] = Dict(cat => DataFrame() for cat in categoryvector)
        realized_sum_revenue_first_stage_stack_df_dict = Dict()
        realized_sum_revenue_first_stage_stack_df_dict[first_stage] = Dict(cat => DataFrame() for cat in categoryvector)

        # Variables to calulate the relaized revenue by market products for the first stage
        realized_revenues_first_stage_dict = Dict()
        realized_revenues_first_stage_dict[first_stage] = Dict((m, y, c) => 0.0 for m in markets, y in 1:num_years, c in readdir(results_dir))

        realized_revenues_first_stage_by_tech_dict = Dict()
        realized_revenues_first_stage_by_tech_dict[first_stage] = Dict((t, m, y, c) => 0.0 for t in resource_types, m in markets, y in 1:num_years, c in readdir(results_dir))

        realized_revenues_first_stage_by_investor_dict = Dict()
        realized_revenues_first_stage_by_investor_dict[first_stage] = Dict((i, m, y, c) => 0.0 for i in investors, m in markets, y in 1:num_years, c in readdir(results_dir))

        yearly_cashflow_df_dict = Dict(cat => DataFrame() for cat in categoryvector)
        yearly_cashflow_first_stage_df_dict = Dict()
        yearly_cashflow_first_stage_df_dict[first_stage] = Dict(cat => DataFrame() for cat in categoryvector)

        # Investor NPVs for all cases
        npv_df_dict = Dict(cat => DataFrame() for cat in categoryvector)
        # Total Costs for all cases
        cost_df_dict = Dict(cat => DataFrame() for cat in categoryvector)
        cost_df_dict_first_stage = Dict()
        cost_df_dict_first_stage[first_stage] = Dict(cat => DataFrame() for cat in categoryvector)

        for cat in categoryvector
            gen_cap_stack_df_dict[cat][!, :Case] = []
            new_gen_cap_stack_df_dict[cat][!, :Case] = []
            gen_output_stack_df_dict[cat][!, :Case] = []
            realized_revenue_stack_df_dict[cat][!, :Case] = []
            realized_sum_revenue_stack_df_dict[cat][!, :Case] = []
            realized_revenue_first_stage_stack_df_dict[first_stage][cat][!, :Case] = []
            realized_sum_revenue_first_stage_stack_df_dict[first_stage][cat][!, :Case] = []
            yearly_cashflow_df_dict[cat][!, :Case] = []
            yearly_cashflow_df_dict[cat][!, :Year] = []
            yearly_cashflow_first_stage_df_dict[first_stage][cat][!, :Case] = []
            yearly_cashflow_first_stage_df_dict[first_stage][cat][!, :Year] = []
            npv_df_dict[cat][!, :Case] = []
            cost_df_dict[cat][!, :Case] = []
            cost_df_dict_first_stage[first_stage][cat][!, :Case] = []
        end

        # Realized Revenues by tech for all cases
        realized_revenue_stack_by_tech_df_dict = Dict(cat => Dict(t => DataFrame() for t in resource_types) for cat in categoryvector)
        # Realized Revenues but only for the first market stage
        realized_revenue_first_stage_stack_by_tech_df_dict = Dict()
        realized_revenue_first_stage_stack_by_tech_df_dict[first_stage] = Dict(cat => Dict(t => DataFrame() for t in resource_types) for cat in categoryvector)
        # Realized Revenues by investor for all cases
        realized_revenue_stack_by_investor_df_dict = Dict(cat => Dict(i => DataFrame() for i in investors) for cat in categoryvector)
        # Realized Revenues but only for the first market stage
        realized_revenue_first_stage_stack_by_investor_df_dict = Dict()
        realized_revenue_first_stage_stack_by_investor_df_dict[first_stage] = Dict(cat => Dict(i => DataFrame() for i in investors) for cat in categoryvector)

        for cat in categoryvector
            for t in resource_types
                realized_revenue_stack_by_tech_df_dict[cat][t][!, :Case] = []
                realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][t][!, :Case] = []
            end
            for i in investors
                realized_revenue_stack_by_investor_df_dict[cat][i][!, :Case] = []
                realized_revenue_first_stage_stack_by_investor_df_dict[first_stage][cat][i][!, :Case] = []
            end
        end
        realized_revenues_by_tech_dict = Dict((t, m, y, c) => 0.0 for t in resource_types, m in markets, y in 1:num_years, c in readdir(results_dir))
        realized_revenues_by_investor_dict = Dict((i, m, y, c) => 0.0 for i in investors, m in markets, y in 1:num_years, c in readdir(results_dir))

        yearly_cost_dict = Dict((y, ct) => 0.0 for y in 1:num_years, ct in cost_types)
        yearly_cost_first_stage_dict = Dict()
        yearly_cost_first_stage_dict[first_stage] = Dict((y, ct) => 0.0 for y in 1:num_years, ct in cost_types)

        for cat in categoryvector
            if occursin(cat, scenario)
                for type in resource_types
                    gen_cap_stack_df_dict[cat][!, Symbol("$(type)")] = []
                    new_gen_cap_stack_df_dict[cat][!, Symbol("$(type)")] = []
                    gen_output_stack_df_dict[cat][!, Symbol("$(type)")] = []
                    for market in markets
                        realized_revenue_stack_df_dict[cat][!, Symbol("$(market)")] = []
                        realized_sum_revenue_stack_df_dict[cat][!, Symbol("$(market)")] = []
                        realized_revenue_stack_by_tech_df_dict[cat][type][!, Symbol("$(market)")] = []

                        realized_revenue_first_stage_stack_df_dict[first_stage][cat][!, Symbol("$(market)")] = []
                        realized_sum_revenue_first_stage_stack_df_dict[first_stage][cat][!, Symbol("$(market)")] = []
                        realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][type][!, Symbol("$(market)")] = []

                        yearly_cashflow_df_dict[cat][!, Symbol("$(market)")] = []
                        yearly_cashflow_first_stage_df_dict[first_stage][cat][!, Symbol("$(market)")] = []
                    end
                    # add uplift column
                    realized_revenue_stack_by_tech_df_dict[cat][type][!, :Uplift] = []
                    realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][type][!, :Uplift] = []
                end

                # add uplift column
                realized_revenue_stack_df_dict[cat][!, :Uplift] = []
                realized_sum_revenue_stack_df_dict[cat][!, :Uplift] = []

                realized_revenue_first_stage_stack_df_dict[first_stage][cat][!, :Uplift] = []
                realized_sum_revenue_first_stage_stack_df_dict[first_stage][cat][!, :Uplift] = []

                yearly_cashflow_df_dict[cat][!, :Uplift] = []
                yearly_cashflow_first_stage_df_dict[first_stage][cat][!, :Uplift] = []

                # gen_output_stack_df_dict[cat][!, :Curtailment] = []
                for i in investors
                    for market in markets
                        realized_revenue_stack_by_investor_df_dict[cat][i][!, Symbol("$(market)")] = []
                        realized_revenue_first_stage_stack_by_investor_df_dict[first_stage][cat][i][!, Symbol("$(market)")] = []
                    end
                    # add uplift column
                    realized_revenue_stack_by_investor_df_dict[cat][i][!, :Uplift] = []
                    realized_revenue_first_stage_stack_by_investor_df_dict[first_stage][cat][i][!, :Uplift] = []
                end

                for c in cost_types
                    cost_df_dict[cat][!, Symbol("$(c)")] = []
                    yearly_cashflow_df_dict[cat][!, Symbol("$(c)")] = []
                    yearly_cashflow_first_stage_df_dict[first_stage][cat][!, Symbol("$(c)")] = []
                    cost_df_dict_first_stage[first_stage][cat][!, Symbol("$(c)")] = []
                end
            end
        end

        # store lost load timestamps
        lost_load_timestamps = DataFrame("year" => [], "hour" => [], "lost_load" => [])

        @info "Start loading data..."

        simulation_data = isnothing(preloaded_simulation) ?
            (@timeit TO "load_simulation" EIS.load_simulation(joinpath(results_dir, scenario), num_years)) : preloaded_simulation
        projects_all = EIS.get_decidedprojects(simulation_data)
        zones = unique(EIS.get_zone.(EIS.get_tech.(projects_all)))

        if isnothing(case_data_dir)
            if EIS.get_vre_reserves(EIS.get_case(simulation_data))
                case_data_dir = joinpath(work_dir, "EMIS_RTS_Analysis/$scenario") #"../EMIS_RTS_Analysis/$scenario"
            else
                case_data_dir = joinpath(work_dir, "../EMIS_RTS_Analysis_No_VRE_Reserves/$scenario")#"../EMIS_RTS_Analysis_No_VRE_Reserves/$scenario"
            end
        end


        total_cap = zeros(num_years)
        total_cap_by_tech = Dict(t => zeros(num_years) for t in resource_types)
        total_cap_by_investor = Dict(i => zeros(num_years) for i in investors)
        derating_data_dict = Dict(y => DataFrame() for y in 1:num_years)
        yearly_derated_cap = zeros(num_years)
        yearly_derated_cap_by_tech = Dict(t => zeros(num_years) for t in resource_types)
        yearly_derated_cap_by_investor = Dict(i => zeros(num_years) for i in investors)
        reserve_products = split(read_data(joinpath(case_data_dir, "markets_data", "reserve_products.csv"))[1, "all_products"], "; ")
        carbon_tax_vector = EIS.get_carbon_tax(simulation_data)
        c_tax_from_file = zeros(num_years)
        start_year = 2020
        for y in 1:num_years
            c_tax = read_data(joinpath(case_data_dir, "markets_data", "CarbonTax.csv"))
            c_tax_from_file[y] = c_tax[findfirst(x -> x == start_year + y - 1, c_tax[:, "Year"]), "\$/ton"]
        end
        # fill in carbon tax vector if not obtained from simulation data (in case of UC only simulation)
        for y in 1:num_years
            if isnan(carbon_tax_vector[y])
                carbon_tax_vector[y] = c_tax_from_file[y]
            end
        end

        #----- create empty placeholder data -----
        for cat in categoryvector
            if occursin(cat, scenario)
                push!(gen_cap_stack_df_dict[cat], (repeat([""], DataFrames.ncol(gen_cap_stack_df_dict[cat]))...,))
                gen_cap_stack_df_dict[cat][nrow(gen_cap_stack_df_dict[cat]), :Case] = scenario

                push!(new_gen_cap_stack_df_dict[cat], (repeat([""], DataFrames.ncol(new_gen_cap_stack_df_dict[cat]))...,))
                new_gen_cap_stack_df_dict[cat][nrow(new_gen_cap_stack_df_dict[cat]), :Case] = scenario

                push!(gen_output_stack_df_dict[cat], (repeat([""], DataFrames.ncol(gen_output_stack_df_dict[cat]))...,))
                gen_output_stack_df_dict[cat][nrow(gen_output_stack_df_dict[cat]), :Case] = scenario

                push!(realized_revenue_stack_df_dict[cat], (repeat([""], DataFrames.ncol(realized_revenue_stack_df_dict[cat]))...,))
                realized_revenue_stack_df_dict[cat][nrow(realized_revenue_stack_df_dict[cat]), :Case] = scenario

                push!(realized_sum_revenue_stack_df_dict[cat], (repeat([""], DataFrames.ncol(realized_sum_revenue_stack_df_dict[cat]))...,))
                realized_sum_revenue_stack_df_dict[cat][nrow(realized_sum_revenue_stack_df_dict[cat]), :Case] = scenario

                push!(realized_revenue_first_stage_stack_df_dict[first_stage][cat], (repeat([""], DataFrames.ncol(realized_revenue_first_stage_stack_df_dict[first_stage][cat]))...,))
                realized_revenue_first_stage_stack_df_dict[first_stage][cat][nrow(realized_revenue_first_stage_stack_df_dict[first_stage][cat]), :Case] = scenario

                push!(realized_sum_revenue_first_stage_stack_df_dict[first_stage][cat], (repeat([""], DataFrames.ncol(realized_sum_revenue_first_stage_stack_df_dict[first_stage][cat]))...,))
                realized_sum_revenue_first_stage_stack_df_dict[first_stage][cat][nrow(realized_sum_revenue_first_stage_stack_df_dict[first_stage][cat]), :Case] = scenario

                push!(cost_df_dict[cat], (repeat([""], DataFrames.ncol(cost_df_dict[cat]))...,))
                cost_df_dict[cat][nrow(cost_df_dict[cat]), :Case] = scenario

                push!(cost_df_dict_first_stage[first_stage][cat], (repeat([""], DataFrames.ncol(cost_df_dict_first_stage[first_stage][cat]))...,))
                cost_df_dict_first_stage[first_stage][cat][nrow(cost_df_dict_first_stage[first_stage][cat]), :Case] = scenario

                for t in resource_types
                    push!(realized_revenue_stack_by_tech_df_dict[cat][t], (repeat([""], DataFrames.ncol(realized_revenue_stack_by_tech_df_dict[cat][t]))...,))
                    realized_revenue_stack_by_tech_df_dict[cat][t][nrow(realized_revenue_stack_by_tech_df_dict[cat][t]), :Case] = scenario

                    push!(realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][t], (repeat([""], DataFrames.ncol(realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][t]))...,))
                    realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][t][nrow(realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][t]), :Case] = scenario
                end

                for i in investors
                    push!(realized_revenue_stack_by_investor_df_dict[cat][i], (repeat([""], DataFrames.ncol(realized_revenue_stack_by_investor_df_dict[cat][i]))...,))
                    realized_revenue_stack_by_investor_df_dict[cat][i][nrow(realized_revenue_stack_by_investor_df_dict[cat][i]), :Case] = scenario

                    push!(realized_revenue_first_stage_stack_by_investor_df_dict[first_stage][cat][i], (repeat([""], DataFrames.ncol(realized_revenue_first_stage_stack_by_investor_df_dict[first_stage][cat][i]))...,))
                    realized_revenue_first_stage_stack_by_investor_df_dict[first_stage][cat][i][nrow(realized_revenue_first_stage_stack_by_investor_df_dict[first_stage][cat][i]), :Case] = scenario
                end

                for y in 1:num_years
                    push!(yearly_cashflow_df_dict[cat], (repeat([""], DataFrames.ncol(yearly_cashflow_df_dict[cat]))...,))
                    yearly_cashflow_df_dict[cat][nrow(yearly_cashflow_df_dict[cat]), :Case] = scenario
                    yearly_cashflow_df_dict[cat][nrow(yearly_cashflow_df_dict[cat]), :Year] = y
                    push!(yearly_cashflow_first_stage_df_dict[first_stage][cat], (repeat([""], DataFrames.ncol(yearly_cashflow_first_stage_df_dict[first_stage][cat]))...,))
                    yearly_cashflow_first_stage_df_dict[first_stage][cat][nrow(yearly_cashflow_first_stage_df_dict[first_stage][cat]), :Case] = scenario
                    yearly_cashflow_first_stage_df_dict[first_stage][cat][nrow(yearly_cashflow_first_stage_df_dict[first_stage][cat]), :Year] = y
                end
            end
        end
    end
    #-----------------------------------------
    # Load and process scenario results
    #-----------------------------------------
    # scenario =  readdir(results_dir)[1]

    #----- load market related data -----
    @timeit TO "load market data" begin
        @info "Start loading market related data..."
        for y in 1:num_years
            #----- load realized market data -----
            # scenario = "Sienna_Test_High_RPS"
            if !haskey(realized_market_data_dict, (y, scenario))   # preloaded by the caller
                realized_market_data_dict[(y, scenario)] = @timeit TO "load_realized_market_data" EIS.load_realized_market_data(joinpath(results_dir, "$scenario", "realized_market_data", "year_$(y).h5"))
            end

            #----- load derating data for later use -----
            if isfile(joinpath(results_dir, "$scenario", "derating_data", scena_value, "derating_data_year_$(y).h5"))
                derating_data_dict[y] = EIS.load_derating_factors(joinpath(results_dir, "$scenario", "derating_data", scena_value, "derating_data_year_$(y).h5"))
            else
                derating_data_dict[y] = EIS.load_derating_factors(joinpath(results_dir, "$scenario", "derating_data", scena_value, "derating_data_year_$(1).h5"))
            end

            #----- add loss load cost to cost_by_type -----
            yearly_lost_load = sum(realized_market_data_dict[(y, scenario)]["energy_voll"]) * energy_penalty * 100 / Int(round((60 / rt_resolution)))
            cost_by_type[scenario]["lost_load"] += yearly_lost_load
            cost_by_type_first_stage[first_stage][scenario]["lost_load"] += yearly_lost_load

            #----- load reserve panelty data & add to cost_by_type -----
            yearly_insufficient_reserve = 0.0
            for r in reserve_products
                if r == "Flex_Up" || r == "Reg_Up" || r == "Flex_Down" || r == "Reg_Down"
                    reserve_penalty = read_data(joinpath(case_data_dir, "markets_data", "$(EIS.get_reserve_penalty(EIS.get_case(simulation_data)))_reserve_penalty", "$(r).csv"))[1, "price_cap"]
                elseif r == "Primary" || r == "Synchronous"
                    reserve_penalty = read_data(joinpath(case_data_dir, "markets_data", "$(EIS.get_reserve_penalty(EIS.get_case(simulation_data)))_reserve_penalty", "$(r).csv"))[1, "penalty"]
                end
                yearly_insufficient_reserve += sum(realized_market_data_dict[(y, scenario)]["reserve_voll"][r]) * reserve_penalty * 100
            end

            yearly_insufficient_reserve += sum(realized_market_data_dict[(y, scenario)]["inertia_voll"]) * inertia_panelty * 100 / Int(round((60 / rt_resolution)))
            cost_by_type[scenario]["insufficient_reserve"] += yearly_insufficient_reserve
            cost_by_type_first_stage[first_stage][scenario]["insufficient_reserve"] += yearly_insufficient_reserve

            yearly_cost_dict[y, "insufficient_reserve"] = yearly_insufficient_reserve
            yearly_cost_dict[y, "lost_load"] = yearly_lost_load
            yearly_cost_first_stage_dict[first_stage][y, "insufficient_reserve"] = yearly_insufficient_reserve
            yearly_cost_first_stage_dict[first_stage][y, "lost_load"] = yearly_lost_load

            #----- load inertia panelty data -----
            # revisit this if condition
            if occursin("Inertia", scenario)
                total_inertia_shortfall_magnitude[(y, scenario)] = sum(realized_market_data_dict[(y, scenario)]["inertia_voll"]) * 100 / Int(round((60 / rt_resolution)))#12
                total_inertia_shortfall_count[(y, scenario)] = length(findall(x -> x > 1, realized_market_data_dict[(y, scenario)]["inertia_voll"]))
                total_inertia_shortfall_percentage[(y, scenario)] = total_inertia_shortfall_count[(y, scenario)] / (num_siip_steps * 24 * Int(round((60 / rt_resolution)))) #8760*12
            end
        end




        fuel_cost_dict = Dict((i, t, m, y, c) => 0.0 for i in investors, t in resource_types, m in markets, y in 1:num_years, c in readdir(results_dir))
        carbon_cost_dict = Dict((i, t, m, y, c) => 0.0 for i in investors, t in resource_types, m in markets, y in 1:num_years, c in readdir(results_dir))
        for project in projects_all
            finance_data = EIS.get_finance_data(project)
            name = EIS.get_name(project)
            construction_year = EIS.get_construction_year(project)
            decision_year = EIS.get_decision_year(project)
            end_life_year = EIS.get_end_life_year(project)
            retirement_year = EIS.get_retirement_year(project)
            annual_cashflow = EIS.get_annual_cashflow(finance_data)
            investor = EIS.get_ownedby(finance_data)
            zone = EIS.get_zone(EIS.get_tech(project))

            realized_profit = EIS.get_realized_profit(finance_data)
            init_year = findfirst(x -> x < 0, annual_cashflow)

            #----- load project investment cost & add to cost_by_type  -----
            # Queue cost is the interconnection queue cost which is a fixed cost paid the first 2 years when the decision to build a project is taken.
            # Therefore, the only cashflow in the first two years of a project's lifetime is the cost paid in the interconnection queue, and then the construction/investment cost is paid the year after that.
            if !(isnothing(init_year)) && (annual_cashflow[1] <= 0)
                if !isnan(annual_cashflow[init_year])
                    cost_by_type[scenario]["queue"] -= annual_cashflow[init_year]
                    cost_by_type_first_stage[first_stage][scenario]["queue"] -= annual_cashflow[init_year]
                else
                    # @warn "Project $(name) has no queue cost even though its annual cashflow in year 1 is negative. init_year: $(init_year)"
                end
                if !isnan(annual_cashflow[init_year+1])
                    cost_by_type[scenario]["queue"] -= annual_cashflow[init_year+1]
                    cost_by_type_first_stage[first_stage][scenario]["queue"] -= annual_cashflow[init_year+1]
                else
                    # @warn "Project $(name) has no queue cost even though its annual cashflow in year 2 is negative. init_year+1: $(init_year+1)"
                end
                if !isnan(annual_cashflow[init_year+2])
                    cost_by_type[scenario]["investment"] -= annual_cashflow[init_year+2]
                    cost_by_type_first_stage[first_stage][scenario]["investment"] -= annual_cashflow[init_year+2]
                else
                    # @warn "Project $(name) has no investment cost even though its annual cashflow in year 3 is negative. init_year+2: $(init_year+2)"
                end
            end

            #----- load project FOM cost & add to cost_by_type -----
            if retirement_year > construction_year
                for k in construction_year:min(num_years, (retirement_year - 1))
                    cost_by_type[scenario]["O_n_M"] += EIS.get_fixed_OM_cost(finance_data)
                end
            end


            for t in resource_types
                if t == EIS.get_type(EIS.get_tech(project))
                    #----- load existing project capcaity  -----
                    if num_years >= construction_year && retirement_year > num_years # replace 15 by the simulation year
                        existing_projects_by_type[scenario][t] += EIS.get_maxcap(project)
                        if occursin("investor", name)
                            existing_new_projects_by_type[scenario][t] += EIS.get_maxcap(project)
                        end
                    end

                    for y in 1:num_years
                        # availability_data = read_data(joinpath(case_data_dir, "timeseries_data_files", "$scena_value", "sim_year_$y","Availability", "REAL_TIME_availability.csv"))
                        if y >= construction_year && retirement_year > y
                            realized_market_data = realized_market_data_dict[(y, scenario)]
                            if haskey(realized_market_data["start_up_costs"], name)
                                #----- derate project capacity  -----
                                total_cap[y] += EIS.get_maxcap(project)
                                total_cap_by_tech[t][y] += EIS.get_maxcap(project)
                                total_cap_by_investor[investor][y] += EIS.get_maxcap(project)
                                if EIS.get_type(EIS.get_tech(project)) == "PVe" || EIS.get_type(EIS.get_tech(project)) == "WT" #occursin("WT", name) || occursin("PV", name) || occursin("WIND", name)
                                    yearly_derated_cap[y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "existing_$(EIS.get_type(EIS.get_tech(project)))_$(EIS.get_zone(EIS.get_tech(project)))"]
                                    yearly_derated_cap_by_tech[t][y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "existing_$(EIS.get_type(EIS.get_tech(project)))_$(EIS.get_zone(EIS.get_tech(project)))"]
                                    yearly_derated_cap_by_investor[investor][y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "existing_$(EIS.get_type(EIS.get_tech(project)))_$(EIS.get_zone(EIS.get_tech(project)))"]
                                elseif EIS.get_type(EIS.get_tech(project)) == "BA" || EIS.get_type(EIS.get_tech(project)) == "LDES" #occursin("BA", name)
                                    yearly_derated_cap[y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "STOR_4"]
                                    yearly_derated_cap_by_tech[t][y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "STOR_4"]
                                    yearly_derated_cap_by_investor[investor][y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "STOR_4"]
                                else
                                    yearly_derated_cap[y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "$(EIS.get_type(EIS.get_tech(project)))"]
                                    yearly_derated_cap_by_tech[t][y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "$(EIS.get_type(EIS.get_tech(project)))"]
                                    yearly_derated_cap_by_investor[investor][y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "$(EIS.get_type(EIS.get_tech(project)))"]
                                end

                                if y >= 1
                                    #----- load project start_up and shut_down cost & add to cost_by_type -----
                                    cost_by_type[scenario]["start_up"] += sum(realized_market_data["start_up_costs"][name])
                                    cost_by_type[scenario]["shut_down"] += sum(realized_market_data["shut_down_costs"][name])
                                    cost_by_type_first_stage[first_stage][scenario]["start_up"] += sum(realized_market_data["start_up_costs"][name])
                                    cost_by_type_first_stage[first_stage][scenario]["shut_down"] += sum(realized_market_data["shut_down_costs"][name])
                                end

                                #----- calculate project fuel and carbon related outputs & add to cost_by_type -----
                                if EIS.get_type(EIS.get_tech(project)) != "BA" || EIS.get_type(EIS.get_tech(project)) != "LDES" #!(occursin("BA", name))
                                    emission_intensity = EIS.get_emission_intensity(project)
                                    output = realized_market_data["capacity_factors_ed"][EIS.get_name(project)] * EIS.get_maxcap(project)
                                    output_first_stage = realized_market_data["capacity_factors_$(first_stage)"][EIS.get_name(project)] * EIS.get_maxcap(project)
                                    heat_rate_curve = EIS.get_heat_rate_curve(EIS.get_tech(project))
                                    marginal_cost = EIS.calculate_marginal_cost(heat_rate_curve, output, EIS.get_fuel_cost(EIS.get_tech(project))) ./ Int(round((60 / rt_resolution)))#12
                                    marginal_cost_first_stage = EIS.calculate_marginal_cost(heat_rate_curve, output_first_stage, EIS.get_fuel_cost(EIS.get_tech(project))) ./ Int(round((60 / rt_resolution)))#12
                                    fuel_price = EIS.get_fuel_cost(EIS.get_tech(project))
                                    if !isnothing(heat_rate_curve)
                                        marginal_cost_first_stage = get_marginal_cost_corrected(heat_rate_curve, output_first_stage, fuel_price) ./ Int(round((60 / rt_resolution)))
                                    end
                                    carbon_emissions = EIS.calculate_carbon_emissions(emission_intensity, heat_rate_curve, output) ./ Int(round((60 / rt_resolution))) #12
                                    carbon_emissions_first_stage = EIS.calculate_carbon_emissions(emission_intensity, heat_rate_curve, output_first_stage) ./ Int(round((60 / rt_resolution)))
                                    if !isnothing(heat_rate_curve)
                                        carbon_emissions_first_stage = get_carbon_emissions_corrected(emission_intensity, heat_rate_curve, output_first_stage) ./ Int(round((60 / rt_resolution)))
                                    end
                                    carbon_tax = carbon_tax_vector[y]
                                    if y >= 1
                                        cost_by_type[scenario]["fuel"] += sum((marginal_cost[i] * output[1, i]) for i in 1:size(output, 2))
                                        if !isnan(carbon_tax) && !isnan(sum(carbon_emissions))
                                            cost_by_type[scenario]["carbon"] += sum(carbon_emissions) * carbon_tax
                                            cost_by_type_first_stage[first_stage][scenario]["carbon"] += sum(carbon_emissions_first_stage) * carbon_tax
                                        end
                                        cost_by_type_first_stage[first_stage][scenario]["fuel"] += sum((marginal_cost_first_stage[i] * output_first_stage[1, i]) for i in 1:size(output_first_stage, 2))
                                    end
                                end

                                #----- load generation outputs for the last simulation year -----
                                if y == num_years
                                    if EIS.get_name(project) in keys(realized_market_data["capacity_factors_ed"])
                                        gen_output_by_type[scenario][t] += sum(filter(x -> x >= 0, realized_market_data["capacity_factors_ed"][EIS.get_name(project)][1, :])) * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))# 12
                                        # if typeof(project) == EIS.RenewableGenEMIS{Existing}
                                        #     # 360 or 365?
                                        #     if in(EIS.get_name(project), names(availability_data))
                                        #         availability_raw = availability_data[1:(num_siip_steps*24*Int(round((60/rt_resolution)))), Symbol(EIS.get_name(project))]
                                        #     elseif in("$(t)_$(zone)", names(availability_data))
                                        #         availability_raw = availability_data[1:(num_siip_steps*24*Int(round((60/rt_resolution)))), Symbol("$(t)_$(zone)")]
                                        #     else
                                        #         error("project availiability data not found!")
                                        #     end
                                        # gen_output_by_type[scenario]["Curtailment"] += sum((availability_raw - realized_market_data["capacity_factors_ed"][EIS.get_name(project)][1, 1:8760])) * EIS.get_maxcap(project) / Int(round((60/rt_resolution)))#12
                                        # end
                                    end
                                end

                                #----- load proejct realized revenue by market product -----
                                for product in EIS.get_name.(EIS.get_products(project))
                                    if product == :Energy && (EIS.get_type(EIS.get_tech(project)) != "BA" || EIS.get_type(EIS.get_tech(project)) != "LDES")
                                        total_fuel_cost = sum((marginal_cost[i] * output[1, i]) for i in 1:size(output, 2))
                                        if !isnan(carbon_tax) && !isnan(sum(carbon_emissions))
                                            total_carbon_cost = sum(carbon_emissions) * carbon_tax
                                        else
                                            total_carbon_cost = 0.0
                                        end
                                        realized_revenues_dict[product, y, scenario] += realized_profit[product, y] + total_fuel_cost + total_carbon_cost
                                        realized_revenues_by_tech_dict[t, product, y, scenario] += realized_profit[product, y] + total_fuel_cost + total_carbon_cost
                                        realized_revenues_by_investor_dict[investor, product, y, scenario] += realized_profit[product, y] + total_fuel_cost + total_carbon_cost
                                        fuel_cost_dict[investor, t, product, y, scenario] = total_fuel_cost
                                        carbon_cost_dict[investor, t, product, y, scenario] = total_carbon_cost

                                    else
                                        realized_revenues_dict[product, y, scenario] += realized_profit[product, y]
                                        realized_revenues_by_tech_dict[t, product, y, scenario] += realized_profit[product, y]
                                        realized_revenues_by_investor_dict[investor, product, y, scenario] += realized_profit[product, y]
                                        fuel_cost_dict[investor, t, product, y, scenario] = 0
                                        carbon_cost_dict[investor, t, product, y, scenario] = 0
                                    end

                                    #----- load project realized revenue for the first stage by market product -----
                                    if product == :Energy
                                        gen_key = "capacity_factors_" * first_stage
                                        prices_key = "energy_price_" * first_stage
                                        gen_output = realized_market_data[gen_key][EIS.get_name(project)][1, :] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                                        prices = realized_market_data[prices_key][zone, 1, :]
                                        realized_revenues_first_stage_dict[first_stage][product, y, scenario] += sum(gen_output .* prices)
                                        realized_revenues_first_stage_by_tech_dict[first_stage][t, product, y, scenario] += sum(gen_output .* prices)
                                        realized_revenues_first_stage_by_investor_dict[first_stage][investor, product, y, scenario] += sum(gen_output .* prices)


                                    elseif product == :Reg_Down || product == :Flex_Down || product == :Reg_Up || product == :Flex_Up || product == :Primary || product == :Synchronous
                                        product_str = String(product)
                                        res_key = "reserve_perc_" * first_stage
                                        prices_key = "reserve_price_" * first_stage
                                        res_output = realized_market_data[res_key][EIS.get_name(project)][product_str] * EIS.get_maxcap(project) / Int(round((60 / rt_resolution)))
                                        prices = realized_market_data[prices_key][product_str]
                                        realized_revenues_first_stage_dict[first_stage][product, y, scenario] += sum(res_output .* prices)
                                        realized_revenues_first_stage_by_tech_dict[first_stage][t, product, y, scenario] += sum(res_output .* prices)
                                        realized_revenues_first_stage_by_investor_dict[first_stage][investor, product, y, scenario] += sum(res_output .* prices)
                                    else
                                        realized_revenues_first_stage_dict[first_stage][product, y, scenario] = realized_revenues_dict[product, y, scenario]
                                        realized_revenues_first_stage_by_tech_dict[first_stage][t, product, y, scenario] = realized_revenues_by_tech_dict[t, product, y, scenario]
                                        realized_revenues_first_stage_by_investor_dict[first_stage][investor, product, y, scenario] = realized_revenues_by_investor_dict[investor, product, y, scenario]
                                    end
                                end
                            end
                        end
                    end
                end
            end
        end
    end


    #------ calculate uplift payment based on hourly costs and revenues
    @timeit TO "calculate uplift" begin
        cost_revenue_uplift_by_tech_dict, cost_revenue_uplift_by_investor_dict, hourly_revenue_breakdown_dict, cost_revenue_uplift_first_stage_dict, cost_revenue_uplift_first_stage_by_investor, hourly_cashflows_df = calculate_uplift(realized_market_data_dict, scenario, rt_resolution, projects_all, carbon_tax_vector, reserve_products, EIS.get_case(simulation_data), case_data_dir)
    end

    # lost_load_timestamps = append!(lost_load_timestamps, (filter(row -> row.lost_load < 0, hourly_cashflows_df)[:, [:year, :hour, :lost_load]]))

    keys_array = collect(keys(carbon_cost_dict))
    values_array = collect(values(carbon_cost_dict))
    df = DataFrame(investor=[key[1] for key in keys_array],
        year=[key[4] for key in keys_array],
        value=values_array)
    grouped_carbon_cost_by_investor_dict = combine(groupby(df, [:investor, :year]), :value => sum)

    keys_array = collect(keys(fuel_cost_dict))
    values_array = collect(values(fuel_cost_dict))
    df = DataFrame(investor=[key[1] for key in keys_array],
        year=[key[4] for key in keys_array],
        value=values_array)
    grouped_fuel_cost_by_investor_dict = combine(groupby(df, [:investor, :year]), :value => sum)

    keys_array = collect(keys(realized_revenues_by_investor_dict))
    values_array = collect(values(realized_revenues_by_investor_dict))
    df = DataFrame(investor=[key[1] for key in keys_array],
        year=[key[3] for key in keys_array],
        value=values_array)
    grouped_realized_revenues_by_investor_dict = combine(groupby(df, [:investor, :year]), :value => sum)

    keys_array = collect(keys(carbon_cost_dict))
    values_array = collect(values(carbon_cost_dict))
    df = DataFrame(investor=[key[2] for key in keys_array],
        year=[key[4] for key in keys_array],
        value=values_array)
    grouped_carbon_cost_by_tech_dict = combine(groupby(df, [:investor, :year]), :value => sum)

    keys_array = collect(keys(fuel_cost_dict))
    values_array = collect(values(fuel_cost_dict))
    df = DataFrame(investor=[key[2] for key in keys_array],
        year=[key[4] for key in keys_array],
        value=values_array)
    grouped_fuel_cost_by_tech_dict = combine(groupby(df, [:investor, :year]), :value => sum)

    keys_array = collect(keys(realized_revenues_by_tech_dict))
    values_array = collect(values(realized_revenues_by_tech_dict))
    df = DataFrame(investor=[key[1] for key in keys_array],
        year=[key[3] for key in keys_array],
        value=values_array)
    grouped_realized_revenues_by_tech_dict = combine(groupby(df, [:investor, :year]), :value => sum)



    #----- load capacity, generation, system cost & market revenue  -----
    @timeit TO "load capacity, generation, system cost & market revenue" begin
        @info "Start loading capacity, generation, system cost & market revenue related data..."
        for cat in categoryvector
            if occursin(cat, scenario)
                #----- load project/generator capacity and generation  -----
                for t in resource_types
                    gen_cap_stack_df_dict[cat][findfirst(gen_cap_stack_df_dict[cat].Case .== scenario), Symbol("$(t)")] = existing_projects_by_type[scenario][t]
                    new_gen_cap_stack_df_dict[cat][findfirst(new_gen_cap_stack_df_dict[cat].Case .== scenario), Symbol("$(t)")] = existing_new_projects_by_type[scenario][t]
                    gen_output_stack_df_dict[cat][findfirst(gen_output_stack_df_dict[cat].Case .== scenario), Symbol("$(t)")] = gen_output_by_type[scenario][t]
                end
                # gen_output_stack_df_dict[cat][findfirst(gen_output_stack_df_dict[cat].Case .== scenario), :Curtailment] = gen_output_by_type[scenario]["Curtailment"]

                #----- load system costs -----
                for c in cost_types
                    cost_df_dict[cat][findfirst(cost_df_dict[cat].Case .== scenario), Symbol("$(c)")] = cost_by_type[scenario][c]
                    if c in keys(cost_by_type_first_stage[first_stage][scenario])
                        cost_df_dict_first_stage[first_stage][cat][findfirst(cost_df_dict_first_stage[first_stage][cat].Case .== scenario), Symbol("$(c)")] = cost_by_type_first_stage[first_stage][scenario][c]
                    end
                end

                cap_year_count = Dict(t => 0 for t in resource_types)

                for y in 1:num_years
                    for t in resource_types
                        if total_cap_by_tech[t][y] > 0
                            cap_year_count[t] += 1
                        end
                    end
                end

                #----- load market revenues: total by market, by technology, by investor and by year -----
                for market in keys(EIS.get_markets(simulation_data))
                    market_total_revenue = 0.0
                    market_sum_total_revenue = 0.0
                    market_total_revenue_by_tech = Dict(t => 0.0 for t in resource_types)
                    market_total_revenue_by_investor = Dict(i => 0.0 for i in investors)

                    market_total_revenue_first_stage = 0.0
                    market_sum_total_revenue_first_stage = 0.0
                    market_total_revenue_first_stage_by_tech = Dict()
                    market_total_revenue_first_stage_by_tech[first_stage] = Dict(t => 0.0 for t in resource_types)
                    market_total_revenue_first_stage_by_investor = Dict()
                    market_total_revenue_first_stage_by_investor[first_stage] = Dict(i => 0.0 for i in investors)

                    for y in 1:num_years # 1:num_years
                        #=
                        if market == :Capacity && y < EIS.get_capacity_forward_years(simulation_data) && EIS.get_markets(simulation_data)[:Capacity]
                            realized_revenues_dict[(market, y, scenario)] = max_capacity_mkt_price * yearly_derated_cap[y]
                            realized_revenues_first_stage_dict[first_stage][(market, y, scenario)] = max_capacity_mkt_price * yearly_derated_cap[y]
                            for t in resource_types
                                realized_revenues_by_tech_dict[(t, market, y, scenario)] = max_capacity_mkt_price * yearly_derated_cap_by_tech[t][y]
                                realized_revenues_first_stage_by_tech_dict[first_stage][(t, market, y, scenario)] = max_capacity_mkt_price * yearly_derated_cap_by_tech[t][y]
                            end
                            for i in investors
                                realized_revenues_by_investor_dict[(i, market, y, scenario)] = max_capacity_mkt_price * yearly_derated_cap_by_investor[i][y]
                                realized_revenues_first_stage_by_investor_dict[first_stage][(i, market, y, scenario)] = max_capacity_mkt_price * yearly_derated_cap_by_investor[i][y]
                            end
                        end
                        =#

                        market_total_revenue += realized_revenues_dict[(market, y, scenario)] / total_cap[y]
                        market_sum_total_revenue += realized_revenues_dict[(market, y, scenario)]

                        market_total_revenue_first_stage += realized_revenues_first_stage_dict[first_stage][(market, y, scenario)] / total_cap[y]
                        market_sum_total_revenue_first_stage += realized_revenues_first_stage_dict[first_stage][(market, y, scenario)]

                        for t in resource_types
                            if total_cap_by_tech[t][y] > 0
                                market_total_revenue_by_tech[t] += realized_revenues_by_tech_dict[(t, market, y, scenario)]
                                market_total_revenue_first_stage_by_tech[first_stage][t] += realized_revenues_first_stage_by_tech_dict[first_stage][(t, market, y, scenario)]
                            end
                        end
                        for i in investors
                            if total_cap_by_investor[i][y] > 0
                                market_total_revenue_by_investor[i] += realized_revenues_by_investor_dict[(i, market, y, scenario)]
                                market_total_revenue_first_stage_by_investor[first_stage][i] += realized_revenues_first_stage_by_investor_dict[first_stage][(i, market, y, scenario)]
                            end
                        end

                        realized_revenue_stack_df_dict[cat][findfirst(realized_revenue_stack_df_dict[cat].Case .== scenario), Symbol("$(market)")] = market_total_revenue
                        realized_sum_revenue_stack_df_dict[cat][findfirst(realized_sum_revenue_stack_df_dict[cat].Case .== scenario), Symbol("$(market)")] = market_sum_total_revenue

                        realized_revenue_first_stage_stack_df_dict[first_stage][cat][findfirst(realized_revenue_stack_df_dict[cat].Case .== scenario), Symbol("$(market)")] = market_total_revenue_first_stage
                        realized_sum_revenue_first_stage_stack_df_dict[first_stage][cat][findfirst(realized_sum_revenue_stack_df_dict[cat].Case .== scenario), Symbol("$(market)")] = market_sum_total_revenue_first_stage
                        for t in resource_types
                            if cap_year_count[t] == 0
                                realized_revenue_stack_by_tech_df_dict[cat][t][findfirst(realized_revenue_stack_by_tech_df_dict[cat][t].Case .== scenario), Symbol("$(market)")] = 0.0
                                realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][t][findfirst(realized_revenue_stack_by_tech_df_dict[cat][t].Case .== scenario), Symbol("$(market)")] = 0.0
                            else
                                realized_revenue_stack_by_tech_df_dict[cat][t][findfirst(realized_revenue_stack_by_tech_df_dict[cat][t].Case .== scenario), Symbol("$(market)")] = market_total_revenue_by_tech[t]
                                realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][t][findfirst(realized_revenue_stack_by_tech_df_dict[cat][t].Case .== scenario), Symbol("$(market)")] = market_total_revenue_first_stage_by_tech[first_stage][t]
                            end
                        end
                        for i in investors
                            realized_revenue_stack_by_investor_df_dict[cat][i][findfirst(realized_revenue_stack_by_investor_df_dict[cat][i].Case .== scenario), Symbol("$(market)")] = market_total_revenue_by_investor[i]
                            realized_revenue_first_stage_stack_by_investor_df_dict[first_stage][cat][i][findfirst(realized_revenue_stack_by_investor_df_dict[cat][i].Case .== scenario), Symbol("$(market)")] = market_total_revenue_first_stage_by_investor[first_stage][i]
                        end

                        # populate yearly cashflows
                        yearly_cashflow_df_dict[cat][findfirst((yearly_cashflow_df_dict[cat].Year .== y)), Symbol("$(market)")] = realized_revenues_dict[(market, y, scenario)]
                        yearly_cashflow_first_stage_df_dict[first_stage][cat][findfirst((yearly_cashflow_first_stage_df_dict[first_stage][cat].Year .== y)), Symbol("$(market)")] = realized_revenues_first_stage_dict[first_stage][(market, y, scenario)]
                    end

                end

                total_uplift = 0.0
                total_uplift_sum = 0.0

                total_uplift_first_stage = 0.0
                total_uplift_first_stage_sum = 0.0
                for y in 1:num_years
                    # add uplift
                    yearly_uplift = sum(sum(cost_revenue_uplift_by_investor_dict[scenario][investor][cost_revenue_uplift_by_investor_dict[scenario][investor].year.==y, :uplift]) for investor in investors)
                    total_uplift += yearly_uplift / total_cap[y]
                    total_uplift_sum += yearly_uplift
                    realized_revenue_stack_df_dict[cat][findfirst(realized_revenue_stack_df_dict[cat].Case .== scenario), :Uplift] = total_uplift
                    realized_sum_revenue_stack_df_dict[cat][findfirst(realized_sum_revenue_stack_df_dict[cat].Case .== scenario), :Uplift] = total_uplift_sum

                    yearly_uplift_first_stage = sum(sum(cost_revenue_uplift_first_stage_by_investor[scenario][investor][cost_revenue_uplift_first_stage_by_investor[scenario][investor].year.==y, :uplift]) for investor in investors)
                    total_uplift_first_stage += yearly_uplift_first_stage / total_cap[y]
                    total_uplift_first_stage_sum += yearly_uplift_first_stage
                    realized_revenue_first_stage_stack_df_dict[first_stage][cat][findfirst(realized_revenue_first_stage_stack_df_dict[first_stage][cat].Case .== scenario), :Uplift] = total_uplift_first_stage
                    realized_sum_revenue_first_stage_stack_df_dict[first_stage][cat][findfirst(realized_sum_revenue_first_stage_stack_df_dict[first_stage][cat].Case .== scenario), :Uplift] = total_uplift_first_stage_sum

                    yearly_cashflow_df_dict[cat][findfirst((yearly_cashflow_df_dict[cat].Year .== y)), :Uplift] = total_uplift
                    yearly_cashflow_first_stage_df_dict[first_stage][cat][findfirst((yearly_cashflow_first_stage_df_dict[first_stage][cat].Year .== y)), :Uplift] = total_uplift_first_stage
                end
                # add uplift for all years by tech
                for t in resource_types
                    if t in keys(cost_revenue_uplift_by_tech_dict[scenario])
                        realized_revenue_stack_by_tech_df_dict[cat][t][findfirst(realized_revenue_stack_by_tech_df_dict[cat][t].Case .== scenario), :Uplift] = sum(cost_revenue_uplift_by_tech_dict[scenario][t].uplift)
                        realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][t][findfirst(realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][t].Case .== scenario), :Uplift] = sum(cost_revenue_uplift_first_stage_dict[scenario][t].uplift)
                    else
                        realized_revenue_stack_by_tech_df_dict[cat][t][findfirst(realized_revenue_stack_by_tech_df_dict[cat][t].Case .== scenario), :Uplift] = 0.0
                        realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][t][findfirst(realized_revenue_first_stage_stack_by_tech_df_dict[first_stage][cat][t].Case .== scenario), :Uplift] = 0.0
                    end
                end
                # add uplift for all years by investor
                for i in investors
                    realized_revenue_stack_by_investor_df_dict[cat][i][findfirst(realized_revenue_stack_by_investor_df_dict[cat][i].Case .== scenario), :Uplift] = sum(cost_revenue_uplift_by_investor_dict[scenario][i].uplift)
                    realized_revenue_first_stage_stack_by_investor_df_dict[first_stage][cat][i][findfirst(realized_revenue_first_stage_stack_by_investor_df_dict[first_stage][cat][i].Case .== scenario), :Uplift] = sum(cost_revenue_uplift_first_stage_by_investor[scenario][i].uplift)
                end
            end
        end


        # ----- ----
        all_cost_dict = Dict((i, t, y, ct) => 0.0 for i in investors, t in resource_types, y in 1:num_years, ct in cost_types)
        all_cost_dict_first_stage = Dict(first_stage => Dict((i, t, y, ct) => 0.0 for i in investors, t in resource_types, y in 1:num_years, ct in cost_types))
        for project in projects_all
            finance_data = EIS.get_finance_data(project)
            name = EIS.get_name(project)
            construction_year = EIS.get_construction_year(project)
            decision_year = EIS.get_decision_year(project)
            end_life_year = EIS.get_end_life_year(project)
            retirement_year = EIS.get_retirement_year(project)
            annual_cashflow = EIS.get_annual_cashflow(finance_data)
            investor = EIS.get_ownedby(finance_data)
            zone = EIS.get_zone(EIS.get_tech(project))
            type = EIS.get_type(EIS.get_tech(project))
            realized_profit = EIS.get_realized_profit(finance_data)
            init_year = findfirst(x -> x < 0, annual_cashflow)

            #----- load project investment cost & add to cost_by_type  -----
            # Queue cost is the interconnection queue cost which is a fixed cost paid the first 2 years when the decision to build a project is taken.
            # Therefore, the only cashflow in the first two years of a project's lifetime is the cost paid in the interconnection queue, and then the construction/investment cost is paid the year after that.
            if !(isnothing(init_year)) && (annual_cashflow[1] <= 0)
                if !isnan(annual_cashflow[init_year])
                    all_cost_dict[investor, type, init_year, "queue"] -= annual_cashflow[init_year]
                    all_cost_dict_first_stage[first_stage][investor, type, init_year, "queue"] -= annual_cashflow[init_year]
                    yearly_cost_dict[init_year, "queue"] -= annual_cashflow[init_year]
                    yearly_cost_first_stage_dict[first_stage][init_year, "queue"] -= annual_cashflow[init_year]
                end
                if !isnan(annual_cashflow[init_year+1])
                    all_cost_dict[investor, type, init_year, "queue"] -= annual_cashflow[init_year+1]
                    all_cost_dict_first_stage[first_stage][investor, type, init_year, "queue"] -= annual_cashflow[init_year+1]
                    yearly_cost_dict[init_year, "queue"] -= annual_cashflow[init_year+1]
                    yearly_cost_first_stage_dict[first_stage][init_year, "queue"] -= annual_cashflow[init_year+1]
                end
                if !isnan(annual_cashflow[init_year+2])
                    all_cost_dict[investor, type, init_year, "investment"] -= annual_cashflow[init_year+2]
                    all_cost_dict_first_stage[first_stage][investor, type, init_year, "investment"] -= annual_cashflow[init_year+2]
                    yearly_cost_dict[init_year, "investment"] -= annual_cashflow[init_year+2]
                    yearly_cost_first_stage_dict[first_stage][init_year, "investment"] -= annual_cashflow[init_year+2]
                end
            end

            #----- load project FOM cost & add to cost_by_type -----
            if retirement_year > construction_year
                for k in construction_year:min(num_years, (retirement_year - 1))
                    all_cost_dict[investor, type, k, "O_n_M"] += EIS.get_fixed_OM_cost(finance_data)
                    all_cost_dict_first_stage[first_stage][investor, type, k, "O_n_M"] += EIS.get_fixed_OM_cost(finance_data)
                    yearly_cost_dict[k, "O_n_M"] += EIS.get_fixed_OM_cost(finance_data)
                    yearly_cost_first_stage_dict[first_stage][k, "O_n_M"] += EIS.get_fixed_OM_cost(finance_data)
                end
            end
            for t in resource_types
                if t == EIS.get_type(EIS.get_tech(project))
                    for y in 1:num_years
                        # availability_data = read_data(joinpath(case_data_dir, "timeseries_data_files", "$scena_value", "sim_year_$y","Availability", "REAL_TIME_availability.csv"))
                        if y >= construction_year && retirement_year > y
                            realized_market_data = realized_market_data_dict[(y, scenario)]
                            if haskey(realized_market_data["start_up_costs"], name)
                                if y >= 1
                                    #----- load project start_up and shut_down cost & add to cost_by_type -----
                                    all_cost_dict[investor, t, y, "start_up"] += sum(realized_market_data["start_up_costs"][name])
                                    all_cost_dict[investor, t, y, "shut_down"] += sum(realized_market_data["shut_down_costs"][name])
                                    all_cost_dict_first_stage[first_stage][investor, t, y, "start_up"] += sum(realized_market_data["start_up_costs"][name])
                                    all_cost_dict_first_stage[first_stage][investor, t, y, "shut_down"] += sum(realized_market_data["shut_down_costs"][name])
                                    yearly_cost_dict[y, "start_up"] += sum(realized_market_data["start_up_costs"][name])
                                    yearly_cost_dict[y, "shut_down"] += sum(realized_market_data["shut_down_costs"][name])
                                    yearly_cost_first_stage_dict[first_stage][y, "start_up"] += sum(realized_market_data["start_up_costs"][name])
                                    yearly_cost_first_stage_dict[first_stage][y, "shut_down"] += sum(realized_market_data["shut_down_costs"][name])
                                end

                                #----- calculate project fuel and carbon related outputs & add to cost_by_type -----
                                if EIS.get_type(EIS.get_tech(project)) != "BA" || EIS.get_type(EIS.get_tech(project)) != "LDES" #!(occursin("BA", name))
                                    emission_intensity = EIS.get_emission_intensity(project)
                                    output = realized_market_data["capacity_factors_ed"][EIS.get_name(project)] * EIS.get_maxcap(project)
                                    output_first_stage = realized_market_data["capacity_factors_$(first_stage)"][EIS.get_name(project)] * EIS.get_maxcap(project)
                                    heat_rate_curve = EIS.get_heat_rate_curve(EIS.get_tech(project))
                                    marginal_cost = EIS.calculate_marginal_cost(heat_rate_curve, output, EIS.get_fuel_cost(EIS.get_tech(project))) ./ Int(round((60 / rt_resolution)))#12
                                    marginal_cost_first_stage = EIS.calculate_marginal_cost(heat_rate_curve, output_first_stage, EIS.get_fuel_cost(EIS.get_tech(project))) ./ Int(round((60 / rt_resolution)))#12
                                    fuel_price = EIS.get_fuel_cost(EIS.get_tech(project))
                                    if !isnothing(heat_rate_curve)
                                        marginal_cost_first_stage = get_marginal_cost_corrected(heat_rate_curve, output_first_stage, fuel_price) ./ Int(round((60 / rt_resolution)))#12
                                    end

                                    carbon_emissions = EIS.calculate_carbon_emissions(emission_intensity, heat_rate_curve, output) ./ Int(round((60 / rt_resolution))) #12
                                    carbon_emissions_first_stage = EIS.calculate_carbon_emissions(emission_intensity, heat_rate_curve, output_first_stage) ./ Int(round((60 / rt_resolution)))
                                    if !isnothing(heat_rate_curve)
                                        carbon_emissions_first_stage = get_carbon_emissions_corrected(emission_intensity, heat_rate_curve, output_first_stage) ./ Int(round((60 / rt_resolution)))
                                    end
                                    
                                    carbon_tax = carbon_tax_vector[y]
                                    if y >= 1
                                        fuel_cost = sum((marginal_cost[i] * output[1, i]) for i in 1:size(output, 2))
                                        all_cost_dict[investor, t, y, "fuel"] += fuel_cost
                                        if !isnan(carbon_tax) && !isnan(sum(carbon_emissions))
                                            carbon_cost = sum(carbon_emissions) * carbon_tax
                                        else
                                            carbon_cost = 0.0
                                        end
                                        all_cost_dict[investor, t, y, "carbon"] += carbon_cost
                                        fuel_cost_first_stage = sum((marginal_cost_first_stage[i] * output_first_stage[1, i]) for i in 1:size(output_first_stage, 2))
                                        all_cost_dict_first_stage[first_stage][investor, t, y, "fuel"] += fuel_cost_first_stage
                                        if !isnan(carbon_tax) && !isnan(sum(carbon_emissions_first_stage))
                                            carbon_cost_first_stage = sum(carbon_emissions_first_stage) * carbon_tax
                                        else
                                            carbon_cost_first_stage = 0.0
                                        end
                                        all_cost_dict_first_stage[first_stage][investor, t, y, "carbon"] += carbon_cost_first_stage

                                        yearly_cost_dict[y, "fuel"] += fuel_cost
                                        yearly_cost_dict[y, "carbon"] += carbon_cost
                                        yearly_cost_first_stage_dict[first_stage][y, "fuel"] += fuel_cost_first_stage
                                        yearly_cost_first_stage_dict[first_stage][y, "carbon"] += carbon_cost_first_stage
                                    end
                                end
                            end
                        end
                    end
                end
            end
        end


        #----- set this dictionary back to empty to free up memory (not when the caller shares it with extra_process) -----
        if isnothing(preloaded_market_data)
            for y in 1:num_years
                realized_market_data_dict[(y, scenario)] = Dict("Empty" => nothing)
            end
        end

        # add the annual costs
        for cat in categoryvector
            if occursin(cat, scenario)
                for y in 1:num_years
                    for cost in cost_types
                        cost_value = yearly_cost_dict[y, cost]
                        yearly_cashflow_df_dict[cat][findfirst((yearly_cashflow_df_dict[cat].Year .== y)), Symbol("$(cost)")] = -1 * cost_value
                        cost_value_first_stage = yearly_cost_first_stage_dict[first_stage][y, cost]
                        yearly_cashflow_first_stage_df_dict[first_stage][cat][findfirst((yearly_cashflow_first_stage_df_dict[first_stage][cat].Year .== y)), Symbol("$(cost)")] = -1 * cost_value_first_stage
                    end
                end
            end
        end


    end 

    #-----------------------------------------
    # NPV related calculation
    #-----------------------------------------
    # calculating the net present value of investor profits (and discounted to the first year of simulation)
    @timeit TO "calculate NPV" begin
        @info "Start calculating NPV..."
        #----- create empty placeholder data -----
        for investor in investors
            for cat in categoryvector
                npv_df_dict[cat][!, Symbol("NPV_$(investor)")] = []
            end
        end


        # simulation_data = load(joinpath(results_dir, scenario, "simulation_data.jld2"))["simulation_data"]

        #----- load cash flow data -----
        # use of number 10 here:
        # Some projects which get constructed in the last few years of the simulation will end up having an overall negative NPV if we don't consider the projected cash flows after the simulation horizon ends. 
        # So, I added the projected cashflows until 10 years after the simulation ends to avoid this issue of incorrect estimation of NPV for projects which will last longer than the simulation horizon. 
        # P.S. can use another number if the projects you are considering in your simulations last even longer than 10 years after the simulation ends.
        total_cash_flow = Dict(i => zeros(num_years + 10) for i in EIS.get_name.(EIS.get_investors(simulation_data)))

        #----- create empty placeholder data -----
        for cat in categoryvector
            if occursin(cat, scenario)
                push!(npv_df_dict[cat], (repeat([""], DataFrames.ncol(npv_df_dict[cat]))...,))
                npv_df_dict[cat][nrow(npv_df_dict[cat]), :Case] = scenario
            end
        end

        #----- add project-level cash flow data into total_cash_flow dictionary (i.e., summing up the profitability performance for each investor) -----
        projects = EIS.get_decidedprojects(simulation_data)
        for project in projects
            if occursin("investor", EIS.get_name(project))
                finance_data = EIS.get_finance_data(project)
                annual_cashflow = EIS.get_annual_cashflow(finance_data)

                #The cashflows for projects whose lifetime end before the NPV calculation horizon (i.e., simulation_horizon + 10 years) will be padded with zeros 
                # from their retirement year to the end of the NPV calculation horizon.
                if length(annual_cashflow) < num_years + 10
                    for k in 1:num_years+10-length(annual_cashflow)
                        push!(annual_cashflow, 0.0)
                    end
                end

                for y in 1:(num_years+10)
                    # Bashar used number 4 or 2 here for scaling & sanity check, can be removed
                    # if annual_cashflow[y] < 0
                    #     annual_cashflow[y] = annual_cashflow[y]/4
                    # else
                    #     annual_cashflow[y] = annual_cashflow[y]/2
                    # end
                    total_cash_flow[EIS.get_ownedby(finance_data)][y] += annual_cashflow[y]
                end
            end
        end

        #----- calculate NPV values from total_cash_flow -----
        for cat in categoryvector
            if occursin(cat, scenario)
                for investor in EIS.get_name.(EIS.get_investors(simulation_data))
                    npv_df_dict[cat][findfirst(npv_df_dict[cat].Case .== scenario), Symbol("NPV_$(investor)")] = sum(((1 / (1 + sys_discount_rate))^y) * total_cash_flow[investor][y] for y in 1:(num_years+10))
                end
            end
        end
    end



    return (gen_cap_stack_df_dict=gen_cap_stack_df_dict,
        new_gen_cap_stack_df_dict=new_gen_cap_stack_df_dict,
        gen_output_stack_df_dict=gen_output_stack_df_dict,
        realized_revenue_stack_df_dict=realized_revenue_stack_df_dict,
        realized_sum_revenue_stack_df_dict=realized_sum_revenue_stack_df_dict,
        realized_revenue_stack_by_tech_df_dict=realized_revenue_stack_by_tech_df_dict,
        realized_revenue_stack_by_investor_df_dict=realized_revenue_stack_by_investor_df_dict,
        npv_df_dict=npv_df_dict,
        cost_df_dict=cost_df_dict,
        cost_df_dict_first_stage=cost_df_dict_first_stage,
        investors=investors,
        grouped_carbon_cost_by_investor_dict=grouped_carbon_cost_by_investor_dict,
        grouped_fuel_cost_by_investor_dict=grouped_fuel_cost_by_investor_dict,
        grouped_realized_revenues_by_investor_dict=grouped_realized_revenues_by_investor_dict,
        grouped_carbon_cost_by_tech_dict=grouped_carbon_cost_by_tech_dict,
        grouped_fuel_cost_by_tech_dict=grouped_fuel_cost_by_tech_dict,
        grouped_realized_revenues_by_tech_dict=grouped_realized_revenues_by_tech_dict,
        all_cost_dict=all_cost_dict,
        all_cost_dict_first_stage=all_cost_dict_first_stage,
        cost_revenue_uplift_by_tech_dict=cost_revenue_uplift_by_tech_dict,
        cost_revenue_uplift_first_stage_dict=cost_revenue_uplift_first_stage_dict,
        hourly_revenue_breakdown_dict=hourly_revenue_breakdown_dict,
        realized_revenue_first_stage_stack_df_dict=realized_revenue_first_stage_stack_df_dict,
        realized_sum_revenue_first_stage_stack_df_dict=realized_sum_revenue_first_stage_stack_df_dict,
        realized_revenue_first_stage_stack_by_tech_df_dict=realized_revenue_first_stage_stack_by_tech_df_dict,
        realized_revenue_first_stage_stack_by_investor_df_dict=realized_revenue_first_stage_stack_by_investor_df_dict,
        yearly_cashflow_df_dict=yearly_cashflow_df_dict,
        yearly_cashflow_first_stage_df_dict=yearly_cashflow_first_stage_df_dict,
        hourly_cashflows_df = hourly_cashflows_df,
        lost_load_timestamps = lost_load_timestamps
    )
end