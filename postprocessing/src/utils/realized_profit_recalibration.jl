# using Revise
# using EMISAgentSimulation

# EIS = EMISAgentSimulation

# using AxisArrays
# using CSV
# using DataFrames

# using FileIO
# using InteractiveUtils

# using PowerSystems
# using PowerSimulations

# const PSY = PowerSystems
# const PSI = PowerSimulations

# using Random
# using UUIDs
# using StatsBase
# using Statistics
# using TimeSeries
# const TS = TimeSeries
# using XLSX

function scale_voll_recalibration(price::Union{Array{Float64, 2}, AxisArrays.AxisArray{Float64, 2}}, resolution::Int64)
    for t in 1:size(price, 2)
        if price[1, t] >= 65.0 && price[1, t] <= 990.0
                price[1, t] = price[1, t] * resolution / 60
        end        
    end
end

function scale_voll_recalibration(price::AxisArrays.AxisArray{Float64, 3}, resolution::Int64)
    for z in 1:size(price, 1)
        for t in 1:size(price, 3)
            if price[z, 1, t] >= 65.0 && price[z, 1, t] <= 990.0
                price[z, 1, t] = price[z, 1, t] * resolution / 60
            end
        end
    end
end


function recalibrate_realized_profit(simulation::EIS.AgentSimulation,
                                     realized_market_data_dict::Dict{Tuple{Int64, String}, Dict{String, Any}},
                                     rps_target::String)
   
    realized_revenues_dict = Dict((m, y) => 0.0 for m in keys(EIS.get_markets(simulation)), y in 1:num_years)
    
    for investor in EIS.get_investors(simulation)

        projects = EIS.get_projects(investor)
        
        for project in projects
            for i in project.retirement_year:length(project.finance_data.annual_cashflow)
                project.finance_data.annual_cashflow[i] = 0.0
            end
        end
        
    end
    
        for y in 1:num_years
            
            realized_market_data = realized_market_data_dict[(y, rps_target)]
            
            energy_price = realized_market_data["energy_price"]
                
            reserve_price = realized_market_data["reserve_price"]
        
            inertia_price = realized_market_data["inertia_price"]
                                                
            capacity_price = realized_market_data["capacity_price"]
            
            rec_price = realized_market_data["rec_price"]  
            for j in 1:length(rec_price)
                if rec_price[j] >= 60.0
                    rec_price[j] = max(120.0, 30 * (rec_price[j] / 60.0))
                end
            end
           
            realized_market_prices = EIS.MarketPrices()

            EIS.set_energy_price!(realized_market_prices, "realized", energy_price)

            EIS.set_reserve_price!(realized_market_prices, "realized", reserve_price)
        
            EIS.set_inertia_price!(realized_market_prices, "realized", inertia_price)
            
            EIS.set_capacity_price!(realized_market_prices, "realized", capacity_price)  
            
            EIS.set_rec_price!(realized_market_prices, "realized", rec_price)
            
            realized_capacity_factors = realized_market_data["capacity_factors"]
        
            realized_reserve_perc = realized_market_data["reserve_perc"]
            
            
            capacity_accepted_bids = realized_market_data["capacity_accepted_bids"]
            
            rec_accepted_bids = realized_market_data["rec_accepted_bids"]
            
            capacity_forward_years = EIS.get_capacity_forward_years(simulation)   # Capacity.csv, as in the simulation
            
            rt_products = ["Energy", "Reg_Up", "Reg_Down", "Synchronous", "Primary"]
            
            realized_inertia_perc = realized_market_data["inertia_perc"]
                                 
            for investor in EIS.get_investors(simulation)

                 projects = EIS.get_projects(investor)
                 for (i, project) in enumerate(projects)
                
                     EIS.update_realized_profits!(project,
                                                  realized_market_prices,
                                                  realized_capacity_factors,
                                                  realized_reserve_perc,
                                                  realized_inertia_perc,
                                                  capacity_accepted_bids,
                                                  rec_accepted_bids,
                                                  EIS.get_hour_weight(simulation),
                                                  y,
                                                  capacity_forward_years,
                                                  EIS.get_carbon_tax(simulation)[y],
                                                  EIS.get_da_resolution(get_case(simulation)),
                                                  EIS.get_rt_resolution(get_case(simulation)),
                                                  rt_products)

                      #EIS.update_annual_cashflow!(project, y)
                
                finance_data = EIS.get_finance_data(project)
                realized_profit = EIS.get_realized_profit(finance_data)
                    
                for product in EIS.get_name.(EIS.get_products(project))
                    realized_revenues_dict[product, y] += realized_profit[product, y]
                end
                  end
             end
        end
    
        #FileIO.save(joinpath(EIS.get_results_dir(simulation), "simulation_data.jld2"), "simulation_data", simulation)
     return
end

function recalibrate_realized_prices!(simulation::EIS.AgentSimulation,
                                     realized_market_data_dict::Dict{Tuple{Int64, String}, Dict{String, Any}},
                                     results_dir::String,
                                     rps_target::String,
                                     num_years::Int64)
    
    rt_resolution = 5
    rep_hour_weight = EIS.get_rep_hour_weight(EIS.get_investors(simulation)[1])
    
    num_rep_hours = length(rep_hour_weight)
        
    zones = ["zone_1", "zone_2", "zone_3"]
    invperiods = 1:num_years
    opperiods = 1:num_rep_hours
    
    expected_market_data = EIS.load_expected_market_data(joinpath(results_dir, "investor4", "expected_market_data", "scenario_1_year_1.h5"))  
    
    energy_price = AxisArrays.AxisArray(zeros(3, num_years, num_rep_hours), zones, invperiods, opperiods)
    
    for z in 1:size(expected_market_data["energy_price"], 1)
       for p in 1:(min(5, num_years))
            for t in 1:size(expected_market_data["energy_price"], 3)
                energy_price[z, p, t] = expected_market_data["energy_price"][z, p, t]
            end
        end
    end
    
    reserve_price = Dict(product => zeros(length(invperiods), num_rep_hours) for product in keys(expected_market_data["reserve_price"]))
   
    for k in keys(expected_market_data["reserve_price"])
       for p in 1:(min(5, num_years))
            for t in 1:size(expected_market_data["energy_price"], 3)
                reserve_price[k][p, t] = expected_market_data["reserve_price"][k][p, t]
            end
        end
    end
      
           
    if num_years > 5
        if isfile(joinpath(results_dir, "investor4", "expected_market_data", "scenario_1_year_6.h5"))
            expected_data = EIS.load_expected_market_data(joinpath(results_dir, "investor4", "expected_market_data", "scenario_1_year_6.h5")) 
        else
            expected_data = EIS.load_expected_market_data(joinpath(results_dir, "investor4", "expected_market_data", "scenario_1_year_1.h5"))  
        end

        for z in 1:size(expected_market_data["energy_price"], 1)
           for p in 1:10
                for t in 1:size(expected_market_data["energy_price"], 3)
                    energy_price[z, 5 + p, t] = expected_market_data["energy_price"][z, p, t]
                end
            end
        end

        for k in keys(expected_market_data["reserve_price"])
           for p in 1:10
                for t in 1:size(expected_market_data["energy_price"], 3)
                    reserve_price[k][p + 5, t] = expected_market_data["reserve_price"][k][p, t]
                end
            end
        end

    end
    
    
    price_statistics_data = Dict("energy_price" => Dict{Int, Any}())
    for product in keys(expected_market_data["reserve_price"])
        price_statistics_data[product] = Dict{Int, Any}()
    end
        
    for p in invperiods
        realized_market_data = realized_market_data_dict[(p, rps_target)]
        
        energy_price_summation = 0.0
        
        for t in opperiods
           energy_price_summation += (energy_price[1, p, t] + 10) * rep_hour_weight[t] 
        end
        
        average_energy_price = energy_price_summation / (8760 * 12)
       
        if any(isnan, realized_market_data["energy_price"])       
            replace!(realized_market_data["energy_price"], NaN => max(round(average_energy_price, digits = 1), 0))
            for product in keys(realized_market_data["reserve_price"])
                reserve_price_summation = 0.0
                for t in opperiods
                   reserve_price_summation += reserve_price[product][p, t] * rep_hour_weight[t] 
                end
                average_reserve_price = reserve_price_summation / (8760 * 12)
                if any(isnan, realized_market_data["energy_price"])           
                    realized_market_data["reserve_price"][product][1, :] .= max(round(average_reserve_price, digits = 1), 0)
                end
                      
            end
        end
        
        scale_voll_recalibration(realized_market_data["energy_price"], rt_resolution)
        
        for product in keys(realized_market_data["reserve_price"])
            scale_voll_recalibration(realized_market_data["reserve_price"][product], rt_resolution)
        end
        
        price_statistics_data["energy_price"][p] = realized_market_data["energy_price"]
        for product in keys(realized_market_data["reserve_price"])
            price_statistics_data[product][p] = realized_market_data["reserve_price"][product]
        end
                
    end
    
    recalibrate_realized_profit(simulation, realized_market_data_dict, rps_target)
    
    return price_statistics_data
end