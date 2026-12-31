function write_output(output_dir::String, categoryvector::Vector{String}, types::Vector{String}, Results::NamedTuple)
    #-----------------------------------------
    # Export results to xlsx files
    #-----------------------------------------
    # output_dir = joinpath("/projects/spiaemisra/Bashar/EMIS_Analysis_Results", "All_Cases_Batch_Curtailment")
    # output_dir = joinpath("//home/ysun/gmlcmarkets/Phase2_EMIS_Analysis/June2022_ERCOTtest/HPC_Analysis_Runs/case_6_test/", "20221111_Output_Test")

    # create export folder if not exist
    EIS.dir_exists(output_dir)

    # Units:
    # capacity-type outputs are in MW, generation in MWh, and all costs (revenue, cost & NPVs) are in $

    gen_cap_stack_df_dict= Results.gen_cap_stack_df_dict
    new_gen_cap_stack_df_dict = Results.new_gen_cap_stack_df_dict
    gen_output_stack_df_dict = Results.gen_output_stack_df_dict
    realized_revenue_stack_df_dict = Results.realized_revenue_stack_df_dict
    realized_sum_revenue_stack_df_dict = Results.realized_sum_revenue_stack_df_dict
    realized_revenue_stack_by_tech_df_dict = Results.realized_revenue_stack_by_tech_df_dict
    realized_revenue_stack_by_investor_df_dict = Results.realized_revenue_stack_by_investor_df_dict
    npv_df_dict = Results.npv_df_dict
    cost_df_dict = Results.cost_df_dict
    cost_df_dict_first_stage = Results.cost_df_dict_first_stage
    investors = Results.investors
    grouped_carbon_cost_by_investor_dict = Results.grouped_carbon_cost_by_investor_dict
    grouped_fuel_cost_by_investor_dict = Results.grouped_fuel_cost_by_investor_dict
    grouped_realized_revenues_by_investor_dict = Results.grouped_realized_revenues_by_investor_dict
    grouped_carbon_cost_by_tech_dict = Results.grouped_carbon_cost_by_tech_dict
    grouped_fuel_cost_by_tech_dict = Results.grouped_fuel_cost_by_tech_dict
    grouped_realized_revenues_by_tech_dict = Results.grouped_realized_revenues_by_tech_dict
    all_cost_dict = Results.all_cost_dict
    all_cost_dict_first_stage = Results.all_cost_dict_first_stage
    cost_revenue_uplift_by_tech_dict = Results.cost_revenue_uplift_by_tech_dict
    cost_revenue_uplift_first_stage_dict = Results.cost_revenue_uplift_first_stage_dict
    hourly_revenue_breakdown_dict = Results.hourly_revenue_breakdown_dict
    realized_revenue_first_stage_stack_df_dict = Results.realized_revenue_first_stage_stack_df_dict
    realized_sum_revenue_first_stage_stack_df_dict = Results.realized_sum_revenue_first_stage_stack_df_dict
    realized_revenue_first_stage_stack_by_tech_df_dict = Results.realized_revenue_first_stage_stack_by_tech_df_dict
    realized_revenue_first_stage_stack_by_investor_df_dict = Results.realized_revenue_first_stage_stack_by_investor_df_dict
    yearly_cashflow_df_dict = Results.yearly_cashflow_df_dict
    yearly_cashflow_first_stage_df_dict = Results.yearly_cashflow_first_stage_df_dict
    hourly_cashflows_df = Results.hourly_cashflows_df
    lost_load_timestamps = Results.lost_load_timestamps

    #-------- total installed capacity --------
    file_name = joinpath(output_dir, "Installed_Capacity")
    for cat in categoryvector
        mapcols(col -> replace!(col, NaN => 0.0), gen_cap_stack_df_dict[cat])
        XLSX.openxlsx("$(file_name)_$(cat).xlsx", mode="w") do xf
        XLSX.addsheet!(xf, "$(cat)")
        sheet = xf[XLSX.sheetcount(xf)]
        XLSX.writetable!(sheet, collect(DataFrames.eachcol(gen_cap_stack_df_dict[cat])), DataFrames.names(gen_cap_stack_df_dict[cat]), anchor_cell=XLSX.CellRef("A1"))
        end
    end

    #-------- new installed capacity --------
    file_name = joinpath(output_dir, "New_Installed_Capacity")
    for cat in categoryvector
        mapcols(col -> replace!(col, NaN => 0.0), new_gen_cap_stack_df_dict[cat])
        XLSX.openxlsx("$(file_name)_$(cat).xlsx", mode="w") do xf
        XLSX.addsheet!(xf, "$(cat)")
        sheet = xf[XLSX.sheetcount(xf)]
        XLSX.writetable!(sheet, collect(DataFrames.eachcol(new_gen_cap_stack_df_dict[cat])), DataFrames.names(new_gen_cap_stack_df_dict[cat]), anchor_cell=XLSX.CellRef("A1"))
        end
    end

    #-------- all generation --------
    file_name = joinpath(output_dir, "Generation_Output")
    
    for cat in categoryvector
        mapcols(col -> replace!(col, NaN => 0.0), gen_output_stack_df_dict[cat])
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
        XLSX.addsheet!(xf, "$(cat)")
        sheet = xf[XLSX.sheetcount(xf)]
        XLSX.writetable!(sheet, collect(DataFrames.eachcol(gen_output_stack_df_dict[cat])), DataFrames.names(gen_output_stack_df_dict[cat]), anchor_cell=XLSX.CellRef("A1"))
        end
    end

    #-------- realized market revenues --------
    file_name = joinpath(output_dir, "realized_revenues_by_product")
    
    for cat in categoryvector
        mapcols(col -> replace!(col, NaN => 0.0), realized_revenue_stack_df_dict[cat])
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
        XLSX.addsheet!(xf, "$(cat)")
        sheet = xf[XLSX.sheetcount(xf)]
        XLSX.writetable!(sheet, collect(DataFrames.eachcol(realized_revenue_stack_df_dict[cat])), DataFrames.names(realized_revenue_stack_df_dict[cat]), anchor_cell=XLSX.CellRef("A1"))
        end
    end

    #-------- realized sum market revenues --------
    file_name = joinpath(output_dir, "realized_sum_revenues")
    
    for cat in categoryvector
        mapcols(col -> replace!(col, NaN => 0.0), realized_sum_revenue_stack_df_dict[cat])
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
        XLSX.addsheet!(xf, "$(cat)")
        sheet = xf[XLSX.sheetcount(xf)]
        XLSX.writetable!(sheet, collect(DataFrames.eachcol(realized_sum_revenue_stack_df_dict[cat])), DataFrames.names(realized_sum_revenue_stack_df_dict[cat]), anchor_cell=XLSX.CellRef("A1"))
        end
    end

    #-------- realized market revenues by technology --------
    file_name = joinpath(output_dir, "realized_revenues_by_tech")
    for cat in categoryvector
        if isfile("$(file_name)_$(cat).xlsx")
            rm("$(file_name)_$(cat).xlsx")
        end
        XLSX.openxlsx("$(file_name).xlsx", mode="w")do xf
            sheet = xf[1]
            XLSX.rename!(sheet, "Description")
            sheet["A1"] = "This workbook contains realized revenue data by type for $(cat) RPS Target."
        end

        for t in types
            mapcols(col -> replace!(col, NaN => 0.0), realized_revenue_stack_by_tech_df_dict[cat][t])
            XLSX.openxlsx("$(file_name).xlsx", mode="rw") do xf
            XLSX.addsheet!(xf, "$(t)")
            sheet = xf[XLSX.sheetcount(xf)]
            XLSX.writetable!(sheet, collect(DataFrames.eachcol(realized_revenue_stack_by_tech_df_dict[cat][t])), DataFrames.names(realized_revenue_stack_by_tech_df_dict[cat][t]), anchor_cell=XLSX.CellRef("A1"))
            end
        end
    end

    #-------- realized market revenues by investor --------
    file_name = joinpath(output_dir, "realized_revenues_by_investor")

    for cat in categoryvector
        if isfile("$(file_name)_$(cat).xlsx")
            rm("$(file_name)_$(cat).xlsx")
        end
        XLSX.openxlsx("$(file_name).xlsx", mode="w")do xf
            sheet = xf[1]
            XLSX.rename!(sheet, "Description")
            sheet["A1"] = "This workbook contains realized revenue data by investor for $(cat) RPS Target."
        end

        for i in investors
            mapcols(col -> replace!(col, NaN => 0.0), realized_revenue_stack_by_investor_df_dict[cat][i])
            XLSX.openxlsx("$(file_name).xlsx", mode="rw") do xf
                XLSX.addsheet!(xf, "$(i)")
                sheet = xf[XLSX.sheetcount(xf)]
                XLSX.writetable!(sheet, collect(DataFrames.eachcol(realized_revenue_stack_by_investor_df_dict[cat][i])), DataFrames.names(realized_revenue_stack_by_investor_df_dict[cat][i]), anchor_cell=XLSX.CellRef("A1"))
            end
        end
    end


    #-------- realized market revenues first stage only--------
    first_stage = collect(keys(realized_revenue_first_stage_stack_df_dict))[1]
    realized_revenue_stack_df_dict = realized_revenue_first_stage_stack_df_dict[first_stage]
    file_name = joinpath(output_dir, "realized_revenues_by_product_$(first_stage)")
    
    for cat in categoryvector
        mapcols(col -> replace!(col, NaN => 0.0), realized_revenue_stack_df_dict[cat])
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
        XLSX.addsheet!(xf, "$(cat)")
        sheet = xf[XLSX.sheetcount(xf)]
        XLSX.writetable!(sheet, collect(DataFrames.eachcol(realized_revenue_stack_df_dict[cat])), DataFrames.names(realized_revenue_stack_df_dict[cat]), anchor_cell=XLSX.CellRef("A1"))
        end
    end

    #-------- realized sum market revenues first stage only --------
    first_stage = collect(keys(realized_sum_revenue_first_stage_stack_df_dict))[1]
    realized_sum_revenue_stack_df_dict = realized_sum_revenue_first_stage_stack_df_dict[first_stage]
    file_name = joinpath(output_dir, "realized_sum_revenues_$(first_stage)")
    
    for cat in categoryvector
        mapcols(col -> replace!(col, NaN => 0.0), realized_sum_revenue_stack_df_dict[cat])
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
        XLSX.addsheet!(xf, "$(cat)")
        sheet = xf[XLSX.sheetcount(xf)]
        XLSX.writetable!(sheet, collect(DataFrames.eachcol(realized_sum_revenue_stack_df_dict[cat])), DataFrames.names(realized_sum_revenue_stack_df_dict[cat]), anchor_cell=XLSX.CellRef("A1"))
        end
    end

    #-------- realized market revenues by technology first stage only --------
    first_stage = collect(keys(realized_revenue_first_stage_stack_by_tech_df_dict))[1]
    realized_revenue_stack_by_tech_df_dict = realized_revenue_first_stage_stack_by_tech_df_dict[first_stage]
    file_name = joinpath(output_dir, "realized_revenues_by_tech_$(first_stage)")
    
    for cat in categoryvector
        if isfile("$(file_name)_$(cat).xlsx")
            rm("$(file_name)_$(cat).xlsx")
        end
        XLSX.openxlsx("$(file_name).xlsx", mode="w")do xf
            sheet = xf[1]
            XLSX.rename!(sheet, "Description")
            sheet["A1"] = "This workbook contains realized revenue data by type for $(cat) RPS Target."
        end

        for t in types
            mapcols(col -> replace!(col, NaN => 0.0), realized_revenue_stack_by_tech_df_dict[cat][t])
            XLSX.openxlsx("$(file_name).xlsx", mode="rw") do xf
            XLSX.addsheet!(xf, "$(t)")
            sheet = xf[XLSX.sheetcount(xf)]
            XLSX.writetable!(sheet, collect(DataFrames.eachcol(realized_revenue_stack_by_tech_df_dict[cat][t])), DataFrames.names(realized_revenue_stack_by_tech_df_dict[cat][t]), anchor_cell=XLSX.CellRef("A1"))
            end
        end
    end

    #-------- realized market revenues by investor first stage only--------
    first_stage = collect(keys(realized_revenue_first_stage_stack_by_investor_df_dict))[1]
    realized_revenue_stack_by_investor_df_dict = realized_revenue_first_stage_stack_by_investor_df_dict[first_stage]
    file_name = joinpath(output_dir, "realized_revenues_by_investor_$(first_stage)")

    for cat in categoryvector
        if isfile("$(file_name)_$(cat).xlsx")
            rm("$(file_name)_$(cat).xlsx")
        end
        XLSX.openxlsx("$(file_name).xlsx", mode="w")do xf
            sheet = xf[1]
            XLSX.rename!(sheet, "Description")
            sheet["A1"] = "This workbook contains realized revenue data by investor for $(cat) RPS Target."
        end

        for i in investors
            mapcols(col -> replace!(col, NaN => 0.0), realized_revenue_stack_by_investor_df_dict[cat][i])
            XLSX.openxlsx("$(file_name).xlsx", mode="rw") do xf
                XLSX.addsheet!(xf, "$(i)")
                sheet = xf[XLSX.sheetcount(xf)]
                XLSX.writetable!(sheet, collect(DataFrames.eachcol(realized_revenue_stack_by_investor_df_dict[cat][i])), DataFrames.names(realized_revenue_stack_by_investor_df_dict[cat][i]), anchor_cell=XLSX.CellRef("A1"))
            end
        end
    end

    #-------- Investor NPV --------
    file_name = joinpath(output_dir, "Investor_NPV_all_cases")
    
    for cat in categoryvector
        mapcols(col -> replace!(col, NaN => 0.0), npv_df_dict[cat])
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
        XLSX.addsheet!(xf, "$(cat)")
        sheet = xf[XLSX.sheetcount(xf)]
        XLSX.writetable!(sheet, collect(DataFrames.eachcol(npv_df_dict[cat])), DataFrames.names(npv_df_dict[cat]), anchor_cell=XLSX.CellRef("A1"))
        end
    end

    #-------- Total Costs --------
    file_name = joinpath(output_dir, "Total_Cost")
    
    for cat in categoryvector
        mapcols(col -> replace!(col, NaN => 0.0), cost_df_dict[cat])
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
        XLSX.addsheet!(xf, "Total_Cost")
        sheet = xf[XLSX.sheetcount(xf)]
        XLSX.writetable!(sheet, collect(DataFrames.eachcol(cost_df_dict[cat])), DataFrames.names(cost_df_dict[cat]), anchor_cell=XLSX.CellRef("A1"))
        end
    end

    #-------- Total Costs first stage only --------
    first_stage = collect(keys(cost_df_dict_first_stage))[1]
    cost_df_dict = cost_df_dict_first_stage[first_stage]
    file_name = joinpath(output_dir, "Total_Cost_$(first_stage)")
    
    for cat in categoryvector
        mapcols(col -> replace!(col, NaN => 0.0), cost_df_dict[cat])
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
        XLSX.addsheet!(xf, "Total_Cost")
        sheet = xf[XLSX.sheetcount(xf)]
        XLSX.writetable!(sheet, collect(DataFrames.eachcol(cost_df_dict[cat])), DataFrames.names(cost_df_dict[cat]), anchor_cell=XLSX.CellRef("A1"))
        end
    end
   
#=
    @timeit TO "write grouped results" begin
        
        #-------- direct cost/revenue --------
        file_name = joinpath(output_dir, "g_carbon_cost_by_investor_dict")
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
            sheet = XLSX.addsheet!(xf, "g_carbon_cost_by_investor_dict") 
            for (col, name) in enumerate(names(grouped_carbon_cost_by_investor_dict))
                sheet[1, col] = name 
            end
            for row in 1:nrow(grouped_carbon_cost_by_investor_dict)
                for col in 1:ncol(grouped_carbon_cost_by_investor_dict)
                    sheet[row + 1, col] = grouped_carbon_cost_by_investor_dict[row, col]
                end
            end
        end

        file_name = joinpath(output_dir, "g_fuel_cost_by_investor_dict")
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
            sheet = XLSX.addsheet!(xf, "g_fuel_cost_by_investor_dict") 
            for (col, name) in enumerate(names(grouped_fuel_cost_by_investor_dict))
                sheet[1, col] = name 
            end
            for row in 1:nrow(grouped_fuel_cost_by_investor_dict)
                for col in 1:ncol(grouped_fuel_cost_by_investor_dict)
                    sheet[row + 1, col] = grouped_fuel_cost_by_investor_dict[row, col]
                end
            end
        end

        file_name = joinpath(output_dir, "g_revenues_by_investor_dict")
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
            sheet = XLSX.addsheet!(xf, "g_revenues_by_investor_dict") 
            for (col, name) in enumerate(names(grouped_realized_revenues_by_investor_dict))
                sheet[1, col] = name 
            end
            for row in 1:nrow(grouped_realized_revenues_by_investor_dict)
                for col in 1:ncol(grouped_realized_revenues_by_investor_dict)
                    sheet[row + 1, col] = grouped_realized_revenues_by_investor_dict[row, col]
                end
            end
        end

        file_name = joinpath(output_dir, "g_carbon_cost_by_tech_dict")
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
            sheet = XLSX.addsheet!(xf, "g_carbon_cost_by_tech_dict") 
            for (col, name) in enumerate(names(grouped_carbon_cost_by_tech_dict))
                sheet[1, col] = name 
            end
            for row in 1:nrow(grouped_carbon_cost_by_tech_dict)
                for col in 1:ncol(grouped_carbon_cost_by_tech_dict)
                    sheet[row + 1, col] = grouped_carbon_cost_by_tech_dict[row, col]
                end
            end
        end

        file_name = joinpath(output_dir, "g_fuel_cost_by_tech_dict")
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
            sheet = XLSX.addsheet!(xf, "g_fuel_cost_by_tech_dict") 
            for (col, name) in enumerate(names(grouped_fuel_cost_by_tech_dict))
                sheet[1, col] = name 
            end
            for row in 1:nrow(grouped_fuel_cost_by_tech_dict)
                for col in 1:ncol(grouped_fuel_cost_by_tech_dict)
                    sheet[row + 1, col] = grouped_fuel_cost_by_tech_dict[row, col]
                end
            end
        end

        file_name = joinpath(output_dir, "g_revenues_by_tech_dict")
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
            sheet = XLSX.addsheet!(xf, "g_revenues_by_tech_dict") 
            for (col, name) in enumerate(names(grouped_realized_revenues_by_tech_dict))
                sheet[1, col] = name 
            end
            for row in 1:nrow(grouped_realized_revenues_by_tech_dict)
                for col in 1:ncol(grouped_realized_revenues_by_tech_dict)
                    sheet[row + 1, col] = grouped_realized_revenues_by_tech_dict[row, col]
                end
            end
        end
    end
=#

    investor_data = Dict{String, Dict{String, Float64}}()
    for ((investor, tech, code, cost_type), cost) in all_cost_dict
        if !haskey(investor_data, investor)
            investor_data[investor] = Dict{String, Float64}()
        end
        if haskey(investor_data[investor], cost_type)
            investor_data[investor][cost_type] += cost
        else
            investor_data[investor][cost_type] = cost
        end
    end
    XLSX.openxlsx(joinpath(output_dir, "cost_by_investor.xlsx"), mode="w") do file
        for (investor, costs) in investor_data
            sheet = XLSX.addsheet!(file, investor)
            col = 1
            for (cost_type, total_cost) in costs
                sheet[1, col] = cost_type
                sheet[2, col] = total_cost
                col += 1
            end
        end
    end
    tech_data = Dict{String, Dict{String, Float64}}()
    for ((investor, tech, code, cost_type), cost) in all_cost_dict
        if !haskey(tech_data, tech)
            tech_data[tech] = Dict{String, Float64}()
        end
        if haskey(tech_data[tech], cost_type)
            tech_data[tech][cost_type] += cost
        else
            tech_data[tech][cost_type] = cost
        end
    end
    XLSX.openxlsx(joinpath(output_dir, "cost_by_tech.xlsx"), mode="w") do file
        for (tech, costs) in tech_data
            sheet = XLSX.addsheet!(file, tech)
            col = 1
            for (cost_type, total_cost) in costs
                sheet[1, col] = cost_type 
                sheet[2, col] = total_cost
                col += 1
            end
        end
    end

    investor_data_first_stage = Dict{String, Dict{String, Float64}}()
    first_stage = collect(keys(all_cost_dict_first_stage))[1]
    all_cost_dict_first_stage = all_cost_dict_first_stage[first_stage]
    for ((investor, tech, code, cost_type), cost) in all_cost_dict_first_stage
        if !haskey(investor_data_first_stage, investor)
            investor_data_first_stage[investor] = Dict{String, Float64}()
        end
        if haskey(investor_data_first_stage[investor], cost_type)
            investor_data_first_stage[investor][cost_type] += cost
        else
            investor_data_first_stage[investor][cost_type] = cost
        end
    end
    XLSX.openxlsx(joinpath(output_dir, "cost_by_investor_$(first_stage).xlsx"), mode="w") do file
        for (investor, costs) in investor_data_first_stage
            sheet = XLSX.addsheet!(file, investor)
            col = 1
            for (cost_type, total_cost) in costs
                sheet[1, col] = cost_type
                sheet[2, col] = total_cost
                col += 1
            end
        end
    end
    tech_data = Dict{String, Dict{String, Float64}}()
    for ((investor, tech, code, cost_type), cost) in all_cost_dict_first_stage
        if !haskey(tech_data, tech)
            tech_data[tech] = Dict{String, Float64}()
        end
        if haskey(tech_data[tech], cost_type)
            tech_data[tech][cost_type] += cost
        else
            tech_data[tech][cost_type] = cost
        end
    end
    XLSX.openxlsx(joinpath(output_dir, "cost_by_tech_$(first_stage).xlsx"), mode="w") do file
        for (tech, costs) in tech_data
            sheet = XLSX.addsheet!(file, tech)
            col = 1
            for (cost_type, total_cost) in costs
                sheet[1, col] = cost_type 
                sheet[2, col] = total_cost
                col += 1
            end
        end
    end
    #-------- costs, revenues and uplift by technology and year/period (read by the plotting's annual cash flows by tech) --------
    @timeit TO "write cost_revenue_uplift_by_tech" begin
        XLSX.openxlsx(joinpath(output_dir, "cost_revenue_uplift_by_tech.xlsx"), mode="w") do file
            for (scenario, by_tech) in cost_revenue_uplift_by_tech_dict, (tech, df) in by_tech
                ncol(df) == 0 && continue                   # a technology without data: the CSV writer refuses empty tables
                write_table_sheet!(file, df, tech)
            end
        end
    end

    @timeit TO "write cost_revenue_uplift_by_tech first stage" begin
        # cost_revenue_uplift_first_stage_dict is keyed by scenario (then technology), not by stage: the stage name comes
        # from the other first-stage outputs, so the file is cost_revenue_uplift_by_tech_<stage> like theirs. (The
        # commented-out Excel version took a scenario name for the stage and wrote the all-stages tables.)
        first_stage = collect(keys(yearly_cashflow_first_stage_df_dict))[1]
        XLSX.openxlsx(joinpath(output_dir, "cost_revenue_uplift_by_tech_$(first_stage).xlsx"), mode="w") do file
            for (scenario, by_tech) in cost_revenue_uplift_first_stage_dict, (tech, df) in by_tech
                ncol(df) == 0 && continue
                write_table_sheet!(file, df, tech)
            end
        end
    end

#=
    @timeit TO "write hourly_revenue_breakdown_by_tech" begin
        XLSX.openxlsx(joinpath(output_dir, "hourly_revenue_breakdown_by_tech.xlsx"), mode="w") do file
            for (scenario, hourly_revenue_breakdown_by_tech_dict) in hourly_revenue_breakdown_dict
                for (tech, hourly_revenue_breakdown_df) in hourly_revenue_breakdown_by_tech_dict
                    # sheet = XLSX.addsheet!(file, tech)
                    # XLSX.writetable!(sheet, hourly_revenue_breakdown_df)
                    write_table_sheet!(file, hourly_revenue_breakdown_df, tech)
                end    
            end
        end
    end
=#


    #-------- annual cashflows --------
    file_name = joinpath(output_dir, "annual_cashflows")
    
    for cat in categoryvector
        mapcols(col -> replace!(col, NaN => 0.0), yearly_cashflow_df_dict[cat])
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
        XLSX.addsheet!(xf, "$(cat)")
        sheet = xf[XLSX.sheetcount(xf)]
        XLSX.writetable!(sheet, collect(DataFrames.eachcol(yearly_cashflow_df_dict[cat])), DataFrames.names(yearly_cashflow_df_dict[cat]), anchor_cell=XLSX.CellRef("A1"))
        end
    end

    #-------- annual cashflows first stage only --------
    first_stage = collect(keys(yearly_cashflow_first_stage_df_dict))[1]
    yearly_cashflow_df_dict = yearly_cashflow_first_stage_df_dict[first_stage]
    file_name = joinpath(output_dir, "annual_cashflows_$(first_stage)")
    
    for cat in categoryvector
        mapcols(col -> replace!(col, NaN => 0.0), yearly_cashflow_df_dict[cat])
        XLSX.openxlsx("$(file_name).xlsx", mode="w") do xf
        XLSX.addsheet!(xf, "$(cat)")
        sheet = xf[XLSX.sheetcount(xf)]
        XLSX.writetable!(sheet, collect(DataFrames.eachcol(yearly_cashflow_df_dict[cat])), DataFrames.names(yearly_cashflow_df_dict[cat]), anchor_cell=XLSX.CellRef("A1"))
        end
    end

#=
    #------- hourly cashflows ----- #

    @timeit TO "write hourly_cashflows_df" begin
        file_name = joinpath(output_dir, "hourly_cashflows.csv")
        CSV.write(file_name, hourly_cashflows_df)
    end

    #------- lost load timestamps ------#
=#
    file_name = joinpath(output_dir, "lost_load_times.csv")
    CSV.write(file_name, lost_load_timestamps)

end