
# include realized_profit_recalibration.jl before this

function replace_nan_with_zero!(data::Dict)
    nan_count = 0
    for (_, inner) in data, (_, v) in inner
        n = count(isnan, v)
        if n > 0
            nan_count += n
            replace!(v, NaN => 0.0)
        end
    end
    if nan_count > 0
        @warn "replace_nan_with_zero!: replaced $nan_count NaN value(s) with 0.0"
    end
end

"""
    write_capacity_by_year(output_dir, projects, types, num_years, total, derated)

Write `capacity_by_year.csv`: one row per year and technology (EMIS type code) with, in MW,
- `total_mw`, `derated_mw`: the same numbers as the `total_` and `derated_cap_by_year_<tech>` files (`total`, `derated`
  are the per-type year vectors `extra_process` already computed; a unit is online in year y if construction year <= y <
  retirement year);
- `existing_mw`: capacity online in the year from units online at the start (construction year <= 1; existing units
  are created with construction year 1 and simulated builds get a decision year >= 2, so none comes online in year 1);
- `investment_mw`: simulated builds coming online in the year (construction year = year >= 2, retirement year later),
  so 0 in year 1;
- `retirement_mw`: units leaving the fleet in the year after being online (retirement year = year; existing units, or
  builds with construction year < retirement year);
- `cancelled_mw`: simulated builds retired (cancelled) in the year before coming online (retirement year <= construction
  year).
Then total(1) = existing(1) and total(y) = total(y-1) + investment(y) - retirement(y) for y >= 2; a warning is logged
where that fails.

The older capacity files are still written, unchanged. They differ from this file in two ways: `investment_cap_by_year`
puts the whole existing fleet in year 1, and both it and `retire_cap_by_year_<tech>` also count cancelled builds (as
investment in their construction year and retirement in their cancellation year).
"""
function write_capacity_by_year(output_dir, projects, types, num_years, total, derated)
    existing, investment, retirement, cancelled = (Dict(t => zeros(num_years) for t in types) for _ in 1:4)
    for project in projects
        t = EIS.get_type(EIS.get_tech(project))
        haskey(existing, t) || continue
        cy, ry, cap = EIS.get_construction_year(project), EIS.get_retirement_year(project), EIS.get_maxcap(project)
        new_build = cy >= 2
        for y in 1:num_years
            !new_build && cy <= y < ry && (existing[t][y] += cap)
            new_build && cy == y && ry > cy && (investment[t][y] += cap)
            ry == y && (new_build && ry <= cy ? (cancelled[t][y] += cap) : (retirement[t][y] += cap))
        end
    end
    df = DataFrame(year = Int[], tech = String[], total_mw = Float64[], derated_mw = Float64[], existing_mw = Float64[],
                   investment_mw = Float64[], retirement_mw = Float64[], cancelled_mw = Float64[])
    for y in 1:num_years, t in types
        push!(df, (y, t, total[t][y], derated[t][y], existing[t][y], investment[t][y], retirement[t][y],
                   cancelled[t][y]))
    end
    for col in names(df)[3:end]
        replace!(df[!, col], NaN => 0.0)
    end
    # stock-flow check: total changes only by investment and retirement
    for t in types
        abs(total[t][1] - existing[t][1]) > 1e-6 * max(1.0, total[t][1]) &&
            @warn "capacity_by_year: $t year 1: total $(total[t][1]) MW != existing $(existing[t][1]) MW"
        for y in 2:num_years
            d = total[t][y] - total[t][y - 1] - investment[t][y] + retirement[t][y]
            abs(d) > 1e-6 * max(1.0, total[t][y]) &&
                @warn "capacity_by_year: $t year $y: total - previous total - investment + retirement = $d MW"
        end
    end
    CSV.write(joinpath(output_dir, "capacity_by_year.csv"), df)
    return df
end

function extra_process(
    scena_value::String,
    results_dir::String,
    scenario::String,
    output_dir::String,
    types::Vector{String},
    num_years::Number=15;
    num_zones::Int=8,          # zones in the system: 8 for ERCOT (the old hard-coded value), 3 for RTS-GMLC
    # Data the caller already loaded for this run (see prepare_output); `nothing` = load it here, as before
    preloaded_simulation=nothing,
    preloaded_sample_simulation=nothing,
    preloaded_market_data=nothing,
)

    num_hour = 8760
    sys_discount_rate = 0.06
    # num_years = 11
    sample_simulation_data = isnothing(preloaded_sample_simulation) ?
        (@timeit TO "load_simulation" EIS.load_simulation(joinpath(results_dir, scenario), 1)) : preloaded_sample_simulation

    rt_resolution = sample_simulation_data.case.rt_resolution

    projects_all = EIS.get_decidedprojects(sample_simulation_data)
    project = projects_all[1]
    EIS.get_name.(EIS.get_products(project))
    EIS.get_type(EIS.get_tech(project))
    finance_data = EIS.get_finance_data(project)
    realized_profit = EIS.get_realized_profit(finance_data)

    # types = ["ST", "NU_ST", "CC", "CT", "RE_CT", "HY", "WT", "PVe", "BA", "LDES"]

    simulation_data = isnothing(preloaded_simulation) ?
        (@timeit TO "load_simulation" EIS.load_simulation(joinpath(results_dir, scenario), num_years)) : preloaded_simulation
    # each section below takes the realized market data from here: the shared copy, or (standalone) a fresh load
    market_data() = isnothing(preloaded_market_data) ? load_realized_market_data_dict(results_dir, scenario, num_years) : preloaded_market_data
    projects_all = EIS.get_decidedprojects(simulation_data)

    realized_market_data_dict = market_data()
    ######## IRM by year ########

    LOLE_df = DataFrame()
    NEUE_df = DataFrame()


    ra_metrics = EIS.get_resource_adequacy(simulation_data)[string(scena_value)].metrics
    LOLE_df[!, Symbol(scenario)] = zeros(num_years)
    NEUE_df[!, Symbol(scenario)] = zeros(num_years)
    for i in 1:num_years
        LOLE_df[i, scenario] = ra_metrics[i]["LOLE"]
        NEUE_df[i, scenario] = ra_metrics[i]["NEUE"]
    end


    mapcols(col -> replace!(col, NaN => 0.0), LOLE_df)
    mapcols(col -> replace!(col, NaN => 0.0), NEUE_df)

    XLSX.openxlsx(joinpath(output_dir, "lole.xlsx"), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(LOLE_df)), DataFrames.names(LOLE_df), anchor_cell=XLSX.CellRef("A1"))
    end 

    XLSX.openxlsx(joinpath(output_dir, "neue.xlsx"), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(NEUE_df)), DataFrames.names(NEUE_df), anchor_cell=XLSX.CellRef("A1"))
    end     

    # CSV.write(joinpath(output_dir, "lole.xlsx"), LOLE_df)
    # CSV.write(joinpath(output_dir, "neue.xlsx"), NEUE_df)

    ######## generation by year ########
    gen_output_by_type_year = Dict(scenario => Dict(t => zeros(num_years) for t in types))
    for project in projects_all
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    realized_market_data = realized_market_data_dict[(y, scenario)]
                    if EIS.get_name(project) in keys(realized_market_data["capacity_factors_ed"])
                        gen_output_by_type_year[scenario][t][y] += sum(filter(x -> x >= 0, realized_market_data["capacity_factors_ed"][EIS.get_name(project)][1, :])) * EIS.get_maxcap(project)
                    end
                end
            end
        end
    end

    df = DataFrame(gen_output_by_type_year[scenario])
    mapcols(col -> replace!(col, NaN => 0.0), df)    
    XLSX.openxlsx(joinpath(output_dir, "gen_output_by_type_year.xlsx"), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(df)), DataFrames.names(df), anchor_cell=XLSX.CellRef("A1"))
    end 

    # CSV.write(joinpath(output_dir, "gen_output_by_type_year.xlsx"), DataFrame(gen_output_by_type_year[scenario]))

    ######## generation by hour ed ########
    gen_output_by_type_year = Dict(scenario => Dict(t => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for t in types))
    realized_market_data_dict = market_data()

    for project in projects_all
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    realized_market_data = realized_market_data_dict[(y, scenario)]
                    if EIS.get_name(project) in keys(realized_market_data["capacity_factors_ed"])
                        gen_output_by_type_year[scenario][t][y] += realized_market_data["capacity_factors_ed"][EIS.get_name(project)][1, 1:num_hours] * EIS.get_maxcap(project)
                    end
                end
            end
        end
    end
    data = gen_output_by_type_year[scenario]
    replace_nan_with_zero!(data)
    XLSX.openxlsx(joinpath(output_dir, "gen_output_by_type_hour_ed.xlsx"), mode="w") do xf
        for (sheet_name, inner_dict) in data
            XLSX.addsheet!(xf, sheet_name)
            ws = xf[sheet_name]
            row_index = 1
            inner = data = sort(collect(inner_dict); by=x -> x[1])
            for (year, values) in inner
                ws[row_index, 1] = year
                for (col_index, value) in enumerate(values)
                    ws[row_index, col_index+1] = value
                end
                row_index += 1
            end
        end
    end


    ######## reserve by hour ed ########
    reserve_output_by_type_year = Dict(scenario => Dict(t => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for t in types))
    for project in projects_all
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    realized_market_data = realized_market_data_dict[(y, scenario)]
                    if EIS.get_name(project) in keys(realized_market_data["reserve_perc_ed"])
                        inter = realized_market_data["reserve_perc_ed"]
                        reserve_output_by_type_year[scenario][t][y] += vec(inter[EIS.get_name(project)]["Reg_Up"][1:num_hours] + inter[EIS.get_name(project)]["Primary"][1:num_hours] + inter[EIS.get_name(project)]["Synchronous"][1:num_hours]) * EIS.get_maxcap(project)
                    end
                end
            end
        end
    end
    data = reserve_output_by_type_year[scenario]
    replace_nan_with_zero!(data)
    XLSX.openxlsx(joinpath(output_dir, "reserve_output_by_type_hour_ed.xlsx"), mode="w") do xf
        for (sheet_name, inner_dict) in data
            XLSX.addsheet!(xf, sheet_name)
            ws = xf[sheet_name]
            row_index = 1
            inner = data = sort(collect(inner_dict); by=x -> x[1])
            for (year, values) in inner
                ws[row_index, 1] = year
                for (col_index, value) in enumerate(values)
                    ws[row_index, col_index+1] = value
                end
                row_index += 1
            end
        end
    end

    ######## reg_down by hour ed ########
    reg_d_output_by_type_year = Dict(scenario => Dict(t => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for t in types))
    for project in projects_all
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    realized_market_data = realized_market_data_dict[(y, scenario)]
                    if EIS.get_name(project) in keys(realized_market_data["reserve_perc_ed"])
                        inter = realized_market_data["reserve_perc_ed"]
                        reg_d_output_by_type_year[scenario][t][y] += vec(inter[EIS.get_name(project)]["Reg_Down"][1:num_hours]) * EIS.get_maxcap(project)
                    end
                end
            end
        end
    end
    data = reg_d_output_by_type_year[scenario]
    replace_nan_with_zero!(data)
    XLSX.openxlsx(joinpath(output_dir, "reg_down_output_by_type_hour_ed.xlsx"), mode="w") do xf
        for (sheet_name, inner_dict) in data
            XLSX.addsheet!(xf, sheet_name)
            ws = xf[sheet_name]
            row_index = 1
            inner = data = sort(collect(inner_dict); by=x -> x[1])
            for (year, values) in inner
                ws[row_index, 1] = year
                for (col_index, value) in enumerate(values)
                    ws[row_index, col_index+1] = value
                end
                row_index += 1
            end
        end
    end

    ######## price by hour ed ########
    eprice = Dict(scenario => Dict(y => Dict(r => zeros(num_hours) for r in collect(1:num_zones)) for y in collect(1:num_years)))
    eprice = Dict(scenario => Dict(r => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for r in collect(1:num_zones)))
    avg_eprice = Dict(scenario => Dict(y => zeros(num_hours) for y in collect(1:num_years)))
    realized_market_data_dict = market_data()

    for y in 1:num_years
        realized_market_data = realized_market_data_dict[(y, scenario)]
        inter = zeros(num_hours)
        for r = 1:num_zones
            eprice[scenario][r][y] = realized_market_data["energy_price_ed"][r, 1, :].data
        end
    end

    r_list = 1:num_zones
    data = eprice[scenario]
    replace_nan_with_zero!(data)
    XLSX.openxlsx(joinpath(output_dir, "price_by_hour_ed.xlsx"), mode="w") do xf
        for r in r_list
            sheet_name = "zone $r"
            XLSX.addsheet!(xf, sheet_name)
            ws = xf[sheet_name]
            row_index = 1
            if haskey(data, r)
                inner_dict = data[r]
                sorted_keys = sort(collect(keys(inner_dict)))
                for key in sorted_keys
                    ws[row_index, 1] = key
                    values = inner_dict[key]
                    for (col_index, value) in enumerate(values)
                        ws[row_index, col_index+1] = value
                    end
                    row_index += 1
                end
            end
        end
    end


    ######## generation by hour uc ########
    gen_output_by_type_year = Dict(scenario => Dict(t => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for t in types))
    realized_market_data_dict = market_data()

    for project in projects_all
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    realized_market_data = realized_market_data_dict[(y, scenario)]
                    if EIS.get_name(project) in keys(realized_market_data["capacity_factors_uc"])
                        gen_output_by_type_year[scenario][t][y] += realized_market_data["capacity_factors_uc"][EIS.get_name(project)][1, 1:num_hours] * EIS.get_maxcap(project)
                    end
                end
            end
        end
    end
    data = gen_output_by_type_year[scenario]
    replace_nan_with_zero!(data)
    XLSX.openxlsx(joinpath(output_dir, "gen_output_by_type_hour_uc.xlsx"), mode="w") do xf
        for (sheet_name, inner_dict) in data
            XLSX.addsheet!(xf, sheet_name)
            ws = xf[sheet_name]
            row_index = 1
            inner = data = sort(collect(inner_dict); by=x -> x[1])
            for (year, values) in inner
                ws[row_index, 1] = year
                for (col_index, value) in enumerate(values)
                    ws[row_index, col_index+1] = value
                end
                row_index += 1
            end
        end
    end

    ######## generation by year uc ########
    gen_output_by_type_year = Dict(scenario => Dict(t => zeros(num_years) for t in types))
    for project in projects_all
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    realized_market_data = realized_market_data_dict[(y, scenario)]
                    if EIS.get_name(project) in keys(realized_market_data["capacity_factors_uc"])
                        gen_output_by_type_year[scenario][t][y] += sum(filter(x -> x >= 0, realized_market_data["capacity_factors_uc"][EIS.get_name(project)][1, :])) * EIS.get_maxcap(project)
                    end
                end
            end
        end
    end
    
    CSV.write(joinpath(output_dir, "gen_output_by_type_year_uc.csv"), DataFrame(gen_output_by_type_year[scenario]))


    ######## reserve by hour uc ########
    reserve_output_by_type_year = Dict(scenario => Dict(t => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for t in types))
    for project in projects_all
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    realized_market_data = realized_market_data_dict[(y, scenario)]
                    if EIS.get_name(project) in keys(realized_market_data["reserve_perc_uc"])
                        inter = realized_market_data["reserve_perc_uc"]
                        reserve_output_by_type_year[scenario][t][y] += vec(inter[EIS.get_name(project)]["Reg_Up"][1:num_hours] + inter[EIS.get_name(project)]["Primary"][1:num_hours] + inter[EIS.get_name(project)]["Synchronous"][1:num_hours]) * EIS.get_maxcap(project)
                    end
                end
            end
        end
    end
    data = reserve_output_by_type_year[scenario]
    replace_nan_with_zero!(data)
    XLSX.openxlsx(joinpath(output_dir, "reserve_output_by_type_hour_uc.xlsx"), mode="w") do xf
        for (sheet_name, inner_dict) in data
            XLSX.addsheet!(xf, sheet_name)
            ws = xf[sheet_name]
            row_index = 1
            inner = data = sort(collect(inner_dict); by=x -> x[1])
            for (year, values) in inner
                ws[row_index, 1] = year
                for (col_index, value) in enumerate(values)
                    ws[row_index, col_index+1] = value
                end
                row_index += 1
            end
        end
    end

    ######## reg_down by hour uc ########
    reg_d_output_by_type_year = Dict(scenario => Dict(t => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for t in types))
    for project in projects_all
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    realized_market_data = realized_market_data_dict[(y, scenario)]
                    if EIS.get_name(project) in keys(realized_market_data["reserve_perc_uc"])
                        inter = realized_market_data["reserve_perc_uc"]
                        reg_d_output_by_type_year[scenario][t][y] += vec(inter[EIS.get_name(project)]["Reg_Down"][1:num_hours]) * EIS.get_maxcap(project)
                    end
                end
            end
        end
    end
    data = reg_d_output_by_type_year[scenario]
    replace_nan_with_zero!(data)
    XLSX.openxlsx(joinpath(output_dir, "reg_down_output_by_type_hour_uc.xlsx"), mode="w") do xf
        for (sheet_name, inner_dict) in data
            XLSX.addsheet!(xf, sheet_name)
            ws = xf[sheet_name]
            row_index = 1
            inner = data = sort(collect(inner_dict); by=x -> x[1])
            for (year, values) in inner
                ws[row_index, 1] = year
                for (col_index, value) in enumerate(values)
                    ws[row_index, col_index+1] = value
                end
                row_index += 1
            end
        end
    end
    ######## price by hour uc ########
    eprice = Dict(scenario => Dict(y => Dict(r => zeros(num_hours) for r in collect(1:num_zones)) for y in collect(1:num_years)))
    eprice = Dict(scenario => Dict(r => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for r in collect(1:num_zones)))
    avg_eprice = Dict(scenario => Dict(y => zeros(num_hours) for y in collect(1:num_years)))
    realized_market_data_dict = market_data()

    for y in 1:num_years
        realized_market_data = realized_market_data_dict[(y, scenario)]
        inter = zeros(num_hours)
        for r = 1:num_zones
            eprice[scenario][r][y] = realized_market_data["energy_price_uc"][r, 1, :].data
        end
    end
    r_list = 1:num_zones
    data = eprice[scenario]
    replace_nan_with_zero!(data)
    XLSX.openxlsx(joinpath(output_dir, "price_by_hour_uc.xlsx"), mode="w") do xf
        for r in r_list
            sheet_name = "zone $r"
            XLSX.addsheet!(xf, sheet_name)
            ws = xf[sheet_name]
            row_index = 1
            if haskey(data, r)
                inner_dict = data[r]
                sorted_keys = sort(collect(keys(inner_dict)))
                for key in sorted_keys
                    ws[row_index, 1] = key
                    values = inner_dict[key]
                    for (col_index, value) in enumerate(values)
                        ws[row_index, col_index+1] = value
                    end
                    row_index += 1
                end
            end
        end
    end


    ######## generation by hour md ########
    gen_output_by_type_year = Dict(scenario => Dict(t => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for t in types))
    realized_market_data_dict = market_data()

    for project in projects_all
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    realized_market_data = realized_market_data_dict[(y, scenario)]
                    if EIS.get_name(project) in keys(realized_market_data["capacity_factors_md"])
                        gen_output_by_type_year[scenario][t][y] += realized_market_data["capacity_factors_md"][EIS.get_name(project)][1, 1:num_hours] * EIS.get_maxcap(project)
                    end
                end
            end
        end
    end
    data = gen_output_by_type_year[scenario]
    replace_nan_with_zero!(data)
    XLSX.openxlsx(joinpath(output_dir, "gen_output_by_type_hour_md.xlsx"), mode="w") do xf
        for (sheet_name, inner_dict) in data
            XLSX.addsheet!(xf, sheet_name)
            ws = xf[sheet_name]
            row_index = 1
            inner = data = sort(collect(inner_dict); by=x -> x[1])
            for (year, values) in inner
                ws[row_index, 1] = year
                for (col_index, value) in enumerate(values)
                    ws[row_index, col_index+1] = value
                end
                row_index += 1
            end
        end
    end

    ######## generation by year md ########
    gen_output_by_type_year = Dict(scenario => Dict(t => zeros(num_years) for t in types))
    for project in projects_all
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    realized_market_data = realized_market_data_dict[(y, scenario)]
                    if EIS.get_name(project) in keys(realized_market_data["capacity_factors_md"])
                        gen_output_by_type_year[scenario][t][y] += sum(filter(x -> x >= 0, realized_market_data["capacity_factors_md"][EIS.get_name(project)][1, :])) * EIS.get_maxcap(project)
                    end
                end
            end
        end
    end

    CSV.write(joinpath(output_dir, "gen_output_by_type_year_md.csv"), DataFrame(gen_output_by_type_year[scenario]))

    ######## reserve by hour md ########
    reserve_output_by_type_year = Dict(scenario => Dict(t => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for t in types))
    for project in projects_all
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    realized_market_data = realized_market_data_dict[(y, scenario)]
                    if EIS.get_name(project) in keys(realized_market_data["reserve_perc_md"])
                        inter = realized_market_data["reserve_perc_md"]
                        reserve_output_by_type_year[scenario][t][y] += vec(inter[EIS.get_name(project)]["Reg_Up"][1:num_hours] + inter[EIS.get_name(project)]["Primary"][1:num_hours] + inter[EIS.get_name(project)]["Synchronous"][1:num_hours]) * EIS.get_maxcap(project)
                    end
                end
            end
        end
    end
    data = reserve_output_by_type_year[scenario]
    replace_nan_with_zero!(data)
    XLSX.openxlsx(joinpath(output_dir, "reserve_output_by_type_hour_md.xlsx"), mode="w") do xf
        for (sheet_name, inner_dict) in data
            XLSX.addsheet!(xf, sheet_name)
            ws = xf[sheet_name]
            row_index = 1
            inner = data = sort(collect(inner_dict); by=x -> x[1])
            for (year, values) in inner
                ws[row_index, 1] = year
                for (col_index, value) in enumerate(values)
                    ws[row_index, col_index+1] = value
                end
                row_index += 1
            end
        end
    end

    ######## reg_down by hour md ########
    reg_d_output_by_type_year = Dict(scenario => Dict(t => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for t in types))
    for project in projects_all
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    realized_market_data = realized_market_data_dict[(y, scenario)]
                    if EIS.get_name(project) in keys(realized_market_data["reserve_perc_md"])
                        inter = realized_market_data["reserve_perc_md"]
                        reg_d_output_by_type_year[scenario][t][y] += vec(inter[EIS.get_name(project)]["Reg_Down"][1:num_hours]) * EIS.get_maxcap(project)
                    end
                end
            end
        end
    end
    data = reg_d_output_by_type_year[scenario]
    replace_nan_with_zero!(data)
    XLSX.openxlsx(joinpath(output_dir, "reg_down_output_by_type_hour_md.xlsx"), mode="w") do xf
        for (sheet_name, inner_dict) in data
            XLSX.addsheet!(xf, sheet_name)
            ws = xf[sheet_name]
            row_index = 1
            inner = data = sort(collect(inner_dict); by=x -> x[1])
            for (year, values) in inner
                ws[row_index, 1] = year
                for (col_index, value) in enumerate(values)
                    ws[row_index, col_index+1] = value
                end
                row_index += 1
            end
        end
    end

    ######## price by hour md ########
    eprice = Dict(scenario => Dict(r => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for r in collect(1:num_zones)))
    avg_eprice = Dict(scenario => Dict(y => zeros(num_hours) for y in collect(1:num_years)))
    realized_market_data_dict = market_data()

    for y in 1:num_years
        realized_market_data = realized_market_data_dict[(y, scenario)]
        inter = zeros(num_hours)
        for r = 1:num_zones
            eprice[scenario][r][y] = realized_market_data["energy_price_md"][r, 1, :].data
        end
    end
    r_list = 1:num_zones
    data = eprice[scenario]
    replace_nan_with_zero!(data)
    XLSX.openxlsx(joinpath(output_dir, "price_by_hour_md.xlsx"), mode="w") do xf
        for r in r_list
            sheet_name = "zone $r"
            XLSX.addsheet!(xf, sheet_name)
            ws = xf[sheet_name]
            row_index = 1
            if haskey(data, r)
                inner_dict = data[r]
                sorted_keys = sort(collect(keys(inner_dict)))
                for key in sorted_keys
                    ws[row_index, 1] = key
                    values = inner_dict[key]
                    for (col_index, value) in enumerate(values)
                        ws[row_index, col_index+1] = value
                    end
                    row_index += 1
                end
            end
        end
    end


    ######## reserve price by hour ########
    r_list = ["Reg_Down", "Reg_Up", "Primary", "Synchronous"]
    eprice = Dict(scenario => Dict(r => Dict(y => zeros(num_hours) for y in collect(1:num_years)) for r in r_list))
    avg_eprice = Dict(scenario => Dict(y => zeros(num_hours) for y in collect(1:num_years)))
    realized_market_data_dict = market_data()
    str_vect = ["ed", "uc", "md"]
    for str in str_vect
        for r in r_list
            for y in 1:num_years
                realized_market_data = realized_market_data_dict[(y, scenario)]
                eprice[scenario][r][y] = vec(realized_market_data["reserve_price_"*str][r])
            end
        end
        data = eprice[scenario]
        XLSX.openxlsx(joinpath(output_dir, "reserve_price_" * str * ".xlsx"), mode="w") do xf
            for r in r_list
                sheet_name = "$r"
                XLSX.addsheet!(xf, sheet_name)
                ws = xf[sheet_name]
                row_index = 1
                if haskey(data, r)
                    inner_dict = data[r]
                    sorted_keys = sort(collect(keys(inner_dict)))
                    for key in sorted_keys
                        ws[row_index, 1] = key
                        values = inner_dict[key]
                        for (col_index, value) in enumerate(values)
                            ws[row_index, col_index+1] = value
                        end
                        row_index += 1
                    end
                end
            end
        end
    end


    #########
    investment_df = DataFrame()
    retirement_df = DataFrame()
    for t in types
        investment_df[!, Symbol(t)] = zeros(num_years)
        retirement_df[!, Symbol(t)] = zeros(num_years)
    end

    projects_all = EIS.get_decidedprojects(simulation_data)
    for project in projects_all
        construction_year = EIS.get_construction_year(project)
        retirement_year = EIS.get_retirement_year(project)
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    if construction_year == y
                        investment_df[y, t] += EIS.get_maxcap(project)
                    end
                    if retirement_year == y
                        retirement_df[y, t] += EIS.get_maxcap(project)
                    end
                end
            end
        end
    end

    mapcols(col -> replace!(col, NaN => 0.0), investment_df)
    mapcols(col -> replace!(col, NaN => 0.0), retirement_df)


    XLSX.openxlsx(joinpath(output_dir, "investment_cap_by_year.xlsx"), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(investment_df)), DataFrames.names(investment_df), anchor_cell=XLSX.CellRef("A1"))
    end   

    XLSX.openxlsx(joinpath(output_dir, "retirement_cap_by_year.xlsx"), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(retirement_df)), DataFrames.names(retirement_df), anchor_cell=XLSX.CellRef("A1"))
    end        

    # CSV.write(joinpath(output_dir, "investment_cap_by_year.xlsx"), investment_df)
    # CSV.write(joinpath(output_dir, "retirement_cap_by_year.xlsx"), retirement_df)

    investment_by_type_year = Dict(scenario => Dict(t => zeros(num_years) for t in types))
    retirement_by_type_year = Dict(scenario => Dict(t => zeros(num_years) for t in types))

    for project in projects_all
        construction_year = EIS.get_construction_year(project)
        retirement_year = EIS.get_retirement_year(project)
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    if construction_year == y
                        investment_by_type_year[scenario][t][y] += EIS.get_maxcap(project)
                    end
                    if retirement_year == y
                        retirement_by_type_year[scenario][t][y] += EIS.get_maxcap(project)
                    end
                end
            end
        end
    end


    investment_by_tech_df = DataFrame()
    retirement_by_tech_df = DataFrame()
    for t in types
        investment_by_tech_df[!, Symbol(t)] = zeros(num_years)
        retirement_by_tech_df[!, Symbol(t)] = zeros(num_years)
        investment_by_tech_df[!, t] = investment_by_type_year[scenario][t]
        retirement_by_tech_df[!, t] = retirement_by_type_year[scenario][t]
    end

    mapcols(col -> replace!(col, NaN => 0.0), investment_by_tech_df)
    mapcols(col -> replace!(col, NaN => 0.0), retirement_by_tech_df)

    XLSX.openxlsx(joinpath(output_dir, "investment_cap_by_tech.xlsx"), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(investment_by_tech_df)), DataFrames.names(investment_by_tech_df), anchor_cell=XLSX.CellRef("A1"))
    end        
    XLSX.openxlsx(joinpath(output_dir, "retirement_cap_by_tech.xlsx"), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(retirement_by_tech_df)), DataFrames.names(retirement_by_tech_df), anchor_cell=XLSX.CellRef("A1"))
    end            


    # CSV.write(joinpath(output_dir, "investment_cap_by_tech.xlsx"), investment_by_tech_df)
    # CSV.write(joinpath(output_dir, "retirement_cap_by_tech.xlsx"), retirement_by_tech_df)

    ########## total capacity & derated capacity by year ###########

    total_cap = Dict(scenario => zeros(num_years))
    total_cap_by_tech = Dict(scenario => Dict(t => zeros(num_years) for t in types))
    derating_data_dict = Dict(y => DataFrame() for y in 1:num_years)
    yearly_derated_cap = Dict(scenario => zeros(num_years))
    yearly_derated_cap_by_tech = Dict(scenario => Dict(t => zeros(num_years) for t in types))

    for y in 1:num_years
        if isfile(joinpath(results_dir, "$scenario", "derating_data", scena_value, "derating_data_year_$(y).h5"))
            derating_data_dict[y] = EIS.load_derating_factors(joinpath(results_dir, "$scenario", "derating_data", scena_value, "derating_data_year_$(y).h5"))
        else
            derating_data_dict[y] = EIS.load_derating_factors(joinpath(results_dir, "$scenario", "derating_data", scena_value, "derating_data_year_$(1).h5"))
        end
    end
    for project in projects_all
        name = EIS.get_name(project)
        construction_year = EIS.get_construction_year(project)
        retirement_year = EIS.get_retirement_year(project)
        for t in types
            if t == EIS.get_type(EIS.get_tech(project))
                for y in 1:num_years
                    if y >= construction_year && retirement_year > y
                        total_cap[scenario][y] += EIS.get_maxcap(project)
                        total_cap_by_tech[scenario][t][y] += EIS.get_maxcap(project)
                        if EIS.get_type(EIS.get_tech(project)) == "PVe" || EIS.get_type(EIS.get_tech(project)) == "WT" # occursin("WT", name) || occursin("PV", name) || occursin("WIND", name)
                            yearly_derated_cap[scenario][y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "existing_$(EIS.get_type(EIS.get_tech(project)))_$(EIS.get_zone(EIS.get_tech(project)))"]
                            yearly_derated_cap_by_tech[scenario][t][y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "existing_$(EIS.get_type(EIS.get_tech(project)))_$(EIS.get_zone(EIS.get_tech(project)))"]
                        elseif EIS.get_type(EIS.get_tech(project)) == "BA" || EIS.get_type(EIS.get_tech(project)) == "LDES" # occursin("BA", name)
                            yearly_derated_cap[scenario][y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "STOR_4"]
                            yearly_derated_cap_by_tech[scenario][t][y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "STOR_4"]
                        else
                            yearly_derated_cap[scenario][y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "$(EIS.get_type(EIS.get_tech(project)))"]
                            yearly_derated_cap_by_tech[scenario][t][y] += EIS.get_maxcap(project) * derating_data_dict[y][1, "$(EIS.get_type(EIS.get_tech(project)))"]
                        end
                    end
                end
            end
        end
    end
    write_capacity_by_year(output_dir, projects_all, types, num_years, total_cap_by_tech[scenario],
                           yearly_derated_cap_by_tech[scenario])
    total_cap_df = DataFrame()
    yearly_derated_cap_df = DataFrame()

    total_cap_df[!, Symbol(scenario)] = zeros(num_years)
    yearly_derated_cap_df[!, Symbol(scenario)] = zeros(num_years)
    total_cap_df[!, scenario] = total_cap[scenario]
    yearly_derated_cap_df[!, scenario] = yearly_derated_cap[scenario]
    total_cap_by_tech_df = DataFrame()
    yearly_derated_cap_by_tech_df = DataFrame()
    for t in types
        total_cap_by_tech_df[!, Symbol(t)] = zeros(num_years)
        yearly_derated_cap_by_tech_df[!, Symbol(t)] = zeros(num_years)
        total_cap_by_tech_df[!, t] = total_cap_by_tech[scenario][t]
        yearly_derated_cap_by_tech_df[!, t] = yearly_derated_cap_by_tech[scenario][t]
    end

    mapcols(col -> replace!(col, NaN => 0.0), total_cap_by_tech_df)
    mapcols(col -> replace!(col, NaN => 0.0), yearly_derated_cap_by_tech_df)
    mapcols(col -> replace!(col, NaN => 0.0), total_cap_df)
    mapcols(col -> replace!(col, NaN => 0.0), yearly_derated_cap_df)

    XLSX.openxlsx(joinpath(output_dir, "total_cap_by_tech.xlsx"), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(total_cap_by_tech_df)), DataFrames.names(total_cap_by_tech_df), anchor_cell=XLSX.CellRef("A1"))
    end  
    XLSX.openxlsx(joinpath(output_dir, "yearly_derated_cap_by_tech.xlsx"), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(yearly_derated_cap_by_tech_df)), DataFrames.names(yearly_derated_cap_by_tech_df), anchor_cell=XLSX.CellRef("A1"))
    end  
    XLSX.openxlsx(joinpath(output_dir, "total_cap_by_year.xlsx"), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(total_cap_df)), DataFrames.names(total_cap_df), anchor_cell=XLSX.CellRef("A1"))
    end  
    XLSX.openxlsx(joinpath(output_dir, "yearly_derated_cap_by_year.xlsx"), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(yearly_derated_cap_df)), DataFrames.names(yearly_derated_cap_df), anchor_cell=XLSX.CellRef("A1"))
    end              

    # CSV.write(joinpath(output_dir, "total_cap_by_tech.xlsx"), total_cap_by_tech_df)
    # CSV.write(joinpath(output_dir, "yearly_derated_cap_by_tech.xlsx"), yearly_derated_cap_by_tech_df)
    # CSV.write(joinpath(output_dir, "total_cap_by_year.xlsx"), total_cap_df)
    # CSV.write(joinpath(output_dir, "yearly_derated_cap_by_year.xlsx"), yearly_derated_cap_df)

    ###############################################################

    total_cap_st_df = DataFrame()
    total_cap_nust_df = DataFrame()
    total_cap_cc_df = DataFrame()
    total_cap_ct_df = DataFrame()
    total_cap_gt_df = DataFrame()
    total_cap_rect_df = DataFrame()
    total_cap_hy_df = DataFrame()
    total_cap_wt_df = DataFrame()
    total_cap_pv_df = DataFrame()
    total_cap_ba_df = DataFrame()
    total_cap_LDES_df = DataFrame()

    yearly_derated_cap_st_df = DataFrame()
    yearly_derated_cap_nust_df = DataFrame()
    yearly_derated_cap_cc_df = DataFrame()
    yearly_derated_cap_ct_df = DataFrame()
    yearly_derated_cap_gt_df = DataFrame()
    yearly_derated_cap_rect_df = DataFrame()
    yearly_derated_cap_hy_df = DataFrame()
    yearly_derated_cap_wt_df = DataFrame()
    yearly_derated_cap_pv_df = DataFrame()
    yearly_derated_cap_ba_df = DataFrame()
    yearly_derated_cap_LDES_df = DataFrame()

    total_cap_st_df[!, Symbol(scenario)] = zeros(num_years)
    total_cap_nust_df[!, Symbol(scenario)] = zeros(num_years)
    total_cap_cc_df[!, Symbol(scenario)] = zeros(num_years)
    total_cap_ct_df[!, Symbol(scenario)] = zeros(num_years)
    total_cap_gt_df[!, Symbol(scenario)] = zeros(num_years)
    total_cap_rect_df[!, Symbol(scenario)] = zeros(num_years)
    total_cap_hy_df[!, Symbol(scenario)] = zeros(num_years)
    total_cap_wt_df[!, Symbol(scenario)] = zeros(num_years)
    total_cap_pv_df[!, Symbol(scenario)] = zeros(num_years)
    total_cap_ba_df[!, Symbol(scenario)] = zeros(num_years)
    total_cap_LDES_df[!, Symbol(scenario)] = zeros(num_years)

    yearly_derated_cap_st_df[!, Symbol(scenario)] = zeros(num_years)
    yearly_derated_cap_nust_df[!, Symbol(scenario)] = zeros(num_years)
    yearly_derated_cap_cc_df[!, Symbol(scenario)] = zeros(num_years)
    yearly_derated_cap_ct_df[!, Symbol(scenario)] = zeros(num_years)
    yearly_derated_cap_gt_df[!, Symbol(scenario)] = zeros(num_years)
    yearly_derated_cap_rect_df[!, Symbol(scenario)] = zeros(num_years)
    yearly_derated_cap_hy_df[!, Symbol(scenario)] = zeros(num_years)
    yearly_derated_cap_wt_df[!, Symbol(scenario)] = zeros(num_years)
    yearly_derated_cap_pv_df[!, Symbol(scenario)] = zeros(num_years)
    yearly_derated_cap_ba_df[!, Symbol(scenario)] = zeros(num_years)
    yearly_derated_cap_LDES_df[!, Symbol(scenario)] = zeros(num_years)
    for t in types
        if t == "ST"
            total_cap_st_df[!, scenario] = total_cap_by_tech[scenario][t]
            yearly_derated_cap_st_df[!, scenario] = yearly_derated_cap_by_tech[scenario][t]
        elseif t == "NU_ST"
            total_cap_nust_df[!, scenario] = total_cap_by_tech[scenario][t]
            yearly_derated_cap_nust_df[!, scenario] = yearly_derated_cap_by_tech[scenario][t]
        elseif t == "CC"
            total_cap_cc_df[!, scenario] = total_cap_by_tech[scenario][t]
            yearly_derated_cap_cc_df[!, scenario] = yearly_derated_cap_by_tech[scenario][t]
        elseif t == "CT"
            total_cap_ct_df[!, scenario] = total_cap_by_tech[scenario][t]
            yearly_derated_cap_ct_df[!, scenario] = yearly_derated_cap_by_tech[scenario][t]
        elseif t == "GT"
            total_cap_gt_df[!, scenario] = total_cap_by_tech[scenario][t]
            yearly_derated_cap_gt_df[!, scenario] = yearly_derated_cap_by_tech[scenario][t]
        elseif t == "RE_CT"
            total_cap_rect_df[!, scenario] = total_cap_by_tech[scenario][t]
            yearly_derated_cap_rect_df[!, scenario] = yearly_derated_cap_by_tech[scenario][t]
        elseif t == "HY"
            total_cap_hy_df[!, scenario] = total_cap_by_tech[scenario][t]
            yearly_derated_cap_hy_df[!, scenario] = yearly_derated_cap_by_tech[scenario][t]
        elseif t == "WT"
            total_cap_wt_df[!, scenario] = total_cap_by_tech[scenario][t]
            yearly_derated_cap_wt_df[!, scenario] = yearly_derated_cap_by_tech[scenario][t]
        elseif t == "PVe"
            total_cap_pv_df[!, scenario] = total_cap_by_tech[scenario][t]
            yearly_derated_cap_pv_df[!, scenario] = yearly_derated_cap_by_tech[scenario][t]
        elseif t == "BA"
            total_cap_ba_df[!, scenario] = total_cap_by_tech[scenario][t]
            yearly_derated_cap_ba_df[!, scenario] = yearly_derated_cap_by_tech[scenario][t]
        elseif t == "LDES"
            total_cap_LDES_df[!, scenario] = total_cap_by_tech[scenario][t]
            yearly_derated_cap_LDES_df[!, scenario] = yearly_derated_cap_by_tech[scenario][t]
        end
    end


cap_output_dict = Dict("total_cap_by_year_st.xlsx" => total_cap_st_df,
    "derated_cap_by_year_st.xlsx" => yearly_derated_cap_st_df,
    "total_cap_by_year_nust.xlsx" => total_cap_nust_df,
    "derated_cap_by_year_nust.xlsx" => yearly_derated_cap_nust_df,
    "total_cap_by_year_cc.xlsx" => total_cap_cc_df,
    "derated_cap_by_year_cc.xlsx" => yearly_derated_cap_cc_df,
    "total_cap_by_year_ct.xlsx" => total_cap_ct_df,
    "derated_cap_by_year_ct.xlsx" => yearly_derated_cap_ct_df,
    "total_cap_by_year_gt.xlsx" => total_cap_gt_df,
    "derated_cap_by_year_gt.xlsx" => yearly_derated_cap_gt_df,
    "total_cap_by_year_rect.xlsx" => total_cap_rect_df,
    "derated_cap_by_year_rect.xlsx" => yearly_derated_cap_rect_df,
    "total_cap_by_year_hy.xlsx" => total_cap_hy_df,
    "derated_cap_by_year_hy.xlsx" => yearly_derated_cap_hy_df,
    "total_cap_by_year_wt.xlsx" => total_cap_wt_df,
    "derated_cap_by_year_wt.xlsx" => yearly_derated_cap_wt_df,
    "total_cap_by_year_pv.xlsx" => total_cap_pv_df,
    "derated_cap_by_year_pv.xlsx" => yearly_derated_cap_pv_df,
    "total_cap_by_year_ba.xlsx" => total_cap_ba_df,
    "derated_cap_by_year_ba.xlsx" => yearly_derated_cap_ba_df,
    "total_cap_by_year_LDES.xlsx" => total_cap_LDES_df,
    "derated_cap_by_year_LDES.xlsx" => yearly_derated_cap_LDES_df
)

for (file_name, df) in pairs(cap_output_dict)
    XLSX.openxlsx(joinpath(output_dir, file_name), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(df)), DataFrames.names(df), anchor_cell=XLSX.CellRef("A1"))
    end
end
    ###############################################################

    retire_cap_st_df = DataFrame()
    retire_cap_nust_df = DataFrame()
    retire_cap_cc_df = DataFrame()
    retire_cap_ct_df = DataFrame()
    retire_cap_gt_df = DataFrame()
    retire_cap_rect_df = DataFrame()
    retire_cap_hy_df = DataFrame()
    retire_cap_wt_df = DataFrame()
    retire_cap_pv_df = DataFrame()
    retire_cap_ba_df = DataFrame()
    retire_cap_LDES_df = DataFrame()

    retire_cap_st_df[!, Symbol(scenario)] = zeros(num_years)
    retire_cap_nust_df[!, Symbol(scenario)] = zeros(num_years)
    retire_cap_cc_df[!, Symbol(scenario)] = zeros(num_years)
    retire_cap_ct_df[!, Symbol(scenario)] = zeros(num_years)
    retire_cap_gt_df[!, Symbol(scenario)] = zeros(num_years)
    retire_cap_rect_df[!, Symbol(scenario)] = zeros(num_years)
    retire_cap_hy_df[!, Symbol(scenario)] = zeros(num_years)
    retire_cap_wt_df[!, Symbol(scenario)] = zeros(num_years)
    retire_cap_pv_df[!, Symbol(scenario)] = zeros(num_years)
    retire_cap_ba_df[!, Symbol(scenario)] = zeros(num_years)
    retire_cap_LDES_df[!, Symbol(scenario)] = zeros(num_years)

    for t in types
        if t == "ST"
            retire_cap_st_df[!, scenario] = retirement_by_type_year[scenario][t]
        elseif t == "NU_ST"
            retire_cap_nust_df[!, scenario] = retirement_by_type_year[scenario][t]
        elseif t == "CC"
            retire_cap_cc_df[!, scenario] = retirement_by_type_year[scenario][t]
        elseif t == "CT"
            retire_cap_ct_df[!, scenario] = retirement_by_type_year[scenario][t]
        elseif t == "GT"
            retire_cap_gt_df[!, scenario] = retirement_by_type_year[scenario][t]
        elseif t == "RE_CT"
            retire_cap_rect_df[!, scenario] = retirement_by_type_year[scenario][t]
        elseif t == "HY"
            retire_cap_hy_df[!, scenario] = retirement_by_type_year[scenario][t]
        elseif t == "WT"
            retire_cap_wt_df[!, scenario] = retirement_by_type_year[scenario][t]
        elseif t == "PVe"
            retire_cap_pv_df[!, scenario] = retirement_by_type_year[scenario][t]
        elseif t == "BA"
            retire_cap_ba_df[!, scenario] = retirement_by_type_year[scenario][t]
        elseif t == "LDES"
            retire_cap_LDES_df[!, scenario] = retirement_by_type_year[scenario][t]
        end
    end


retire_cap_dict = Dict("retire_cap_by_year_st.xlsx" => retire_cap_st_df,
    "retire_cap_by_year_nust.xlsx" => retire_cap_nust_df,
    "retire_cap_by_year_cc.xlsx" => retire_cap_cc_df,
    "retire_cap_by_year_ct.xlsx" => retire_cap_ct_df,    
    "retire_cap_by_year_gt.xlsx" => retire_cap_gt_df,
    "retire_cap_by_year_rect.xlsx" => retire_cap_rect_df,
    "retire_cap_by_year_hy.xlsx" => retire_cap_hy_df,
    "retire_cap_by_year_wt.xlsx" => retire_cap_wt_df,
    "retire_cap_by_year_pv.xlsx" => retire_cap_pv_df,
    "retire_cap_by_year_ba.xlsx" => retire_cap_ba_df,
    "retire_cap_by_year_LDES.xlsx" => retire_cap_LDES_df
)

    for (file_name, df) in pairs(retire_cap_dict)
        XLSX.openxlsx(joinpath(output_dir, file_name), mode="w") do xf
        XLSX.writetable!(xf[1], collect(DataFrames.eachcol(df)), DataFrames.names(df), anchor_cell=XLSX.CellRef("A1"))
        end 
    end
    
end