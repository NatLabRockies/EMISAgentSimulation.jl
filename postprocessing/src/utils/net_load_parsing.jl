function parse_net_load(work_dir:: String, results_dir:: String, output_dir:: String, scenario:: String, scena_value:: String, num_years:: Int, timeseries_data_dir::String;
                        preloaded_simulation=nothing)   # the caller's EIS.load_simulation(run, num_years); nothing = load it here

    net_load_df = DataFrame("scenario" => [], "year" => [], "month" => [], "day" => [], "period" => [], "wind" => [], "solar" => [], "net_load" => [])

    simulation_data = isnothing(preloaded_simulation) ?
        (@timeit TO "load_simulation" EIS.load_simulation(joinpath(results_dir, scenario), num_years)) : preloaded_simulation
    projects_all = EIS.get_decidedprojects(simulation_data)
    zones = unique(EIS.get_zone.(EIS.get_tech.(projects_all)))

    solar_projects =[]
    wind_projects = []
    load_columns = ["load_$zone" for zone in zones]

    for project in projects_all
        tech = EIS.get_type(EIS.get_tech(project))
        name = EIS.get_name(project)
        if tech == "PVe"
            push!(solar_projects, name)
        elseif tech == "WT"
            push!(wind_projects, name)
        end
    end


    for y in 1:num_years
        net_load_data = read_data(joinpath(timeseries_data_dir, "$scena_value", "sim_year_$y","Net Load Data", "load_n_vg_data.csv"))
        wind_values = sum(eachcol(net_load_data[!, Cols(name -> name in wind_projects)]))
        solar_values  = sum(eachcol(net_load_data[!, Cols(name -> name in solar_projects)]))
        load_values = sum(eachcol(net_load_data[!, Cols(name -> name in load_columns)]))
        append!(net_load_df,
        DataFrame(
            "scenario" => scenario,
            "year" => net_load_data.Year .+ y,
            "month" => net_load_data.Month,
            "day" => net_load_data.Day,
            "period" => net_load_data.Period,
            "wind" => wind_values,
            "solar" => solar_values,
            "net_load" => load_values - (wind_values + solar_values)
        ))
    end

    CSV.write(joinpath(output_dir, "net_load_timeseries.csv"), net_load_df)
end
        