# Port of write_gen_output_by_type_year and plot_generation (EMISPlotting/viz_utils.py).

"""write_gen_output_by_type_year: sum each technology's hourly first-stage generation per year and write
gen_output_by_type_year_<ms>.csv INTO the post-processing run folder (as the Python does)."""
function write_gen_output_by_type_year(scen_dir, ms)
    sheets = read_workbook(joinpath(scen_dir, "gen_output_by_type_hour_" * ms * ".xlsx"); sheet_name = nothing,
                           header = nothing)
    delete_sheet!(sheets, "Sheet1")
    out = DataFrame()
    for (key, d) in sheets
        hours = names(d)[2:end]                      # drop the enumerated 'Year' column
        dfk = DataFrame("Year" => collect(1:nrow(d)), key => row_sums(d, hours))
        out = (nrow(out) == 0 && ncol(out) == 0) ? dfk : sort!(outerjoin(out, dfk; on = "Year"), "Year")
    end
    select!(out, Not("Year"))
    CSV.write(joinpath(scen_dir, "gen_output_by_type_year_" * ms * ".csv"), out; missingstring = "")
end

function plot_generation()
    c = cfg()
    for result in gen_results_list
        println("\n>>>>> Plotting generation results for: $result <<<<<\n")
        df = DataFrame()
        for scenario in c.scenarios_list
            println("   -- Gathering $result: scenario=$scenario --")
            first_stage = get_first_stage(scenario)
            write_gen_output_by_type_year(joinpath(c.root_dir, scenario), first_stage)
            scen_dir = joinpath(c.root_dir, scenario)
            res_dir = joinpath(scen_dir, "$(result)_$(first_stage).csv")
            isfile(res_dir) || continue
            d = read_csv(res_dir)
            dfin = melt(join_years(Pair{String, Vector}[n => collect(d[!, n]) for n in names(d)]), ["Year"], "tech",
                        scenario)
            df = (nrow(df) == 0 && ncol(df) == 0) ? dfin : innerjoin(df, dfin; on = ["Year", "tech"], matchmissing = :equal,
                                                                      order = :left)
        end
        df[!, "tech"] = get.(Ref(tech_rename), df.tech, df.tech)
        df = df[[x !== "Gas-T" && !(x isa AbstractString && x == "Gas-T") for x in df.tech], :]
        smap = scenario_map()
        rename!(df, [i <= 2 ? n => n : n => get(smap, n, n) for (i, n) in enumerate(names(df))])

        println("\n   -- Plotting stacked generation results for each scenario through  $(maximum(c.all_years_list)) --   \n")
        per_scen = [(scenario_name(s), df[!, ["Year", "tech", scenario_name(s)]]) for s in c.scenarios_list]
        filter!(p -> nrow(p[2]) > 0, per_scen)
        ylim = shared_ylim([stacked_extent_by_tech(d, "Year", n) for (n, d) in per_scen])
        for (scen_name, df_plot) in per_scen
            println("   -- Plotting stacked generation: scenario=$scen_name --")
            save_stacked_bar_by_tech(df_plot, "Year", scen_name, color_values(map_color_tech), sorted_name_tech, true,
                                     "Year", map_ylabel_out[result], map_title_out[result], "Scenario: " * scen_name,
                                     fig_path("generation", result * "_stacked_" * scen_name * ".jpg"); legend_ncol = 6,
                                     ylim = ylim)
        end

        println("\n   -- Plotting stacked generation results for all scenarios and year:  $GSw_year  --   \n")
        if GSw_year == 1
            df = sum_by(df, ["tech"])
            df[!, "Year"] = fill("All", nrow(df))
            title_year = " Years (1-$(maximum(parse.(Int, c.all_years_list))))"
        else
            df = df[df.Year .== GSw_year, :]
            title_year = " in $GSw_year"
        end
        to_csv(df, table_path("df_total_gen.csv"))
        df = select(df, Not("Year"))
        save_horizontal_stacked_bar_by_tech(df, sorted_name_tech, color_values(map_color_tech), map_ylabel_out[result],
                                            map_title_out[result] * title_year,
                                            fig_path("generation", result * "_" * string(GSw_year) * ".jpg"))
    end
end
