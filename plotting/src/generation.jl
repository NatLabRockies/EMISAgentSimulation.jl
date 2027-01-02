# Port of plot_generation (EMISPlotting/viz_utils.py).
# Reads post-processing's gen_output_by_type_year_<first stage>.csv (hours >= 0 only, so storage = discharge). The
# Python (and this port until Jan 2027) first rewrote that file in the post-processing folder from the hourly sheets,
# summing every hour (storage net of charging, e.g. LDES -1,011 vs 5,837 GWh in ERCOT year 4).

function plot_generation()
    c = cfg()
    for result in gen_results_list
        println("\n>>>>> Plotting generation results for: $result <<<<<\n")
        df = DataFrame()
        for scenario in c.scenarios_list
            println("   -- Gathering $result: scenario=$scenario --")
            first_stage = get_first_stage(scenario)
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
