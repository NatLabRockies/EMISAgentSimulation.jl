# Port of plot_system_cost (EMISPlotting/viz_utils.py).

"""Total system cost per scenario divided by the years modeled (years_by_scenario). first_stage=true reads
Total_Cost_<first stage> and then copies every column except fuel/carbon from the full-run Total_Cost (as the Python
does; its docstring says the opposite)."""
function plot_system_cost(first_stage::Bool)
    c = cfg()
    for result in sc_results_list
        println("\n>>>>> Plotting Total System Cost results for: $result <<<<<\n")
        df = DataFrame()
        idx = Int[]
        for scenario in reverse(c.scenarios_list)
            println("   -- Gathering $result: scenario=$scenario --")
            scen_dir = joinpath(c.root_dir, scenario)
            dfin = DataFrame()
            if first_stage
                fs = get_first_stage(scenario)
                res_dir = resolve_result_path(scen_dir, result; first_stage = fs)
                println("Checking $(joinpath(scen_dir, "$(result)_$(fs).xlsx"))")
                if res_dir !== nothing
                    dfin = first_row_as_header(get_sheet(read_workbook(res_dir; sheet_name = nothing, header = nothing),
                                                    "Total_Cost"))
                    df_master = first_row_as_header(get_sheet(read_workbook(joinpath(scen_dir, "$result.xlsx");
                                                                       sheet_name = nothing, header = nothing),
                                                         "Total_Cost"))
                    for col in names(df_master)
                        col in ("fuel", "carbon") && continue
                        nrow(df_master) == nrow(dfin) || error("Total_Cost row counts differ")
                        dfin[!, col] = df_master[!, col]
                    end
                else
                    println("$(joinpath(scen_dir, "$(result)_$(fs).xlsx")) not found!!!!!")
                end
            else
                res_dir = resolve_result_path(scen_dir, result)
                if res_dir !== nothing
                    dfin = first_row_as_header(get_sheet(read_workbook(res_dir; sheet_name = nothing, header = nothing),
                                                    "Total_Cost"))
                else
                    println("$(joinpath(scen_dir, result * ".xlsx")) not found!!!!!")
                end
            end
            df = (nrow(df) == 0 && ncol(df) == 0) || nrow(df) == 0 ? dfin : vcat(df, dfin; cols = :union)
        end
        # merge scaling by year parameter (inner merge on Case keeps df order)
        ys = DataFrame(Case = collect(keys(c.years_scale)), scale = collect(values(c.years_scale)))
        df = innerjoin(df, ys; on = "Case", matchmissing = :equal, order = :left)
        cost_cols = [n for n in names(df) if !(n in ("Case", "scale"))]
        for n in cost_cols
            df[!, n] = [ismissing(x) ? missing : x / Float64(s) for (x, s) in zip(df[!, n], df.scale)]
        end
        select!(df, Not("scale"))
        df[!, "Case"] = get.(Ref(scenario_map()), df.Case, df.Case)
        df = rename(n -> get(cost_rename, n, n), df)
        to_csv(df, table_path("df_total_cost.csv"))

        df, colors = combine_startup_shutdown_columns(df, map_color_cost)
        df = df[end:-1:1, :]
        series = [n for n in names(df) if n != "Case"]
        M = Matrix{Union{Missing, Float64}}(hcat([tofloat.(df[!, s]) for s in series]...))
        mf = mpl_figure(; suptitle = map_title_out[result], xlabel = map_ylabel_out[result], ylabel = "Scenario",
                        xtick_rotation = 30, tick_fontsize = 8)
        elems, labels = pd_bar!(mf, df.Case, series, isempty(series) ? zeros(nrow(df), 0) : M; colors = colors,
                                stacked = true, horizontal = true)
        add_legend!(mf, elems, labels; ncol = 5, fontsize = 8)
        save_figure(mf, fig_path("system_cost", result * ".jpg"))
    end
end
