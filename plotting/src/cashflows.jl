# Port of plot_annual_cashflows and plot_annual_cashflows_by_tech (EMISPlotting/viz_utils.py).

"""Stacked bars by year (costs first, then revenues) with a dot at each year's net cash flow and a zero line.
The Python (plt.xticks(df_plot.index.values)) left the first bar unlabelled and added an empty tick past the last
bar; here every bar gets its year label (Dec 2026)."""
function plot_cashflow_bars(df_plot, sorted_cols, sorted_colors, npv, ylabel, suptitle, title, path; ylim = nothing)
    mf = mpl_figure(; suptitle = suptitle, title = title, title_fontsize = 12, xlabel = "Year", ylabel = ylabel,
                    tick_fontsize = 10, ytick_fontsize = 8)
    years = df_plot.Year
    elems, labels = pd_bar!(mf, years, sorted_cols, colmatrix(df_plot, sorted_cols); colors = sorted_colors,
                            stacked = true)
    n = length(years)                       # bars sit at 0..n-1: one labelled tick per bar
    set_xticks!(mf.ax, collect(0.0:n-1), string.(years))
    n == 0 || xlims!(mf.ax, -0.5, n - 0.5)
    add_legend!(mf, elems, labels; ncol = 4, fontsize = 8)
    dots!(mf, 0:length(npv)-1, npv)
    hline0!(mf)
    ylim === nothing || ylims!(mf.ax, ylim...)
    save_figure(mf, path)
end

function plot_annual_cashflows(first_stage::Bool)
    c = cfg()
    parts = DataFrame[]
    sorted_cols = String[]; sorted_colors = String[]
    figs = []                               # drawn after all scenarios are read, so they can share one y range
    for result in annual_cashflows_list
        out = map_results_out[result]
        println("\n>>>>> Gathering annual cashflow results for: $result <<<<<\n")
        for scenario in c.scenarios_list
            scen_dir = joinpath(c.root_dir, scenario)
            if first_stage
                res_dir = resolve_result_path(scen_dir, result; first_stage = get_first_stage(scenario))
                res_dir === nothing && continue
            else
                res_dir = resolve_result_path(scen_dir, result)
                if res_dir === nothing
                    println("\n File not found: \n $(joinpath(scen_dir, result * ".xlsx"))")
                    continue
                end
            end
            dfin = read_workbook(res_dir; sheet_name = nothing)
            delete_sheet!(dfin, "Description")
            df_plot = get_category_sheet(dfin)
            println("   -- Plotting annual cashflows: scenario=$scenario --")
            df_plot = df_plot[!, vcat(["Case", "Year"], all_costs_list, all_revs_list)]
            df_plot = rename_cols(rename_cols(df_plot, cost_rename), rev_rename)
            df_plot, _ = combine_startup_shutdown_columns(df_plot, map_color_npv)
            df_plot, colors = combine_operating_reserves_and_costs(df_plot)
            for n in names(df_plot)
                n in ("Year", "Case") && continue
                df_plot[!, n] = [ismissing(x) ? missing : x * (1 / 1e9) for x in df_plot[!, n]]
            end
            push!(parts, copy(df_plot))
            select!(df_plot, Not("Case"))
            npv = rowsum(df_plot, [n for n in names(df_plot) if n != "Year"])
            sorted_cols = vcat([n for n in color_names(map_color_cost) if n in names(df_plot)],
                               ["Operating Costs", "Operating Reserves"],
                               [n for n in color_names(map_color_rev) if n in names(df_plot)])
            sorted_colors = [lookup_color(colors, n) for n in sorted_cols]
            push!(figs, (df_plot, sorted_cols, sorted_colors, npv, map_ylabel_out[out], map_title_out[out],
                         "Scenario: $(scenario_name(scenario))", fig_path("cashflows", out * "_" * scenario * ".jpg")))
        end
    end
    ylim = shared_ylim([stacked_extent(colmatrix(f[1], f[2]); extra = f[4]) for f in figs])
    for f in figs
        plot_cashflow_bars(f...; ylim = ylim)
    end
    first_stage && println("\n ------- Plotting Annual Cashflows by Tech ------ \n")

    println("\n   -- Plotting cumulative cashflows --   \n")
    df_all = concat_frames(parts)
    df_all[!, "Case"] = map_values(df_all.Case, scenario_map())
    d = groupby_agg(df_all, ["Case"], :sum; numeric_only = false, sort = false)
    select!(d, Not("Year"))
    d = d[!, vcat(["Case"], sorted_cols)]
    npv = rowsum(d, sorted_cols)
    d = d[end:-1:1, :]
    plot_cumulative_cashflows(d, sorted_cols, sorted_colors, reverse(npv))
end

"""Annual cash flows per scenario and technology, from the cost_revenue_uplift_by_tech(_<first stage>) workbooks that
post-processing writes (their writer was commented out until Dec 2026, so older outputs lack them and this is skipped)."""
function plot_annual_cashflows_by_tech(first_stage::Bool)
    c = cfg()
    stage_label = first_stage ? " first stage only" : ""
    println("\n ------- Plotting Annual Cashflows by Tech$stage_label------ \n")
    for result in annual_cashflows_by_tech
        out = map_results_out[result]
        for scenario in c.scenarios_list
            println("   -- Gathering $result: scenario=$scenario --")
            scen_dir = joinpath(c.root_dir, scenario)
            fs = first_stage ? get_first_stage(scenario) : nothing
            res_dir = resolve_result_path(scen_dir, result; first_stage = fs)
            res_dir === nothing && continue
            dfin = read_workbook(res_dir; sheet_name = nothing)
            parts = DataFrame[]
            for tech in all_techs_list
                has_sheet(dfin, tech) || continue
                d = copy(get_sheet(dfin, tech))
                d[!, "tech"] = fill(tech_rename[tech], nrow(d))
                push!(parts, d)
            end
            df_all = concat_frames(parts)
            scen_name = scenario_name(scenario)
            df_all[!, "Case"] = fill(scen_name, nrow(df_all))
            rest, new, _ = gas_rows(df_all, "Gas-CT", "Gas-T", ["Case", "year"])
            df_all = concat_frames([rest, new])
            for tech in unique(df_all.tech)
                println("   -- Plotting annual cashflows by tech: scenario=$scenario, tech=$tech --")
                df_plot = df_all[[x == tech for x in df_all.tech], :]
                df_plot = groupby_agg(df_plot, ["Case", "year"], :sum)
                select!(df_plot, Not("period"))
                df_plot = rename_cols(df_plot, Dict("reg_down" => "Reg_Down", "reg_up" => "Reg_Up",
                                                    "sync" => "Synchronous", "primary" => "Primary", "gen" => "Energy",
                                                    "uplift" => "Uplift"))
                df_plot = df_plot[!, vcat(["year", "Case"], all_costs_list,
                                          [r for r in all_revs_list if r in names(df_plot)])]
                df_plot = rename_cols(rename_cols(df_plot, cost_rename), rev_rename)
                df_plot = rename(df_plot, "year" => "Year")
                df_plot, _ = combine_startup_shutdown_columns(df_plot, map_color_npv)
                df_plot, colors = combine_operating_reserves_and_costs(df_plot)
                for n in names(df_plot)
                    n in ("Year", "Case") && continue
                    df_plot[!, n] = [ismissing(x) ? missing : x * (1 / 1e9) for x in df_plot[!, n]]
                end
                select!(df_plot, Not("Case"))
                npv = rowsum(df_plot, [n for n in names(df_plot) if n != "Year"])
                sorted_cols = vcat([n for n in color_names(map_color_cost) if n in names(df_plot)],
                                   ["Operating Costs", "Operating Reserves"],
                                   [n for n in color_names(map_color_rev) if n in names(df_plot)])
                sorted_colors = [lookup_color(colors, n) for n in sorted_cols]
                save_dir = fig_path("cashflows", "by_tech", scen_name)
                mkpath(save_dir)
                plot_cashflow_bars(df_plot, sorted_cols, sorted_colors, npv, map_ylabel_out[out],
                                   "$(map_title_out[out]): $tech", "Scenario: $(scenario_name(scenario))",
                                   joinpath(save_dir, out * "_" * tech * ".jpg"))
            end
        end
    end
end
