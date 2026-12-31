# Port of plot_capacity, plot_capacity_price, plot_capacity_price_by_year (EMISPlotting/viz_utils.py).

"""df_t.join(dfin): the Year column 1..num_years next to the first num_years rows of `cols` (missing past the end)."""
function join_years(cols::Vector{Pair{String, Vector}})
    ny = cfg().num_years
    out = DataFrame(Year = collect(1:ny))
    for (name, v) in cols
        out[!, name] = Union{Missing, eltype(v)}[i <= length(v) ? v[i] : missing for i in 1:ny]
        all(!ismissing, out[!, name]) && (out[!, name] = disallowmissing(out[!, name]))
    end
    return out
end

"""dfin.melt(id_vars=id_vars, var_name=var_name, value_name=value_name): column by column."""
function melt(df::DataFrame, id_vars::Vector{String}, var_name::String, value_name::String)
    vals = [n for n in names(df) if !(n in id_vars)]
    nr = nrow(df)
    out = DataFrame()
    for id in id_vars
        out[!, id] = repeat(df[!, id], length(vals))
    end
    out[!, var_name] = Any[v for v in vals for _ in 1:nr]
    out[!, value_name] = isempty(vals) ? Float64[] : promote_vcat([df[!, v] for v in vals])
    return out
end

function plot_capacity()
    c = cfg()
    for result in cap_results_list
        println("\n>>>>> Plotting capacity results for: $result <<<<<\n")
        df = DataFrame()
        index = Int[]          # pandas index of df (written by to_csv)
        for scenario in c.scenarios_list
            println("   -- Gathering $result: scenario=$scenario --")
            scen_dir = joinpath(c.root_dir, scenario)
            cols = Pair{String, Vector}[]
            for tech in all_techs_csv_list
                lower = joinpath(scen_dir, result * "_" * tech * ".csv")
                tech_dir = isfile(lower) ? lower : joinpath(scen_dir, result * "_" * uppercase(tech) * ".csv")
                isfile(tech_dir) || continue
                df_tech = read_csv(tech_dir)
                ncol(df_tech) == 1 || error("$tech_dir: expected one column")
                v = df_tech[!, 1]
                # dfin.join(df_tech) aligns on the index of the first file read
                if !isempty(cols)
                    n1 = length(cols[1].second)
                    v = Union{Missing, eltype(v)}[i <= length(v) ? v[i] : missing for i in 1:n1]
                end
                push!(cols, tech_csv_to_tech[tech] => collect(v))
            end
            dfin = melt(join_years(cols), ["Year"], "tech", scenario)
            if nrow(df) == 0 && ncol(df) == 0
                df = dfin; index = collect(0:nrow(df)-1)
            else
                df = pd_merge(df, dfin, ["Year", "tech"]; how = :inner); index = collect(0:nrow(df)-1)
            end
        end
        # rename technologies w/ custom names; Gas-T rows dropped (the Gas-CT 'sum' assigns Gas-CT rows to themselves)
        df[!, "tech"] = replace_values(df.tech, tech_rename)
        keep = [x !== "Gas-T" && !(x isa AbstractString && x == "Gas-T") for x in df.tech]
        df = df[keep, :]; index = index[keep]
        df = rename_cols(df, scenario_map())
        to_csv(df, table_path("df_cap_$result.csv"); index = index)
        fillna0!(df)

        # -- yearly stacked plots --
        println("\n   -- Plotting stacked capacity results for each scenario through  $(maximum(parse.(Int, c.all_years_list))) --   \n")
        df_all = melt(df, ["Year", "tech"], "Case", "cap_mwh")
        per_scen = [(scenario_name(s), df_all[[x == scenario_name(s) for x in df_all.Case], :]) for s in c.scenarios_list]
        filter!(p -> nrow(p[2]) > 0, per_scen)
        ylim = shared_ylim([stacked_extent_by_tech(d, "Year", "cap_mwh") for (_, d) in per_scen])
        for (scen_name, df_plot) in per_scen
            println("   -- Plotting stacked capacity: scenario=$scen_name --")
            save_stacked_bar_by_tech(df_plot, "Year", "cap_mwh", nothing, sorted_name_tech, true, "Year",
                                     map_ylabel_out[result], map_title_out[result], "Scenario: " * scen_name,
                                     fig_path("capacity", result * "_stacked_" * scen_name * ".jpg");
                                     legend_ncol = 6, color_lookup = true, ylim = ylim)
        end

        # -- plots for individual years --
        df_plot = df
        if GSw_year == 1
            df_plot = groupby_agg(df_plot, ["tech"], :sum; numeric_only = false)
            df_plot[!, "Year"] = fill("All", nrow(df_plot))
            title_year = "Years (1-$(maximum(parse.(Int, c.all_years_list))))"
        else
            df_plot = df_plot[df_plot.Year .== GSw_year, :]
            title_year = " in Year $GSw_year"
        end
        println("\n   -- Plotting stacked capacity results for all scenarios and year:  $GSw_year  --   \n")
        nrow(df_plot) == 0 && continue
        df_plot = select(df_plot, Not("Year"))
        save_horizontal_stacked_bar_by_tech(df_plot, sorted_name_tech, color_values(map_color_tech),
                                            map_ylabel_out[result], map_title_out[result] * " " * title_year,
                                            fig_path("capacity", result * "_" * string(GSw_year) * ".jpg"))

        # -- total capacity difference relative to the 'Base' scenario --
        if result == "total_cap_by_year"
            plot_capacity_difference(df_all, result)
        end
    end
end

"""Capacity by technology and year of each run minus the reference run, the first run of the cases CSV (the same
reference as the ORDC figures). One figure per run: <result>_difference_<run>_vs_<reference>."""
function plot_capacity_difference(df_all::DataFrame, result)
    c = cfg()
    cases = [scenario_name(s) for s in c.scenarios_list]
    if length(cases) < 2
        println("   Capacity difference: needs two or more runs, skipped.")
        return
    end
    ref = cases[1]
    base = select(df_all[df_all.Case .== ref, :], "Year", "tech", "cap_mwh" => "cap_ref")
    for case in cases[2:end]
        d = innerjoin(df_all[df_all.Case .== case, :], base; on = ["Year", "tech"])
        if nrow(d) == 0
            println("   Capacity difference: $case and $ref share no year and technology, skipped.")
            continue
        end
        d.cap_diff = Float64.(coalesce.(d.cap_mwh, 0)) .- Float64.(coalesce.(d.cap_ref, 0))
        w = sort!(unstack(d, "Year", "tech", "cap_diff"), "Year")
        techs = [t for t in sorted_name_tech if t in names(w)]       # stack order and colors of the other capacity plots
        other = setdiff(names(w), vcat(["Year"], techs))
        isempty(other) || println("   Capacity difference: no color for $(join(other, ", ")), left out.")
        M = Matrix{Float64}(coalesce.(w[!, techs], 0.0))
        println("   -- Plotting capacity difference: $case - $ref --")
        mf = mpl_figure(; figsize = (12, 7), title = "$(map_title_out[result]) Difference: $case - $ref",
                        title_fontsize = 14, xlabel = "Year", ylabel = map_ylabel_out[result], label_fontsize = 12)
        elems, labels = pd_bar!(mf, w.Year, techs, M; colors = [lookup_color(map_color_tech, t) for t in techs],
                                stacked = true)
        hline0!(mf)
        add_legend!(mf, elems, labels; ncol = 6, fontsize = 10)
        save_figure(mf, fig_path("capacity", "$(result)_difference_$(case)_vs_$(ref).jpg"))
    end
end

"""plot_capacity_price_by_year: capacity market price by year for one scenario (GSw_cap_price; untested here: the
test runs have no capacity market)."""
function plot_capacity_price_by_year(scen_dir, scenario)
    c = cfg()
    d = read_workbook(joinpath(scen_dir, "capacity_price.xlsx"); sheet_name = "capacity_price", header = nothing)
    years = [Int(x) for x in d[!, 1]]
    price = [Float64(x) for x in d[!, 2]]
    mf = mpl_figure(; figsize = (10, 6), suptitle = "Scenario: $(scenario_name(scenario))", suptitle_fontsize = 14,
                    title = "Capacity Market Prices by Year", title_fontsize = 12, xlabel = "Year",
                    ylabel = "Price (\$/MW)")
    lines!(mf.ax, years, price; color = :blue)
    scatter!(mf.ax, years, price; color = :blue, markersize = 6)
    save_figure(mf, fig_path("capacity", "capacity_price_by_year_$scenario.png"))
end

function plot_capacity_price()
    c = cfg()
    for scenario in c.scenarios_list
        println("\n   -- Plotting capacity price for scenario: $scenario --   \n")
        plot_capacity_price_by_year(joinpath(c.root_dir, scenario), scenario)
    end
end
