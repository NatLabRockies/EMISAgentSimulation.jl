# Port of plot_npv_by_tech, plot_npv_by_investor, plot_npv_by_product (EMISPlotting/viz_utils.py).

"""Matrix of the given columns as Float64 (missing kept)."""
function colmatrix(df, cols)
    M = Matrix{Union{Missing, Float64}}(missing, nrow(df), length(cols))
    for (j, c) in enumerate(cols), i in 1:nrow(df)
        M[i, j] = tofloat(nan2missing(df[i, c]))
    end
    return M
end

"""Read the revenue and (negated) cost workbooks of every scenario: {sheet: revenues merged with costs on Case}."""
function gather_npv(results_list, first_stage, cost_result)
    c = cfg()
    df = Sheets(); df_started = false
    out = ""
    for result in results_list
        out = map_results_out[result]
        df_out = Sheets(); started = false
        for scenario in c.scenarios_list
            println("   -- Gathering $result: scenario=$scenario --")
            scen_dir = joinpath(c.root_dir, scenario)
            fs = first_stage ? get_first_stage(scenario) : nothing
            res_dir = resolve_result_path(scen_dir, result; first_stage = fs)
            res_dir === nothing && continue
            dfin = read_workbook(res_dir; sheet_name = nothing)
            delete_sheet!(dfin, "Description")
            if result == cost_result
                dfin = make_values_negative(dfin)
                for (k, v) in dfin
                    v[!, "Case"] = fill(scenario, nrow(v))
                end
            end
            # `if not df_out` is true for an empty dict
            df_out = isempty(df_out) ? dfin : concat_dicts_of_dfs(df_out, dfin)
        end
        df = isempty(df) ? df_out : merge_dicts_of_dfs(df, df_out, ["Case"])
    end
    return df, out
end

function plot_npv_by_tech(first_stage::Bool)
    c = cfg()
    stage_label = first_stage ? " first stage" : ""
    title_suffix = first_stage ? " First Stage" : ""
    filename_infix = first_stage ? "_first_stage_" : "_"
    for result in npv_by_tech_results_list
        println("\n>>>>> Gathering data for net present value results for: $result$stage_label <<<<<\n")
    end
    df, out = gather_npv(npv_by_tech_results_list, first_stage, "cost_by_tech")

    # collect data for all technologies in a single dataframe; `idx` = the pandas index (row in its merged frame)
    smap = scenario_map()
    parts = DataFrame[]; idx = Int[]
    for tech in all_techs_list
        has_sheet(df, tech) || continue
        d = copy(get_sheet(df, tech))
        d[!, "tech"] = fill(tech_rename[tech], nrow(d))
        push!(parts, d); append!(idx, 0:nrow(d)-1)
    end
    df_all = concat_frames(parts)
    nrow(df_all) > 0 && (df_all[!, "Case"] = replace_values(df_all.Case, smap))

    # sum gas-ct and gas-t into gas-ct, then reset_index() -> 'index' column
    rest, new, mask = gas_rows(df_all, "Gas-CT", "Gas-T", ["Case"])
    df_all = concat_frames([rest, new])
    insertcols!(df_all, 1, "index" => vcat(idx[.!mask], collect(0:nrow(new)-1)))

    # -- plot one technology at a time --
    for tech in all_techs_list
        println("\n   -- Plotting results for technology$stage_label: $tech --   \n")
        tech_name = tech_rename[tech]
        tech_name == "Gas-T" && continue
        df_plot = select(df_all[[x == tech_name for x in df_all.tech], :], Not("tech"))
        if nrow(df_plot) == 0
            println("No data available for $tech_name$stage_label.")
            continue
        end
        df_plot = rename_cols(rename_cols(df_plot, cost_rename), rev_rename)
        npv = rowsum(df_plot, [n for n in names(df_plot) if n != "Case"])
        df_plot, ordered = combine_startup_shutdown_columns(df_plot, map_color_npv)
        if !first_stage
            sorted_cols = [n for n in color_names(map_color_npv) if n in names(df_plot)]
            df_plot = df_plot[!, vcat(["Case"], sorted_cols)]
            plot_colors = [lookup_color(map_color_npv, n) for n in sorted_cols]
        else
            plot_colors = ordered
        end
        series = [n for n in names(df_plot) if n != "Case"]
        if nrow(df_plot) == 0 || isempty(series)
            println("No data available for $tech_name$stage_label.")
            continue
        end
        mf = mpl_figure(; title = map_title_out[out] * title_suffix * ": " * tech_name, ylabel = map_ylabel_out[out],
                        xtick_rotation = 30, tick_fontsize = 8)
        elems, labels = pd_bar!(mf, df_plot.Case, series, colmatrix(df_plot, series); colors = plot_colors,
                                stacked = true, horizontal = true)
        add_legend!(mf, elems, labels; ncol = 5, fontsize = 8)
        dots!(mf, npv, 0:length(npv)-1)
        save_figure(mf, fig_path("npv", out * filename_infix * tech * ".jpg"))
    end

    to_csv(df_all, table_path("df_npv_by_tech.csv"))

    # -- grouped results --
    println("\n   -- Plotting grouped results for all technologies$stage_label --   \n")
    g = DataFrame(Case = df_all.Case, tech = df_all.tech,
                  NPV = rowsum(df_all, [n for n in names(df_all) if !(n in ("Case", "tech"))]))
    g = groupby_agg(g, ["Case", "tech"], :sum; numeric_only = false)
    techs, cases, M = pd_pivot(g, "tech", "Case", "NPV")
    mf = mpl_figure(; suptitle = map_title_out[out] * title_suffix, xlabel = "Technology", ylabel = map_ylabel_out[out],
                    xtick_rotation = 30, tick_fontsize = 8)
    elems, labels = pd_bar!(mf, techs, cases, M)
    add_legend!(mf, elems, labels; position = :right, fontsize = 8, title = "Scenario")
    save_figure(mf, fig_path("npv", out * filename_infix * "grouped" * ".jpg"))

    # -- stacked cumulative cashflows (the Python re-reads df_npv_by_tech.csv and drops 'index') --
    println("\n   -- Plotting cumulative cashflows --   \n")
    d = select(df_all, Not("index"))
    d = groupby_agg(d, ["Case"], :sum; numeric_only = false, sort = false)
    select!(d, Not("tech"))
    d = rename_cols(rename_cols(d, cost_rename), rev_rename)
    for n in numcols(d, ["Case"])
        d[!, n] = [ismissing(x) ? missing : x * (1 / 1e9) for x in d[!, n]]
    end
    npv = rowsum(d, [n for n in names(d) if n != "Case"])
    d, _ = combine_startup_shutdown_columns(d, map_color_npv)
    d, colors = combine_operating_reserves_and_costs(d)
    sorted_cols = vcat([n for n in color_names(map_color_cost) if n in names(d)], ["Operating Costs", "Operating Reserves"],
                       [n for n in color_names(map_color_rev) if n in names(d)])
    d = d[end:-1:1, vcat(["Case"], sorted_cols)]
    npv = reverse(npv)
    plot_cumulative_cashflows(d, sorted_cols, [lookup_color(colors, n) for n in sorted_cols], npv)
end

"""The 'Cumulative Cashflows' stacked horizontal bars with a dot at each row's NPV (npv_cumulative)."""
function plot_cumulative_cashflows(d, sorted_cols, sorted_colors, npv)
    mf = mpl_figure(; title = "Cumulative Cashflows", xlabel = "Cashflows [\$ Billions]", ylabel = "Scenario",
                    xtick_rotation = 30, tick_fontsize = 8)
    elems, labels = pd_bar!(mf, d.Case, sorted_cols, colmatrix(d, sorted_cols); colors = sorted_colors, stacked = true,
                            horizontal = true)
    add_legend!(mf, elems, labels; ncol = 5, fontsize = 8)
    dots!(mf, npv, 0:length(npv)-1)
    save_figure(mf, fig_path("npv", "npv_cumulative.jpg"))
end

function plot_npv_by_investor(first_stage::Bool)
    c = cfg()
    stage_label = first_stage ? " first stage" : ""
    title_suffix = first_stage ? " First Stage" : ""
    filename_infix = first_stage ? "_first_stage_" : "_"
    for result in npv_by_investor_results_list
        println("\n>>>>> Gathering net present value results for: $result <<<<<\n")
    end
    df, out = gather_npv(npv_by_investor_results_list, first_stage, "cost_by_investor")
    smap = scenario_map()

    parts = DataFrame[]
    last_plot = nothing     # df_plot left over from the loop (used by the first-stage combine below)
    for inv in all_investors_list
        has_sheet(df, inv) || continue
        println("\n   -- Plotting results for investor$stage_label: $inv --   \n")
        inv_name = inv_rename[inv]
        df_plot = copy(get_sheet(df, inv))
        if nrow(df_plot) == 0
            println("No data available for $inv_name$stage_label.")
            continue
        end
        df_plot[!, "Case"] = replace_values(df_plot.Case, smap)
        df_plot = rename_cols(rename_cols(df_plot, cost_rename), rev_rename)
        npv = rowsum(df_plot, [n for n in names(df_plot) if n != "Case"])
        df_plot, ordered = combine_startup_shutdown_columns(df_plot, map_color_npv)
        series = [n for n in names(df_plot) if n != "Case"]
        mf = mpl_figure(; suptitle = map_title_out[out] * title_suffix * ": " * inv_name, xlabel = map_ylabel_out[out],
                        xtick_rotation = 30, tick_fontsize = 8)
        elems, labels = pd_bar!(mf, df_plot.Case, series, colmatrix(df_plot, series); colors = ordered,
                                stacked = true, horizontal = true)
        add_legend!(mf, elems, labels; ncol = 4, fontsize = 8)
        dots!(mf, npv, 0:length(npv)-1)
        save_figure(mf, fig_path("npv", out * filename_infix * inv * ".jpg"))
        df_plot[!, "inv"] = fill(inv_name, nrow(df_plot))
        push!(parts, df_plot)
        last_plot = df_plot
    end
    df_all = concat_frames(parts)
    # written with the Case index as first column
    to_csv(select(df_all, Not("Case")), table_path("df_npv_by_investor.csv"); index = df_all.Case,
           index_label = "Case")

    println("\n   -- Plotting grouped results for all investors$stage_label --   \n")
    df_all_original = copy(df_all)
    g = DataFrame(Case = df_all.Case, inv = df_all.inv,
                  NPV = rowsum(df_all, [n for n in names(df_all) if !(n in ("Case", "inv"))]))
    g = groupby_agg(g, ["Case", "inv"], :sum; numeric_only = false)
    invs, cases, M = pd_pivot(g, "inv", "Case", "NPV")
    mf = mpl_figure(; suptitle = map_title_out[out] * title_suffix, xlabel = "Investor", ylabel = map_ylabel_out[out],
                    xtick_rotation = 60, tick_fontsize = 8)
    elems, labels = pd_bar!(mf, invs, cases, M)
    add_legend!(mf, elems, labels; position = :right, fontsize = 8, title = "Scenario")
    save_figure(mf, fig_path("npv", out * filename_infix * "grouped" * ".jpg"))

    # ----------- stacked grouped plot for all investors --------
    out = "npv_by_investor_grouped_stacked"
    all_costs_and_rev = vcat(sorted_name_cost, rev_rename_names)
    cash_cols = [n for n in all_costs_and_rev if n in names(df_all_original) && !(n in ("inv", "Case"))]
    d = df_all_original[!, vcat(["Case", "inv"], cash_cols)]
    for n in cash_cols
        d[!, n] = [ismissing(x) ? missing : x / 1e9 for x in d[!, n]]
    end
    # first stage: the Python sums from the loop's leftover df_plot (Case is its index, so not a column)
    src = first_stage ? select(last_plot, Not("Case")) : nothing
    d, colors = combine_operating_reserves_and_costs(d; source = src)
    all_cash = [n for n in names(d) if !(n in ("inv", "Case"))]
    plot_npv_grouped_stacked(d, all_cash, colors, out)
end

function plot_npv_grouped_stacked(d, all_cash, colors, out)
    c = cfg()
    bar_width = 0.3; bar_spacing = 0.2; group_spacing = 0.8
    cases = unique(d.Case); investors = unique(d.inv)
    pivot_inv = sort(unique(d.inv))                         # df_pivot index (sorted)
    ninv = length(investors)
    x_pos = [(i - 1) * (length(cases) * (bar_width + bar_spacing) + group_spacing) for i in 1:ninv]
    rs = rowsum(d, all_cash)
    max_sum = isempty(rs) ? NaN : Float64(maximum(rs))
    # df_pivot[(col, case)]: one value per sorted investor (NaN where the pair is absent)
    function pv(col, case)
        map(pivot_inv) do iv
            r = findfirst(k -> d.inv[k] == iv && d.Case[k] == case, 1:nrow(d))
            v = r === nothing ? missing : d[r, col]
            ismissing(v) ? NaN : Float64(v)
        end
    end
    fig = Figure(size = (72 * 6.4, 72 * 4.8), fontsize = 10)
    ax = Axis(fig[1, 1]; xlabel = "Investor", ylabel = map_ylabel_out[out], title = map_title_out[out],
              titlesize = 12, titlefont = :regular, xlabelsize = 10, ylabelsize = 10, xgridvisible = false,
              ygridvisible = false, xticklabelsize = 8)
    p_labels = String[]; n_labels = String[]
    handles = Dict{String, Any}()
    n_bottoms = zeros(ninv)
    for (i, case) in enumerate(cases)
        p_bottoms = zeros(ninv); n_bottoms = zeros(ninv)
        position = [p + (i - 1) * (bar_width + bar_spacing) for p in x_pos]
        for col in all_cash
            hz = pv(col, case)
            p_h = [h > 0 ? h : 0.0 for h in hz]           # NaN > 0 and NaN < 0 are false -> 0
            n_h = [h < 0 ? h : 0.0 for h in hz]
            i == 1 && ((sum(hz) >= 0) ? push!(p_labels, col) : push!(n_labels, col))
            colr = mplcolor(lookup_color(colors, col))
            barplot!(ax, position, p_bottoms .+ p_h; fillto = p_bottoms, width = bar_width, gap = 0, color = colr)
            i == 1 && (handles[col] = PolyElement(color = colr))
            p_bottoms = p_bottoms .+ p_h
            barplot!(ax, position, n_bottoms .+ n_h; fillto = n_bottoms, width = bar_width, gap = 0, color = colr)
            n_bottoms = n_bottoms .+ n_h
        end
    end
    lo = minimum(n_bottoms; init = 0.0) * 1.2; hi = max_sum * 1.2
    (isfinite(lo) && isfinite(hi) && hi > lo) && ylims!(ax, lo, hi)
    # Case names under each bar (the Python writes them at y = -0.2 in axes coordinates) are this axis' tick labels;
    # the investor tick labels go on a zero-height axis below, linked in x (Makie clips text to the axis).
    case_ticks = Float64[]; case_labels = String[]
    for (j, case) in enumerate(cases), (i, investor) in enumerate(investors)
        leftmost = x_pos[i] + (j - 1) * (bar_width + bar_spacing)
        push!(case_ticks, leftmost); push!(case_labels, string(case))
        rows = [k for k in 1:nrow(d) if d.Case[k] == case && d.inv[k] == investor]
        bar_sum = pdsum(Any[pdsum(Any[d[k, col] for k in rows]) for col in all_cash])
        scatter!(ax, [leftmost], [Float64(bar_sum)]; color = :black, markersize = sqrt(40))
        hlines!(ax, [0.0]; color = :black, linewidth = 0.5)
    end
    ax.xticks = (case_ticks, case_labels)
    ax.xticklabelrotation = deg2rad(45); ax.xticklabelsize = 7; ax.xticklabelalign = (:right, :center)
    ax.xlabelvisible = false
    # xticks use the leftover loop variable i (= last investor) as the case offset, as the Python does
    ax_inv = Axis(fig[2, 1]; height = 0, xlabel = "Investor", xlabelsize = 10, xticklabelsize = 8,
                  xticks = ([p + (ninv - 1) * (bar_width + bar_spacing) for p in x_pos], string.(pivot_inv)),
                  xgridvisible = false, ygridvisible = false)
    hidespines!(ax_inv); hideydecorations!(ax_inv)
    linkxaxes!(ax, ax_inv)
    sorted_labels = vcat(reverse(n_labels), p_labels)
    println(p_labels)
    labs = reverse(sorted_labels)
    isempty(labs) || Legend(fig[1, 2], [handles[l] for l in labs], labs, "Cashflow Type"; labelsize = 8, titlesize = 8)
    save_figure(fig, fig_path("npv", out * ".jpg"))
end

function plot_npv_by_product(first_stage::Bool)
    c = cfg()
    stage_label = first_stage ? " first stage" : ""
    filename_suffix = first_stage ? "_first_stage" : ""
    df = DataFrame(); index = Int[]
    result = ""
    for r in rrp_results_list
        result = r
        println("\n>>>>> Plotting Realized Revenues$stage_label results for: $result <<<<<\n")
        df = DataFrame(); index = Int[]
        for scenario in c.scenarios_list
            println("   -- Gathering $result: scenario=$scenario --")
            scen_dir = joinpath(c.root_dir, scenario)
            if first_stage
                res_dir = resolve_result_path(scen_dir, result; first_stage = get_first_stage(scenario))
                res_dir === nothing && continue
            else
                res_dir = resolve_result_path(scen_dir, result)
                if res_dir === nothing
                    println("File not found: $(joinpath(scen_dir, result * ".xlsx"))")
                    continue
                end
            end
            dfin = promote_header(get_category_sheet(read_workbook(res_dir; sheet_name = nothing, header = nothing)))
            if nrow(df) == 0 || ncol(df) == 0
                df = dfin; index = collect(1:nrow(dfin))           # df[1:] keeps index 1..
            else
                df = concat_frames([df, dfin]); index = collect(0:nrow(df)-1)
            end
        end
    end
    if nrow(df) == 0 || ncol(df) == 0
        println("No data available for $result$stage_label.")
        return
    end
    df[!, "Case"] = replace_values(df.Case, scenario_map())
    df = rename_cols(df, rev_rename)
    sort_revs = vcat([n for n in names(df) if !(n in all_revs_list)], [n for n in all_revs_list if n in names(df)])
    df = df[!, sort_revs]
    to_csv(df, table_path("df_realized_revenues_by_product.csv"); index = index)

    df = keep_nonzero(df)
    plot_colors = [lookup_color(map_color_rev, n) for n in names(df) if n in color_names(map_color_rev)]
    series = [n for n in names(df) if n != "Case"]
    mf = mpl_figure(; suptitle = map_title_out[result], xlabel = map_ylabel_out[result], ylabel = "Scenario",
                    xtick_rotation = 80, tick_fontsize = 8)
    elems, labels = pd_bar!(mf, df.Case, series, colmatrix(df, series); colors = plot_colors, stacked = true,
                            horizontal = true)
    add_legend!(mf, elems, labels; ncol = 5, fontsize = 8)
    save_figure(mf, fig_path("npv", result * filename_suffix * ".jpg"))
end
