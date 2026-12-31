# Port of the generic helpers in EMISPlotting/viz_utils.py.

"""concat_dicts_of_dfs: for keys of dict1 also in dict2, pd.concat([dict1[k], dict2[k]]). `idx` carries the pandas
index of each frame (concat keeps it)."""
function concat_dicts_of_dfs(d1::Sheets, d2::Sheets)
    out = Sheets()
    for (k, v) in d1
        has_sheet(d2, k) && push!(out, k => concat_frames([v, get_sheet(d2, k)]))
    end
    return out
end

"""merge_dicts_of_dfs: for keys of dict1 also in dict2, pd.merge(dict1[k], dict2[k], on=on) (inner)."""
function merge_dicts_of_dfs(d1::Sheets, d2::Sheets, on::Vector{String})
    out = Sheets()
    for (k, v) in d1
        has_sheet(d2, k) && push!(out, k => pd_merge(v, get_sheet(d2, k), on; how = :inner))
    end
    return out
end

"""negate_dataframe_values / make_values_negative: numeric columns * -1."""
function negate_dataframe_values!(df::DataFrame)
    for n in numcols(df)
        df[!, n] = [ismissing(x) ? missing : -x for x in df[!, n]]
    end
    return df
end
make_values_negative(d::Sheets) = Sheets([k => negate_dataframe_values!(v) for (k, v) in d])

"""Insert column `name` at 0-based position `pos` (DataFrame.insert)."""
function insert_col!(df::DataFrame, pos::Int, name::String, v)
    (0 <= pos <= ncol(df)) || throw(BoundsError("insert: loc $pos for $(ncol(df)) columns"))
    insertcols!(df, pos + 1, name => v)
end

addv(a, b) = (ismissing(a) || ismissing(b)) ? missing : a + b

"""combine_startup_shutdown_columns: 'Start Up + Shut Down' replaces the two columns (at the Start Up position), then
only the columns with a value != 0 are kept; returns (df, colors of the kept columns found in map_color_df)."""
function combine_startup_shutdown_columns(df::DataFrame, map_color_df::Vector{Pair{String, String}})
    su = cost_rename["start_up"]; sd = cost_rename["shut_down"]
    df = copy(df)
    pos = findfirst(==(su), names(df)) - 1
    insert_col!(df, pos, "Start Up + Shut Down", [addv(a, b) for (a, b) in zip(df[!, su], df[!, sd])])
    select!(df, Not([su, sd]))
    df = keep_nonzero(df)
    present = Set(n for n in names(df) if n != "Case")
    plotnames = Set(n for n in color_names(map_color_df) if n in present)
    ordered = [lookup_color(map_color_df, c) for c in names(df) if c in plotnames]
    return df, ordered
end

const ALL_OPERATING_RESERVES_LIST = ["Regulation Down", "Flexibility Down", "Primary", "Flexibility Up", "Synchronous",
                                     "Regulation Up"]
const ALL_OPERATING_COSTS_LIST = ["O&M", "Fuel", "Carbon", "Start Up + Shut Down", "Lost Load", "Insufficient Reserve"]

"""combine_operating_reserves_and_costs: 'Operating Reserves' / 'Operating Costs' replace the individual reserve /
cost columns (fillna(0) first). `source` = a different frame to sum from: the Python then aligns the sums on the
index; the one caller that passes one (npv_by_investor first stage) passes a Case-indexed frame into a 0..n-1
indexed one, so every value is NaN, reproduced here by `source_misaligned=true`."""
function combine_operating_reserves_and_costs(df::DataFrame; source::Union{Nothing, DataFrame} = nothing)
    df = copy(df)
    src = source === nothing ? df : source
    reserves = [c for c in ALL_OPERATING_RESERVES_LIST if c in names(df)]
    costs = [c for c in ALL_OPERATING_COSTS_LIST if c in names(df)]
    fillna0!(df)
    for (cols, name) in ((reserves, "Operating Reserves"), (costs, "Operating Costs"))
        if !isempty(cols)
            s = source === nothing ? df : src
            pos = findfirst(==(cols[1]), names(s))
            pos === nothing && throw(KeyError(cols[1]))
            vals = source === nothing ? rowsum(df, cols) : fill(missing, nrow(df))
            insert_col!(df, pos - 1, name, vals)
            select!(df, Not(cols))
        else
            df[!, name] = fill(0, nrow(df))
        end
    end
    colors = vcat(map_color_npv, ["Operating Costs" => "#77bfa3", "Operating Reserves" => "#9a031e"])
    return df, colors
end

"""sort_tech_columns: columns[:-len(sorted_techs)] + sorted_techs, kept if present, then leftovers (Python slicing)."""
function sort_tech_columns(columns, sorted_techs)
    columns = collect(columns)
    sort_order = vcat(py_head_neg(columns, length(sorted_techs)), sorted_techs)
    return vcat([x for x in sort_order if x in columns], [x for x in columns if !(x in sort_order)])
end

resolve_tech_colors(techs) = [lookup_color(map_color_tech, t) for t in techs]

"""(lowest negative stack, highest positive stack) over the rows of M, as pd_bar! stacks them (NaN/missing = 0);
`extra` values (e.g. net cash-flow dots) widen the range too."""
function stacked_extent(M; extra = Float64[])
    lo, hi = 0.0, 0.0
    for i in 1:size(M, 1)
        y = [zero_nan(M[i, j]) for j in 1:size(M, 2)]
        lo = min(lo, sum(min.(y, 0.0); init = 0.0)); hi = max(hi, sum(max.(y, 0.0); init = 0.0))
    end
    for v in extra
        (ismissing(v) || isnan(v)) && continue
        lo = min(lo, v); hi = max(hi, v)
    end
    return lo, hi
end

"""Common y limits from per-figure (lo, hi) extents: the union, padded 5% (matplotlib's default margin) on the
sides that are not zero. nothing when axes are not shared (cfg().share_axes = false) or there is nothing to share."""
function shared_ylim(extents)
    (cfg().share_axes && !isempty(extents)) || return nothing
    lo = minimum(first.(extents)); hi = maximum(last.(extents))
    hi > lo || return nothing
    pad = 0.05 * (hi - lo)
    return (lo < 0 ? lo - pad : lo, hi > 0 ? hi + pad : hi)
end

"""stacked_extent of the figure save_stacked_bar_by_tech would draw from df."""
stacked_extent_by_tech(df, index_col, value_col) = stacked_extent(pd_pivot(df, index_col, "tech", value_col)[3])

"""save_stacked_bar_by_tech: pivot long data (tech, value_col) by index_col into a stacked bar chart."""
function save_stacked_bar_by_tech(df, index_col, value_col, colors, sorted_techs, sort_techs, xlabel, ylabel,
                                  suptitle, title, save_path; legend_ncol = 3, legend_fontsize = 8,
                                  color_lookup = false, ylim = nothing)
    idx, techs, M = pd_pivot(df, index_col, "tech", value_col)
    cols = vcat([index_col], techs)                       # pivot(...).reset_index()
    if sort_techs
        order = sort_tech_columns(cols, sorted_techs)
        cols = order
    end
    series = [c for c in cols if c != index_col]          # set_index(index_col)
    jm = Dict(t => j for (j, t) in enumerate(techs))
    Ms = isempty(series) ? Matrix{Union{Missing, Float64}}(missing, length(idx), 0) : M[:, [jm[s] for s in series]]
    plot_colors = color_lookup ? resolve_tech_colors(series) : colors
    mf = mpl_figure(; suptitle = suptitle, title = title, title_fontsize = 10, xlabel = xlabel, ylabel = ylabel,
                    xtick_rotation = 80, tick_fontsize = 8)
    elems, labels = pd_bar!(mf, idx, series, Ms; colors = plot_colors, stacked = true)
    ylim === nothing || ylims!(mf.ax, ylim...)
    add_legend!(mf, elems, labels; ncol = legend_ncol, fontsize = legend_fontsize)
    save_figure(mf, save_path)
end

"""save_horizontal_stacked_bar_by_tech: transpose a wide frame (first column = tech names, one column per case)
into a horizontal stacked bar chart, techs in sorted_techs order; colors are used positionally (as the Python)."""
function save_horizontal_stacked_bar_by_tech(df, sorted_techs, colors, ylabel, suptitle, save_path; legend_ncol = 6,
                                             legend_fontsize = 8)
    techs = [string(x) for x in df[!, 1]]                 # df.T; columns = row 0
    cases = names(df)[2:end]
    order = sort_tech_columns(techs, sorted_techs)
    M = Matrix{Union{Missing, Float64}}(missing, length(cases), length(order))
    for (j, t) in enumerate(order)
        r = findfirst(==(t), techs)
        for (i, c) in enumerate(cases)
            M[i, j] = tofloat(df[r, c])
        end
    end
    mf = mpl_figure(; suptitle = suptitle, xlabel = ylabel, ylabel = "Scenario", xtick_rotation = 30, tick_fontsize = 8)
    elems, labels = pd_bar!(mf, cases, order, M; colors = colors, stacked = true, horizontal = true)
    add_legend!(mf, elems, labels; ncol = legend_ncol, fontsize = legend_fontsize)
    save_figure(mf, save_path)
end

"""check_subset: stop if subset_list has entries that are not in superset_list."""
function check_subset(subset_list, subset_name, superset_list, superset_name)
    if !issubset(Set(subset_list), Set(superset_list))
        println("\n !!! FLAG: There are entries in '$subset_name' that are not in '$superset_name'. Script exits without running !!!")
        exit(0)
    end
end

"""log_stage: banner for a top-level stage that runs or is skipped (switch off)."""
function log_stage(stage_name, enabled)
    status = enabled ? "RUNNING" : "SKIPPED"
    println("\n", "="^70, "\n[$status] $stage_name\n", "="^70)
end
