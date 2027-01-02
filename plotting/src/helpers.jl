# Generic helpers (ported from EMISPlotting/viz_utils.py), and the few table operations DataFrames.jl has no
# one-call form for. Everything else uses DataFrames directly: vcat(...; cols = :union), innerjoin/leftjoin(...;
# order = :left), stack, unstack, rename.

tofloat(x) = ismissing(x) ? missing : Float64(x)
nan2missing(x) = (x isa AbstractFloat && isnan(x)) ? missing : x
is_numeric_col(v::AbstractVector) = (T = nonmissingtype(eltype(v)); T <: Real && T !== Bool)
numeric_names(df, exclude = String[]) = [n for n in names(df) if !(n in exclude) && is_numeric_col(df[!, n])]

"""Sum ignoring missing values; 0 when there is none."""
sum_skip(v) = (s = collect(skipmissing(v)); isempty(s) ? 0 : sum(s))
"""Mean ignoring missing values; missing when there is none."""
mean_skip(v) = (s = collect(skipmissing(v)); isempty(s) ? missing : sum(Float64, s) / length(s))
"""Sum of the given columns in each row, ignoring missing values."""
row_sums(df, cols) = [sum_skip(df[r, c] for c in cols) for r in 1:nrow(df)]

"""One row per group of `keys` (rows with a missing key dropped; sorted by the keys unless sort = false), with `f`
applied to every numeric column that is not a key. Columns: the keys, then those columns in frame order."""
function combine_numeric(df::AbstractDataFrame, keys::Vector{String}, f; sort = true)
    vals = numeric_names(df, keys)
    nrow(df) == 0 && return DataFrame([[k => similar(df[!, k], 0) for k in keys]; [c => Float64[] for c in vals]])
    gd = groupby(dropmissing(df[!, vcat(keys, vals)], keys; view = true), keys; sort = sort)
    return combine(gd, [c => f => c for c in vals]...)
end
sum_by(df, keys; sort = true) = combine_numeric(df, keys, sum_skip; sort = sort)
mean_by(df, keys; sort = true) = combine_numeric(df, keys, mean_skip; sort = sort)

"""Replace missing values with 0 in every column (0.0 in floating-point columns)."""
function fill_missing0!(df::DataFrame)
    for n in names(df)
        v = df[!, n]
        any(ismissing, v) || continue
        T = nonmissingtype(eltype(v))
        df[!, n] = T <: Real ? coalesce.(v, zero(T)) : coalesce.(v, 0)
    end
    return df
end

"""Keep the columns that have at least one value != 0 (missing counts as != 0)."""
keep_nonzero_columns(df) = select(df, [n for n in names(df) if any(x -> ismissing(x) || x isa AbstractString || x != 0, df[!, n])])

"""Wide form of long data: (sorted `index` values, sorted `columns` labels, Float64 matrix of `values` with missing
where there is no row). Rows with a missing index or column value are left out; duplicate pairs are an error."""
function pivot_sorted(df::AbstractDataFrame, index::String, columns::String, values::String)
    d = dropmissing(df[!, [index, columns, values]], [index, columns])
    nrow(d) == 0 && return eltype(d[!, index])[], String[], Matrix{Union{Missing, Float64}}(undef, 0, 0)
    w = sort!(unstack(d, index, columns, values), index)
    cols = sort(setdiff(names(w), [index]))
    M = Matrix{Union{Missing, Float64}}(missing, nrow(w), length(cols))
    for (j, c) in enumerate(cols), i in 1:nrow(w)
        M[i, j] = tofloat(w[i, c])
    end
    return w[!, index], cols, M
end

"""Gas-CT and Gas-T rows summed into one Gas-CT row per group of `keys` (the Python's 'sum gas-ct and gas-t into
gas-ct'): returns (the other rows, the summed rows, the mask of the Gas rows). Non-numeric columns other than the
keys are left out of the summed rows."""
function sum_gas_ct_rows(df::DataFrame, ct, t, keys::Vector{String}; tech = "tech")
    mask = [!ismissing(x) && (x == ct || x == t) for x in df[!, tech]]
    new = sum_by(df[mask, :], keys)
    new[!, tech] = fill(ct, nrow(new))
    return df[.!mask, :], new, mask
end

"""Cost columns renamed with cost_rename, then revenue columns with rev_rename."""
rename_costs_revenues(df) = rename(n -> (m = get(cost_rename, n, n); get(rev_rename, m, m)), df)

"""concat_dicts_of_dfs: for keys of dict1 also in dict2, the two tables one after the other."""
function concat_dicts_of_dfs(d1::Sheets, d2::Sheets)
    out = Sheets()
    for (k, v) in d1
        has_sheet(d2, k) && push!(out, k => vcat(v, get_sheet(d2, k); cols = :union))
    end
    return out
end

"""merge_dicts_of_dfs: for keys of dict1 also in dict2, the inner join of the two tables on `on` (left row order)."""
function merge_dicts_of_dfs(d1::Sheets, d2::Sheets, on::Vector{String})
    out = Sheets()
    for (k, v) in d1
        has_sheet(d2, k) && push!(out, k => innerjoin(v, get_sheet(d2, k); on = on, matchmissing = :equal,
                                                      order = :left))
    end
    return out
end

"""negate_dataframe_values / make_values_negative: numeric columns * -1."""
function negate_dataframe_values!(df::DataFrame)
    for n in numeric_names(df)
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
    df = keep_nonzero_columns(df)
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
    fill_missing0!(df)
    for (cols, name) in ((reserves, "Operating Reserves"), (costs, "Operating Costs"))
        if !isempty(cols)
            s = source === nothing ? df : src
            pos = findfirst(==(cols[1]), names(s))
            pos === nothing && throw(KeyError(cols[1]))
            vals = source === nothing ? row_sums(df, cols) : fill(missing, nrow(df))
            insert_col!(df, pos - 1, name, vals)
            select!(df, Not(cols))
        else
            df[!, name] = fill(0, nrow(df))
        end
    end
    colors = vcat(map_color_npv, ["Operating Costs" => "#77bfa3", "Operating Reserves" => "#9a031e"])
    return df, colors
end

"""sort_tech_columns: all but the last length(sorted_techs) columns, then sorted_techs, each kept if present, then
the leftovers (the Python's columns[:-len(sorted_techs)] + sorted_techs)."""
function sort_tech_columns(columns, sorted_techs)
    columns = collect(columns)
    sort_order = vcat(columns[1:max(length(columns) - length(sorted_techs), 0)], sorted_techs)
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
stacked_extent_by_tech(df, index_col, value_col) = stacked_extent(pivot_sorted(df, index_col, "tech", value_col)[3])

"""save_stacked_bar_by_tech: pivot long data (tech, value_col) by index_col into a stacked bar chart."""
function save_stacked_bar_by_tech(df, index_col, value_col, colors, sorted_techs, sort_techs, xlabel, ylabel,
                                  suptitle, title, save_path; legend_ncol = 3, legend_fontsize = 8,
                                  color_lookup = false, ylim = nothing)
    idx, techs, M = pivot_sorted(df, index_col, "tech", value_col)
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
