# pandas operations the Python plotting relies on, with pandas' semantics where the output depends on them
# (column order of concat/merge/groupby, NaN skipping in sums, sorted group keys, pivot column order).

isnum(v::AbstractVector) = (T = nonmissingtype(eltype(v)); T <: Real && T !== Bool) ||
                           (eltype(v) === Any && !isempty(v) && all(x -> ismissing(x) || (x isa Real && !(x isa Bool)), v) &&
                            any(x -> !ismissing(x), v))
numcols(df, exclude = String[]) = [n for n in names(df) if !(n in exclude) && isnum(df[!, n])]

# pandas Series.sum (skipna; all-NaN -> 0) and mean (skipna; all-NaN -> NaN)
function pdsum(v)
    s = collect(skipmissing(v))
    isempty(s) && return 0
    return all(x -> x isa Integer, s) ? sum(Int, s) : sum(Float64, s)
end
function pdmean(v)
    s = collect(skipmissing(v))
    isempty(s) && return missing      # pandas NaN (written as an empty cell)
    return sum(Float64, s) / length(s)
end
# pandas sum of an object column (numeric_only=False): strings concatenate, numbers add
function pdsum_object(v)
    s = collect(skipmissing(v))
    isempty(s) && return 0
    all(x -> x isa AbstractString, s) && return join(s)
    return pdsum(s)
end

tofloat(x) = ismissing(x) ? missing : Float64(x)
asfloat(v) = Union{Missing, Float64}[tofloat(x) for x in v]
nan2missing(x) = (x isa AbstractFloat && isnan(x)) ? missing : x

"""df.groupby(keys, as_index=False).<agg>(numeric_only=...): rows sorted by the keys (sort=True), rows with a
missing key dropped (dropna=True), columns = keys then the aggregated columns in frame order. numeric_only=false
also aggregates object columns (strings concatenate, as pandas sum does)."""
function groupby_agg(df::AbstractDataFrame, keys::Vector{String}, agg::Symbol; numeric_only = true, sort = true)
    valcols = numeric_only ? numcols(df, keys) : [n for n in names(df) if !(n in keys)]
    f = agg === :sum ? pdsum : agg === :mean ? pdmean : error("agg $agg")
    if nrow(df) == 0
        out = DataFrame([k => similar(df[!, k], 0) for k in keys]...)
        for c in valcols; out[!, c] = Float64[]; end
        return out
    end
    sub = dropmissing(df[!, vcat(keys, valcols)], keys; view = true)
    gd = groupby(sub, keys; sort = sort)
    fns = [c => (isnum(df[!, c]) ? f : (agg === :sum ? pdsum_object : f)) => c for c in valcols]
    out = combine(gd, fns...; renamecols = false)
    return out
end

"""pd.concat(frames) column order: union in order of first appearance, missing where a frame lacks a column."""
function concat_frames(frames::Vector{<:AbstractDataFrame})
    frames = [f for f in frames]
    isempty(frames) && return DataFrame()
    cols = String[]
    for f in frames, n in names(f)
        n in cols || push!(cols, n)
    end
    out = DataFrame()
    for c in cols
        parts = [hasproperty(f, c) ? f[!, c] : fill(missing, nrow(f)) for f in frames]
        out[!, c] = promote_vcat(parts)
    end
    return out
end
function promote_vcat(parts)
    v = reduce(vcat, parts)
    T = eltype(v)
    if T === Any || T === Union{Missing, Any}
        nm = [x for x in v if !ismissing(x)]
        if !isempty(nm) && all(x -> x isa Real && !(x isa Bool), nm)
            return all(x -> x isa Integer, nm) && length(nm) == length(v) ? Int[x for x in v] : asfloat(v)
        end
    elseif nonmissingtype(T) <: Real && nonmissingtype(T) !== Bool && !(nonmissingtype(T) <: Integer && T === nonmissingtype(T))
        return asfloat(v)
    end
    return v
end

"""df.rename(columns=mapping)"""
rename_cols(df, mapping::AbstractDict) = rename(df, [n => get(mapping, n, n) for n in names(df)])

"""Series.map(dict): values not in the dict become missing."""
map_values(v, d::AbstractDict) = narrow(Any[ismissing(x) ? missing : get(d, x, missing) for x in v])
"""Series.replace(dict): values not in the dict are kept."""
replace_values(v, d::AbstractDict) = narrow(Any[ismissing(x) ? missing : get(d, x, x) for x in v])
"""Concrete element type where the values allow it (e.g. Union{Missing,String} instead of Any)."""
narrow(v::AbstractVector) = isempty(v) ? v : identity.(v)

"""pd.merge(left, right, on=..., how=...) keeping the left row order (inner/left), as pandas does."""
function pd_merge(left::AbstractDataFrame, right::AbstractDataFrame, on::Vector{String}; how = :inner)
    l = copy(left); r = copy(right)
    l[!, "__lrow"] = 1:nrow(l)
    r[!, "__rrow"] = 1:nrow(r)
    # overlapping non-key columns get suffixes _x / _y
    common = setdiff(intersect(names(left), names(right)), on)
    for c in common
        rename!(l, c => c * "_x"); rename!(r, c => c * "_y")
    end
    # pandas matches NaN keys to NaN keys; DataFrames joins need matchmissing
    j = how === :inner ? innerjoin(l, r; on = on, matchmissing = :equal) :
        how === :left ? leftjoin(l, r; on = on, matchmissing = :equal) :
        how === :outer ? outerjoin(l, r; on = on, matchmissing = :equal) : error("how=$how")
    if how === :outer
        sort!(j, on)   # pandas sorts the keys of an outer join
    else
        sort!(j, [:__lrow, :__rrow])
    end
    lcols = [n for n in names(l) if n != "__lrow"]
    rcols = [n for n in names(r) if n != "__rrow" && !(n in on)]
    return select(j, vcat(lcols, rcols))
end

"""df.fillna(0)"""
function fillna0!(df)
    for n in names(df)
        v = df[!, n]
        any(ismissing, v) || continue
        if isnum(v) || all(ismissing, v)
            df[!, n] = Float64[ismissing(x) ? 0.0 : Float64(x) for x in v]
        else
            df[!, n] = Any[ismissing(x) ? 0 : x for x in v]
        end
    end
    return df
end

"""After reading a sheet with header=None: `df.columns = df.iloc[0]; df = df[1:]` (types re-inferred)."""
function promote_header(df::DataFrame)
    nrow(df) == 0 && return DataFrame()
    hdr = [ismissing(df[1, j]) ? "nan" : string(df[1, j]) for j in 1:ncol(df)]
    cols = [infer_column(Any[df[i, j] for i in 2:nrow(df)]) for j in 1:ncol(df)]
    return DataFrame(cols, hdr; copycols = false, makeunique = true)
end

"""df.pivot(index=..., columns=..., values=...): (index values sorted, column labels sorted, value matrix with
missing where no row). Errors on duplicate entries, as pandas does."""
function pd_pivot(df::AbstractDataFrame, index::String, columns::String, values::String)
    idx = sort(unique(collect(skipmissing(df[!, index]))))
    cols = sort(unique(collect(skipmissing(df[!, columns]))))
    ip = Dict(v => i for (i, v) in enumerate(idx))
    cp = Dict(v => i for (i, v) in enumerate(cols))
    M = Matrix{Union{Missing, Float64}}(missing, length(idx), length(cols))
    seen = falses(length(idx), length(cols))
    for r in 1:nrow(df)
        a = df[r, index]; b = df[r, columns]
        (ismissing(a) || ismissing(b)) && continue
        i = ip[a]; j = cp[b]
        seen[i, j] && error("Index contains duplicate entries, cannot reshape")
        seen[i, j] = true
        M[i, j] = tofloat(df[r, values])
    end
    return idx, cols, M
end

"""(df != 0).any(axis=0): keep the columns that have at least one value != 0 (NaN counts as != 0)."""
keep_nonzero(df) = select(df, [n for n in names(df) if any(x -> ismissing(x) || x isa AbstractString || x != 0, df[!, n])])

"""row sums over the given columns (pandas sum(axis=1), skipna)"""
rowsum(df, cols) = [pdsum(Any[df[r, c] for c in cols]) for r in 1:nrow(df)]

"""Python list slicing columns[:-k] (k > 0)"""
py_head_neg(v, k) = length(v) > k ? v[1:end-k] : eltype(v)[]

"""Sum Gas-CT and Gas-T rows into one Gas-CT row per group (the Python 'sum gas-ct and gas-t into gas-ct' block):
new_row = df[ct|t].groupby(group).sum() (numeric_only=False: other string columns concatenate) with tech=ct;
returns (rest of df, new rows). `rest_index` = the pandas index of `df` rows, carried for reset_index()."""
function gas_rows(df::DataFrame, ct, t, group::Vector{String}; tech = "tech")
    mask = [x === ct || x === t || (!ismissing(x) && (x == ct || x == t)) for x in df[!, tech]]
    sub = df[mask, :]
    rest = df[.!mask, :]
    new = groupby_agg(sub, group, :sum; numeric_only = false)
    new[!, tech] = fill(ct, nrow(new))
    return rest, new, mask
end
