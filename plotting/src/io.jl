# Port of the I/O part of EMISPlotting/viz_utils.py: the CSV-workbook reader (read_workbook, workbook_exists),
# result-path helpers, a pandas-like `to_csv` (index column first) and `read_csv`.
#
# Post-processing (postprocessing/src/utils/csv_workbook.jl) writes each former "<name>.xlsx" workbook as "<name>.csv"
# (only the default sheet) or as a folder "<name>/" with one "<sheet>.csv" per sheet and "_sheet_order.csv".
# The raw CSV rows are read with that module's reader (CSVWorkbook._read_rows), so the repo has one parser.
#
# Value conventions used throughout the port (pandas -> Julia):
#   NaN in a numeric column -> `missing`; numeric columns are Int64 (all cells integral) or Union{Missing,Float64};
#   anything else is a Vector{Any} (pandas "object"). Header-less sheets (header=None) get column names "0", "1", ...

const ISO_DATE = r"^\d{4}-\d{2}-\d{2}(T\d{2}:\d{2}(:\d{2}(\.\d+)?)?)?$"
# pandas' default NA strings (TextParser turns them into NaN)
const PD_NA_STRINGS = Set(["", "#N/A", "#N/A N/A", "#NA", "-1.#IND", "-1.#QNAN", "-NaN", "-nan", "1.#IND", "1.#QNAN",
                           "<NA>", "N/A", "NA", "NULL", "NaN", "None", "n/a", "nan", "null"])

const Sheets = Vector{Pair{String, DataFrame}}   # an ordered {sheet name: DataFrame} dict (Python dict order)
sheet_names(s::Sheets) = first.(s)
has_sheet(s::Sheets, k) = any(p -> p.first == k, s)
get_sheet(s::Sheets, k) = (for p in s; p.first == k && return p.second; end; throw(KeyError(k)))
delete_sheet!(s::Sheets, k) = filter!(p -> p.first != k, s)

workbook_base(path) = endswith(lowercase(path), ".xlsx") ? path[1:end-5] : path

"""os.path.exists for a former .xlsx path: true if its CSV file or folder exists."""
function workbook_exists(path)
    base = workbook_base(path)
    return isdir(base) || isfile(base * ".csv")
end

# A cell as viz_utils._workbook_cell returns it ('' -> NaN as TextParser does): Bool, Int for integral numbers,
# Float64, DateTime for ISO dates, else the string.
function workbook_cell(text::AbstractString)
    text in PD_NA_STRINGS && return missing
    text == "true" && return true
    text == "false" && return false
    if !(lstrip(lowercase(text), ['+', '-']) in ("nan", "inf", "infinity"))
        f = tryparse(Float64, text)
        if f !== nothing
            return (isfinite(f) && f == trunc(f) && abs(f) < 9.0e18) ? Int(f) : f
        end
    end
    if occursin(ISO_DATE, text)
        return length(text) == 10 ? DateTime(Date(text)) : DateTime(text[1:min(end, 23)])
    end
    return String(text)
end

# pandas dtype inference for one column of parsed cells
function infer_column(vals::Vector{Any})
    nonmiss = [v for v in vals if !ismissing(v)]
    if isempty(nonmiss)
        return Vector{Union{Missing, Float64}}(missing, length(vals))
    elseif all(v -> v isa Bool, nonmiss) && length(nonmiss) == length(vals)
        return Bool[v for v in vals]
    elseif all(v -> v isa Int, nonmiss) && length(nonmiss) == length(vals)
        return Int[v for v in vals]
    elseif all(v -> v isa Real && !(v isa Bool), nonmiss)
        return Union{Missing, Float64}[ismissing(v) ? missing : Float64(v) for v in vals]
    elseif all(v -> v isa Real || (v isa String && lowercase(lstrip(v, ['+', '-'])) in ("inf", "infinity")), nonmiss) &&
           any(v -> v isa Real, nonmiss)
        # maybe_convert_numeric accepts "inf"/"Infinity" strings
        return Union{Missing, Float64}[ismissing(v) ? missing : v isa Real ? Float64(v) :
                                       (startswith(v, "-") ? -Inf : Inf) for v in vals]
    end
    return Any[v for v in vals]
end

"""A sheet read with header = nothing, with its first row as the column names (types re-inferred from the rest);
the Python's `df.columns = df.iloc[0]; df = df[1:]`."""
function first_row_as_header(df::DataFrame)
    nrow(df) == 0 && return DataFrame()
    hdr = [ismissing(df[1, j]) ? "nan" : string(df[1, j]) for j in 1:ncol(df)]
    cols = [infer_column(Any[df[i, j] for i in 2:nrow(df)]) for j in 1:ncol(df)]
    return DataFrame(cols, hdr; copycols = false, makeunique = true)
end

function read_workbook_sheet(csv_path::AbstractString, header)
    rows = CSVWorkbook._read_rows(csv_path)
    data = Vector{Vector{Any}}()
    last = 0
    for (r, row) in enumerate(rows)
        cells = Any[workbook_cell(v) for v in row]
        while !isempty(cells) && ismissing(cells[end])
            pop!(cells)
        end
        isempty(cells) || (last = r)
        push!(data, cells)
    end
    data = data[1:last]
    isempty(data) && return DataFrame()
    width = maximum(length, data)
    data = [vcat(row, fill(missing, width - length(row))) for row in data]
    if header === nothing
        cols = [infer_column(Any[row[j] for row in data]) for j in 1:width]
        return DataFrame(cols, [string(j - 1) for j in 1:width]; copycols = false)
    end
    names_ = [ismissing(v) ? "Unnamed: $(j-1)" : string(v) for (j, v) in enumerate(data[header + 1])]
    body = data[header + 2:end]
    cols = [infer_column(Any[row[j] for row in body]) for j in 1:width]
    return DataFrame(cols, names_; copycols = false, makeunique = true)
end

"""read_workbook(path; sheet_name=0, header=0): a DataFrame (sheet_name = index or name) or, with
sheet_name=nothing, all sheets as `Sheets` in workbook order. header=nothing -> columns "0", "1", ..."""
function read_workbook(path; sheet_name = 0, header = 0)
    base = workbook_base(path)
    if isdir(base)
        names_ = [row[1] for row in CSVWorkbook._read_rows(joinpath(base, "_sheet_order.csv"))[2:end]]
    elseif isfile(base * ".csv")
        names_ = ["Sheet1"]
    else
        throw(SystemError("No CSV workbook for $path ($base.csv or $base/)", 2))
    end
    sheet_path(n) = isdir(base) ? joinpath(base, n * ".csv") : base * ".csv"
    if sheet_name === nothing
        return Sheets([n => read_workbook_sheet(sheet_path(n), header) for n in names_])
    end
    name = sheet_name isa Integer ? names_[sheet_name + 1] : sheet_name
    name in names_ || error("Worksheet named '$name' not found in $base")
    return read_workbook_sheet(sheet_path(name), header)
end

"""pd.read_csv equivalent for the plain CSV results (header in the first row)."""
function read_csv(path)
    df = CSV.read(path, DataFrame; stringtype = String, normalizenames = false)
    for n in names(df)
        T = nonmissingtype(eltype(df[!, n]))
        if T <: AbstractFloat
            df[!, n] = Vector{Union{Missing, Float64}}(df[!, n])
        elseif T <: Integer && T !== Bool && any(ismissing, df[!, n])
            df[!, n] = Vector{Union{Missing, Float64}}(df[!, n])   # pandas: int with NaN -> float64
        end
    end
    return df
end

"""df.to_csv(path) with the pandas index written first: `index` = the index values (nothing = no index column),
`index_label` = its header (pandas writes "" for an unnamed index)."""
function to_csv(df::AbstractDataFrame, path; index = 0:nrow(df)-1, index_label = "")
    out = DataFrame()
    if index !== nothing
        length(index) == nrow(df) || error("to_csv: $(length(index)) index values for $(nrow(df)) rows")
        out[!, "__pd_index__"] = collect(index)
    end
    for n in names(df)
        out[!, n] = df[!, n]
    end
    header = index === nothing ? names(df) : vcat(String(index_label), names(df))
    ensure_dir(dirname(path))
    CSV.write(path, out; header = header, missingstring = "")
end

# --- result paths ---
"""First market stage from the scenario name: md with multi-day, else uc."""
get_first_stage(scenario) = occursin("w_md", scenario) ? "md" : "uc"

get_filename_for_npv_first_stage_results(dir, base_filename, first_stage) =
    joinpath(dir, base_filename * "_" * first_stage * ".xlsx")

"""Path to a per-scenario result (optionally suffixed with the first market stage); nothing if missing."""
function resolve_result_path(scen_dir, result; ext = ".xlsx", first_stage = nothing)
    res_dir = first_stage === nothing ? joinpath(scen_dir, result * ext) :
              get_filename_for_npv_first_stage_results(scen_dir, result, first_stage)
    return workbook_exists(res_dir) ? res_dir : nothing
end

"""The one data sheet of a per-category workbook, skipping placeholder sheets ('Sheet1', 'Description')."""
function get_category_sheet(dfin::Sheets)
    data = [p for p in dfin if !(p.first in ("Sheet1", "Description"))]
    return data[1].second
end

ensure_dir(path) = (isdir(path) || mkpath(path); path)

# --- output layout: figures in one folder per category, every CSV table in tables/ ---
const FIGURE_CATEGORIES = ("price_generation", "npv", "cashflows", "system_cost", "capacity", "generation",
                           "resource_adequacy", "ordc")
"""Figure path <plot_dir>/<category>/<parts...> (the extension is replaced by each --formats entry)."""
function fig_path(category::AbstractString, parts::AbstractString...)
    category in FIGURE_CATEGORIES || error("unknown figure category $category")
    return joinpath(cfg().plot_dir, category, parts...)
end
"""Table path <plot_dir>/tables/<name>."""
table_path(name::AbstractString) = joinpath(cfg().plot_dir, "tables", name)
