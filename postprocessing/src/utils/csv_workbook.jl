# CSV stand-in for the subset of XLSX.jl (v0.12) that the post-processing code calls.
#
# Post-processing must not write Excel files. Instead of rewriting the ~60 `XLSX.openxlsx(...)` blocks, this module
# implements the same calls (`openxlsx`, `addsheet!`, `sheetcount`, `sheetnames`, `rename!`, `writetable!`,
# `sheet[r, c] = v`, `sheet["A1"] = v`, `CellRef`) and is bound to the name `XLSX` in emis_post_processing.jl, so the
# call sites are unchanged. Each workbook path "<dir>/<name>.xlsx" is written as plain CSV:
#   - a workbook whose only sheet is the default "Sheet1"  ->  <dir>/<name>.csv
#   - any other workbook  ->  folder <dir>/<name>/ with one <sheet>.csv per sheet and _sheet_order.csv (sheet order)
# Every CSV holds exactly the cells the Excel sheet would hold: no extra header or index, empty cells stay empty.
# Cell values follow XLSX.jl's rules: missing/nothing/"" -> empty; NaN/Inf -> their string; Number, Bool, Date,
# DateTime, Time and String as is; anything else -> string(x). plotting/viz_utils.py `read_workbook` reads this layout.
module CSVWorkbook

using Dates

export openxlsx

const ORDER_FILE = "_sheet_order.csv"

struct CellRef
    row::Int
    col::Int
end
function CellRef(ref::AbstractString)
    m = match(r"^([A-Z]+)([0-9]+)$", ref)
    m === nothing && error("Unsupported cell reference: $ref")
    col = foldl((acc, ch) -> acc * 26 + (ch - 'A' + 1), m.captures[1]; init = 0)
    return CellRef(parse(Int, m.captures[2]), col)
end

mutable struct Worksheet
    name::String
    cells::Dict{Tuple{Int, Int}, Any}
end

struct XLSXFile
    base::String                 # output path without the .xlsx extension
    sheets::Vector{Worksheet}
end

sheetcount(xf::XLSXFile) = length(xf.sheets)
sheetnames(xf::XLSXFile) = [ws.name for ws in xf.sheets]
Base.getindex(xf::XLSXFile, i::Integer) = xf.sheets[i]
function Base.getindex(xf::XLSXFile, name::AbstractString)
    i = findfirst(ws -> ws.name == name, xf.sheets)
    i === nothing && error("Sheet $name not found in $(xf.base)")
    return xf.sheets[i]
end

function addsheet!(xf::XLSXFile, name::AbstractString = "")
    name = isempty(name) ? "Sheet$(length(xf.sheets) + 1)" : String(name)
    name in sheetnames(xf) && error("Sheet $name already exists in $(xf.base)")
    ws = Worksheet(name, Dict{Tuple{Int, Int}, Any}())
    push!(xf.sheets, ws)
    return ws
end

rename!(ws::Worksheet, name::AbstractString) = (ws.name = String(name); nothing)

# Cell values, as XLSX.jl stores them
_cell(v::Missing) = missing
_cell(::Nothing) = missing
_cell(v::AbstractString) = isempty(v) ? missing : String(v)
_cell(v::Bool) = v
_cell(v::Integer) = Int64(v)
_cell(v::Real) = (f = Float64(v); (isnan(f) || isinf(f)) ? string(f) : f)
_cell(v::Union{Date, DateTime, Time}) = v
_cell(v) = string(v)

function _set!(ws::Worksheet, row::Integer, col::Integer, v)
    c = _cell(v)
    if c === missing
        delete!(ws.cells, (row, col))
    else
        ws.cells[(row, col)] = c
    end
    return v
end
Base.setindex!(ws::Worksheet, v, row::Integer, col::Integer) = _set!(ws, row, col, v)
Base.setindex!(ws::Worksheet, v, ref::CellRef) = _set!(ws, ref.row, ref.col, v)
Base.setindex!(ws::Worksheet, v, ref::AbstractString) = (r = CellRef(ref); _set!(ws, r.row, r.col, v))

# XLSX.writetable!: header row at the anchor, data rows below it
function writetable!(ws::Worksheet, data, columnnames; anchor_cell::CellRef = CellRef(1, 1))
    length(data) == length(columnnames) || error("Column count mismatch between data and columnnames")
    length(data) > 0 || error("Can't write table with no columns.")
    for (c, name) in enumerate(columnnames)
        _set!(ws, anchor_cell.row, anchor_cell.col + c - 1, string(name))
    end
    for (c, col) in enumerate(data), (r, v) in enumerate(col)
        _set!(ws, anchor_cell.row + r, anchor_cell.col + c - 1, v)
    end
    return nothing
end
# Tables form, e.g. writetable!(sheet, Tables.columntable(df); anchor_cell)
writetable!(ws::Worksheet, table::NamedTuple; anchor_cell::CellRef = CellRef(1, 1)) =
    writetable!(ws, collect(values(table)), collect(string.(keys(table))); anchor_cell = anchor_cell)

# ---- writing / reading the CSV layout ----
_base(path::AbstractString) = endswith(lowercase(path), ".xlsx") ? String(path[1:(end - 5)]) : String(path)

_field(v::AbstractString) = occursin(r"[,\"\r\n]", v) ? "\"" * replace(v, "\"" => "\"\"") * "\"" : v
_field(v::Union{Date, DateTime, Time}) = string(v)
_field(v) = string(v)

function _write_sheet(path::AbstractString, ws::Worksheet)
    open(path, "w") do io
        isempty(ws.cells) && return
        nrow = maximum(first, keys(ws.cells))
        ncol = maximum(last, keys(ws.cells))
        for r in 1:nrow
            println(io, join((haskey(ws.cells, (r, c)) ? _field(ws.cells[(r, c)]) : "" for c in 1:ncol), ","))
        end
    end
end

function _write(xf::XLSXFile)
    flat = xf.base * ".csv"
    if length(xf.sheets) == 1 && xf.sheets[1].name == "Sheet1"
        isdir(xf.base) && rm(xf.base; recursive = true)
        _write_sheet(flat, xf.sheets[1])
    else
        isfile(flat) && rm(flat)
        isdir(xf.base) && rm(xf.base; recursive = true)
        mkpath(xf.base)
        for ws in xf.sheets
            _write_sheet(joinpath(xf.base, ws.name * ".csv"), ws)
        end
        open(joinpath(xf.base, ORDER_FILE), "w") do io
            println(io, "sheet")
            foreach(ws -> println(io, _field(ws.name)), xf.sheets)
        end
    end
end

# Minimal RFC-4180 reader, only for mode="rw" (re-opening a workbook written by this module). Cells come back as the
# exact text that was written, so rewriting them reproduces the same file.
function _read_rows(path::AbstractString)
    text = read(path, String)
    rows = Vector{Vector{String}}()
    row, field, i, inq = String[], IOBuffer(), 1, false
    while i <= lastindex(text)
        ch = text[i]
        if inq
            if ch == '"' && i < lastindex(text) && text[nextind(text, i)] == '"'
                write(field, '"'); i = nextind(text, i)
            elseif ch == '"'
                inq = false
            else
                write(field, ch)
            end
        elseif ch == '"'
            inq = true
        elseif ch == ','
            push!(row, String(take!(field)))
        elseif ch == '\n'
            push!(row, String(take!(field))); push!(rows, row); row = String[]
        elseif ch != '\r'
            write(field, ch)
        end
        i = nextind(text, i)
    end
    return rows
end

function _read_sheet(path::AbstractString, name::AbstractString)
    ws = Worksheet(String(name), Dict{Tuple{Int, Int}, Any}())
    for (r, row) in enumerate(_read_rows(path)), (c, v) in enumerate(row)
        isempty(v) || (ws.cells[(r, c)] = v)
    end
    return ws
end

function _read(base::AbstractString)
    if isdir(base)
        names = [row[1] for row in _read_rows(joinpath(base, ORDER_FILE))[2:end]]
        return XLSXFile(base, [_read_sheet(joinpath(base, n * ".csv"), n) for n in names])
    elseif isfile(base * ".csv")
        return XLSXFile(base, [_read_sheet(base * ".csv", "Sheet1")])
    end
    error("No CSV workbook at $base(.csv)")
end

# XLSX.openxlsx(f, path; mode): "w" starts a workbook with one empty "Sheet1" (as XLSX.jl does), "rw" re-opens.
function openxlsx(f::Function, path::AbstractString; mode::AbstractString = "r")
    base = _base(path)
    xf = if mode == "w"
        XLSXFile(base, [Worksheet("Sheet1", Dict{Tuple{Int, Int}, Any}())])
    elseif mode == "rw"
        _read(base)
    else
        error("CSVWorkbook.openxlsx supports mode \"w\" and \"rw\" only, got \"$mode\"")
    end
    result = f(xf)
    _write(xf)
    return result
end

end # module CSVWorkbook
