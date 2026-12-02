using DataFrames

# combine_sheet (combined cross-run .xlsx workbook) removed: Excel-only and not read by plotting.
# `XLSX` here is the CSV writer bound in emis_post_processing.jl.

function generate_chunk(
    df::DataFrame,
    chunk_size::Int,
    start_row::Int,
)

    return DataFrame(df[start_row:min(start_row + chunk_size - 1, nrow(df)), :])
end

function write_to_excel!(xf:: XLSX.XLSXFile, data::DataFrame, sheet_name::String; chunk_size::Int=10000)
    newsheet = XLSX.addsheet!(xf, sheet_name)
    start_row = 1
    while start_row <= nrow(data)
        chunk = generate_chunk(data, chunk_size, start_row)
        anchor_cell = XLSX.CellRef(start_row, 1)
        XLSX.writetable!(newsheet, Tables.columntable(chunk), anchor_cell=anchor_cell)
        start_row += size(chunk, 1)
    end
    
end