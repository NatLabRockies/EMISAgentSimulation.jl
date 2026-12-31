using DataFrames

# Table writer for the post-processing workbooks. `XLSX` here is the CSV writer bound in emis_post_processing.jl
# (utils/csv_workbook.jl): each workbook is a folder with one CSV per sheet.
# (Formerly xlsx_processing_utils.jl / write_to_excel!. The cross-run combine_sheet workbook was Excel-only and is gone.)

"""Write `data` as a new sheet `sheet_name` of `xf`: header row, then one row per DataFrame row.
The Excel version wrote 10,000-row chunks, each with its own header row at its first row, so every chunk after the
first overwrote the last data row of the chunk before. The CSV writer has no row limit; the table is written whole."""
function write_table_sheet!(xf::XLSX.XLSXFile, data::DataFrame, sheet_name::String)
    sheet = XLSX.addsheet!(xf, sheet_name)
    XLSX.writetable!(sheet, Tables.columntable(data); anchor_cell = XLSX.CellRef(1, 1))
end
