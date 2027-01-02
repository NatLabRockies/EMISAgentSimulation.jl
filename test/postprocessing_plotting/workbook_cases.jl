# Writes every workbook pattern used in postprocessing/src/utils/*.jl through either the real XLSX.jl or the CSV
# writer (postprocessing/src/utils/csv_workbook.jl), so compare_workbooks.py can check that plotting reads identical
# data from both. Usage:
#   julia --project=<env with XLSX + Tables + DataFrames> workbook_cases.jl xlsx <outdir>
#   julia --project=postprocessing                         workbook_cases.jl csv  <outdir>
using DataFrames, Dates

const MODE, OUTDIR = ARGS
if MODE == "xlsx"
    import XLSX
    const W = XLSX
else
    include(joinpath(@__DIR__, "..", "..", "postprocessing", "src", "utils", "csv_workbook.jl"))
    const W = CSVWorkbook
end
mkpath(OUTDIR)
out(name) = joinpath(OUTDIR, name)

df = DataFrame(Year = 1:3, tech = ["CC", "CT, gas", "say \"hi\""], cap = [1.0, 2.5, NaN],
               rev = [missing, 3, 4], flag = [true, false, true], tiny = [1e-7, -2.25, 123456789.0])

# 1. data written into the default sheet xf[1] (lole, neue, total_cap_by_year_*, ...)
W.openxlsx(out("single.xlsx"), mode = "w") do xf
    W.writetable!(xf[1], collect(DataFrames.eachcol(df)), DataFrames.names(df), anchor_cell = W.CellRef("A1"))
end

# 2. default Sheet1 left empty + one named sheet (Installed_Capacity_<cat>, Total_Cost, annual_cashflows, ...)
W.openxlsx(out("named.xlsx"), mode = "w") do xf
    W.addsheet!(xf, "High_RPS")
    sheet = xf[W.sheetcount(xf)]
    W.writetable!(sheet, collect(DataFrames.eachcol(df)), DataFrames.names(df), anchor_cell = W.CellRef("A1"))
end

# 3. Description sheet, then mode="rw" re-opens adding one sheet per tech (realized_revenues_by_tech/_investor)
W.openxlsx(out("described.xlsx"), mode = "w") do xf
    sheet = xf[1]
    W.rename!(sheet, "Description")
    sheet["A1"] = "This workbook contains realized revenue data by type for High_RPS RPS Target."
end
for t in ["CC", "WT"]
    W.openxlsx(out("described.xlsx"), mode = "rw") do xf
        W.addsheet!(xf, t)
        sheet = xf[W.sheetcount(xf)]
        W.writetable!(sheet, collect(DataFrames.eachcol(df)), DataFrames.names(df), anchor_cell = W.CellRef("A1"))
    end
end

# 4. headerless year x hour grids written cell by cell (price_by_hour_*, gen_output_by_type_hour_*), incl. an
#    added-but-empty sheet (a zone without data)
W.openxlsx(out("grid.xlsx"), mode = "w") do xf
    for z in 1:3
        name = "zone $z"
        W.addsheet!(xf, name)
        ws = xf[name]
        z == 3 && continue
        for year in 1:2
            ws[year, 1] = year
            for (c, v) in enumerate([0.5 * z, 1.0, -2.25, 1e-7, 123456789.0, 0.0])
                ws[year, c + 1] = v
            end
        end
    end
end

# 5. header in row 1, totals in row 2, one sheet per key (cost_by_investor, cost_by_tech)
W.openxlsx(out("cost_by_key.xlsx"), mode = "w") do file
    for (k, costs) in [("investor1", [("fuel", 1.5), ("carbon", 0.0)]), ("investor2", [("fuel", 2.0)])]
        sheet = W.addsheet!(file, k)
        col = 1
        for (cost_type, total) in costs
            sheet[1, col] = cost_type
            sheet[2, col] = total
            col += 1
        end
    end
end

# 6. workbook opened and left untouched (New_Installed_Capacity_<cat>)
W.openxlsx(out("untouched.xlsx"), mode = "w") do xf
end
println("wrote workbook cases ($MODE) to $OUTDIR")
