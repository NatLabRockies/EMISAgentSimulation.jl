using Pkg
Pkg.activate(".")
using XLSX
using DataFrames


function combine_sheet(
    folders::Vector{String},
    output_file::String
)

    xlsx_files = readdir(folders[1]) |> filter(f -> endswith(f, ".xlsx"))

    file_data = Dict()

    for folder in folders
        file_data[folder] = Dict()
        for file in xlsx_files
            file_path = joinpath(folder, file)
            data = XLSX.readxlsx(file_path)
            file_data[folder][file] = Dict()
            for sheet in XLSX.sheetnames(data)
                sheet_data = data[sheet]
                sheet_df = []
                for row in XLSX.eachrow(sheet_data)
                    row_values = [(row[inter]) for inter in collect(1:length(row.rowcells))]
                    push!(sheet_df, row_values)  
                end
                if haskey(file_data, file)
                    file_data[folder][file][sheet] = vcat(file_data[file], sheet_df)
                else
                    file_data[folder][file][sheet] = sheet_df
                end
            end
        end
    end
    for xname in xlsx_files
        filepath = joinpath(output_file, xname) 
        XLSX.openxlsx(filepath, mode="w") do xf
            for (foldername, df) in file_data  
                allsheet = df[xname]
                for (sheetname, sheetv) in allsheet
                    existing_sheets = [sn for sn in XLSX.sheetnames(xf)]  
                    if sheetname in existing_sheets
                        newsheet = xf[sheetname]
                        if newsheet.dimension.stop.column_number == newsheet.dimension.start.column_number
                            start_col = 1
                        else
                            start_col = newsheet.dimension.stop.column_number + 1 
                        end
                    else
                        newsheet = XLSX.addsheet!(xf, sheetname)
                        start_col = 1
                    end
                    anchor_cell = XLSX.CellRef(1, start_col)
                    if size(DataFrame(sheetv,:auto)) == (0,0) 
                        continue;
                    else
                        XLSX.writetable!(newsheet, Tables.columntable(DataFrame(sheetv,:auto)), anchor_cell=anchor_cell)
                    end
                end
            end
        end
    end

end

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