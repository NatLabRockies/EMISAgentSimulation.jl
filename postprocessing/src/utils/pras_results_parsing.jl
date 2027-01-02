

# Load shortfall metrics from an HDF5 file written by EIS.save_shortfall_data().
# Returns a NamedTuple with fields: timestamps, shortfall, lole, eue — all vectors
# indexed by timestamp.
# - eue  : system EUE per timestamp, summed over regions from shortfall_mean [r × t]
# - lole : per-timestamp LOLE from eventperiod_period_mean (NOT the scalar eventperiod_mean)
function load_shortfall_h5(path::String)
    h5open(path, "r") do f
        g = f["shortfall"]
        timestamps_str = read(g, "timestamps")
        timestamps = ZonedDateTime.(timestamps_str, dateformat"yyyy-mm-ddTHH:MM:SSzzz")

        # shortfall_mean is Matrix{Float64} [regions × timestamps] → sum over regions for system EUE
        eue = vec(sum(read(g, "shortfall_mean"), dims=1))

        # eventperiod_mean is a scalar (system total LOLE).
        # eventperiod_period_mean is Vector{Float64} [timestamps] → per-timestamp LOLE.
        lole = vec(read(g, "eventperiod_period_mean"))

        return (timestamps=timestamps, shortfall=eue, lole=lole, eue=eue)
    end
end

function prepare_ra(
    scenario::String,
    results_dir::String,
    num_years::Number=15
    )

    shortfall_results_dir = joinpath(results_dir, scenario)
    filename_pattern = r"shortfall_data_scenario_(\d+)_year(\d+)\.h5"

    shortfall_df = DataFrame()
    @info("Reading PRAS Resource Adequacy Results")
    for file in readdir(shortfall_results_dir)
        filename = match(filename_pattern, file)
        if !(isnothing(filename))
            scenario_number = parse(Int, filename.captures[1])
            investment_year = parse(Int, filename.captures[2])
            investment_year > num_years && continue      # outside the post-processed horizon (--num-years)
            sf = load_shortfall_h5(joinpath(shortfall_results_dir, file))
            df = DataFrame(
                "timestamp"       => sf.timestamps,
                "scenario"        => scenario_number,
                "investment_year" => investment_year,
                "shortfall"       => sf.shortfall,
                "lole"            => sf.lole,
                "eue"             => sf.eue
            )
            append!(shortfall_df, df)
        end
    end
    return shortfall_df

end

function hour_of_year(timestamp:: ZonedDateTime)
    start_of_year = ZonedDateTime(year(timestamp), 1, 1, tz"UTC")
    return (timestamp - start_of_year).value / 3600000 + 1
end


function prepare_combined_lost_load_results(
    lost_load_timestamps:: DataFrame,
    scenario::String,
    results_dir::String,
    output_dir::String,
    num_years::Number=15,
    base_year::Int=2021,
)
    @info "Combining RA results from PRAS with Lost Load results from Sienna"
    pras_results_df = prepare_ra(scenario, results_dir, num_years)
    CSV.write(joinpath(output_dir, "pras_results.csv"), pras_results_df)
    base_weather_year = minimum(year.(pras_results_df.timestamp))
    pras_results_df.weather_year = year.(pras_results_df.timestamp) .- base_weather_year .+ 1
    pras_results_df.hour = hour_of_year.(pras_results_df.timestamp)
    pras_results_df.timestamp =  ZonedDateTime.(pras_results_df.investment_year .+ base_year .- 1, 1, 1, tz"UTC") .+ Hour.(pras_results_df.hour .- 1)
    agg_pras_results_df = combine(groupby(pras_results_df, [:timestamp, :investment_year, :weather_year]; sort=false), :shortfall => mean => :shortfall, :lole => mean => :lole, :eue => mean => :eue)
    lost_load_timestamps[!, "timestamp"] = ZonedDateTime.(lost_load_timestamps.year .+ base_year .- 1, 1, 1, tz"UTC") .+ Hour.(lost_load_timestamps.hour .- 1)
    combined_df = outerjoin(filter(row -> row.shortfall > 0 , agg_pras_results_df), lost_load_timestamps, on = :timestamp)
    for col in [:shortfall, :lole, :eue, :lost_load]
        combined_df[!, col] .= coalesce.(combined_df[!, col], 0)
    end
    combined_df.investment_year = year.(combined_df.timestamp) .- base_year .+ 1
    combined_df.hour = hour_of_year.(combined_df.timestamp)
    DataFrames.rename!(combined_df, :lost_load => "sienna_lost_load")
    sort!(combined_df, [:timestamp, :weather_year])
    combined_df = combined_df[:, [:timestamp, :investment_year, :hour, :weather_year, :shortfall, :lole, :eue, :sienna_lost_load]]
    CSV.write(joinpath(output_dir, "combined_sienna_pras_lost_load_results.csv"), combined_df)
end