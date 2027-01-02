# Port of plot_resource_adequacy (EMISPlotting/viz_utils.py) and EMISPlotting/ra_viz.py (PRAS shortfall heat maps).

"""NEUE and LOLE by year, one line per scenario."""
function plot_resource_adequacy()
    c = cfg()
    for result in ra_results_list
        println("\n>>>>> Plotting RA results for: $result <<<<<\n")
        df = DataFrame()
        for scenario in c.scenarios_list
            println("   -- Gathering $result: scenario=$scenario --")
            res_dir = joinpath(c.root_dir, scenario, result * ".csv")
            isfile(res_dir) || continue
            d = read_csv(res_dir)
            dfin = join_years(Pair{String, Vector}[n => collect(d[!, n]) for n in names(d)])
            for n in names(dfin)
                any(ismissing, dfin[!, n]) && (dfin[!, n] = [ismissing(x) ? 0.0 : Float64(x) for x in dfin[!, n]])
            end
            df = (nrow(df) == 0 && ncol(df) == 0) ? dfin : innerjoin(df, dfin; on = "Year", order = :left)
        end
        smap = scenario_map()
        rename!(df, [i == 1 ? n => n : n => get(smap, n, n) for (i, n) in enumerate(names(df))])
        to_csv(df, table_path("df_ra_" * result * ".csv"))

        series = names(df)[2:end]
        M = Matrix{Union{Missing, Float64}}(undef, nrow(df), length(series))
        for (j, s) in enumerate(series), i in 1:nrow(df)
            M[i, j] = tofloat(df[i, s])
        end
        mf = mpl_figure(; figsize = (10, 5), suptitle = map_title_out[result], xlabel = "Year",
                        ylabel = map_ylabel_out[result], tick_fontsize = 12, grid = true)
        elems, labels = pd_lines!(mf, df.Year, series, M)
        add_legend!(mf, elems, labels; ncol = 3, fontsize = 8)
        save_figure(mf, fig_path("resource_adequacy", result * ".jpg"))
    end
end

"""ra_viz.py: for each run, one heat map of PRAS shortfall (summed by weather year x month) per
(investment year, load scenario). Without --runs the Python's hard-coded scenario_dict and relative paths are used.
Colors as the C4 EUE heat maps (C4-TestSystems/4-postprocessing/eue_heatmap_utils.jl, Dec 2026; was Makie :hot with
one range per figure): sequential OrRd_9 on a linear scale from 0 to the largest cell among the heat maps of the same
load scenario (all runs and investment years), as C4 shares one scale per region. One scale for all scenarios left
the low scenario blank (ERCOT Dec 2026: scenario 1 peaks near 650 MWh, scenario 2 near 530,000 MWh)."""
function plot_pras_shortfall()
    c = cfg()
    scenario_dict = c.runs_flag ? [s => scenario_name(s) for s in c.scenarios_list] :
                    ["20250217_no_sdes_Static_ORDC_IRM_Cap_wo_md_version_update_22_yrs_High_RPS" => "Static Cap. Mkt."]
    maps = []    # (scen_name, investment year, load scenario, weather years, months, grid)
    for (scenario, scen_name) in scenario_dict
        path = c.results_dir_flag ? joinpath(c.root_dir, scenario, "pras_results.csv") : "$scenario/pras_results.csv"
        f = CSV.File(path; select = ["timestamp", "scenario", "investment_year", "shortfall"],
                     types = Dict("timestamp" => String))
        ts = f.timestamp
        years = [parse(Int, t[1:4]) for t in ts]
        months = [parse(Int, t[6:7]) for t in ts]
        wy0 = minimum(years)
        df = DataFrame(weather_year = years .- wy0 .+ 1, month = months, investment_year = f.investment_year,
                       scenario = f.scenario, shortfall = f.shortfall)
        println(scen_name)
        for g in groupby(df, ["investment_year", "scenario"]; sort = true)
            # pivot_table(columns=month, index=weather_year, values=shortfall, aggfunc=sum).fillna(0)
            wys = sort(unique(g.weather_year)); ms = sort(unique(g.month))
            wi = Dict(v => i for (i, v) in enumerate(wys)); mi = Dict(v => i for (i, v) in enumerate(ms))
            H = zeros(length(wys), length(ms))
            for r in eachrow(g)
                ismissing(r.shortfall) || (H[wi[r.weather_year], mi[r.month]] += r.shortfall)
            end
            push!(maps, (scen_name, g.investment_year[1], g.scenario[1], wys, ms, H))
        end
    end
    # one color range per load scenario, shared by all runs and investment years
    crange = Dict{Any, Tuple{Float64, Float64}}()
    for sc in sort(unique(m[3] for m in maps))
        hi = maximum((maximum(m[6]) for m in maps if m[3] == sc); init = 0.0)
        crange[sc] = (0.0, hi > 0 ? hi : 1.0)
        println("   shortfall heat map scale, load scenario $sc: 0-$(round(crange[sc][2]; sigdigits = 4)) MWh")
    end
    for (scen_name, iy, sc, wys, ms, H) in maps
        fig = Figure(size = (72 * 15, 72 * 10), fontsize = 10)
        Label(fig[0, 1:2], "Shortfall (MWh) for Investment Year $iy and Load Scenario $sc"; fontsize = 20)
        ax = Axis(fig[1, 1]; xlabel = "Month", ylabel = "Weather Year", xlabelsize = 20, ylabelsize = 20,
                  yticks = (0:length(wys)-1, string.(wys)), xticks = (0:length(ms)-1, string.(ms)))   # month numbers
        hm = heatmap!(ax, 0:length(ms)-1, 0:length(wys)-1, permutedims(H); colormap = :OrRd_9, colorrange = crange[sc])
        Colorbar(fig[1, 2], hm; label = "Shortfall (MWh)")
        results_dir = c.plot_dir_flag ? fig_path("resource_adequacy", "pras_shortfall", scen_name) :
                      "figures_Aug31/ResourceAdequacy/PRASResults/$scen_name"
        ensure_dir(results_dir)
        save_figure(fig, "$results_dir/shortfall_scenario_$(sc)_year_$(iy).jpg")
    end
end
