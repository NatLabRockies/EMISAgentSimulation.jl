# Port of plot_zonal_price_and_generation (EMISPlotting/viz_utils.py): hourly price / generation / reserves tables,
# price-spike plots, stacked generation by year, hourly (8760) plots and price duration curves.

"""gather_and_melt_scenario_excel: each sheet (zone or technology) of an hourly workbook -> long form
(Year, Case, market_stage, hour, value) with Year = 1..num_years (df_t.join: rows past the sheet are missing),
hour = the column label. `__idx` = the pandas index of each long frame (0..n-1). nothing if the workbook is missing."""
function gather_and_melt_scenario_excel(path, scen, ms, value_name)
    workbook_exists(path) || return nothing
    sheets = read_workbook(path; sheet_name = nothing, header = nothing)
    delete_sheet!(sheets, "Sheet1")
    ny = cfg().num_years
    out = Sheets()
    for (key, d) in sheets
        hourcols = names(d)[2:end]                       # drop the enumerated 'Year' column
        nr = nrow(d); nh = length(hourcols)
        vals = Vector{Union{Missing, Float64}}(undef, ny * nh)
        for (j, h) in enumerate(hourcols)
            col = d[!, h]
            for y in 1:ny
                vals[(j - 1) * ny + y] = y <= nr ? tofloat(col[y]) : missing
            end
        end
        n = ny * nh
        df = DataFrame("Year" => repeat(collect(1:ny), nh), "Case" => fill(scen, n), "market_stage" => fill(ms, n),
                       "hour" => repeat(parse.(Int, hourcols); inner = ny), value_name => vals,
                       "__idx" => collect(0:n-1))
        push!(out, key => df)
    end
    return out
end

"""Long frame of all sheets with a `label` column, pandas `concat(...).reset_index(drop=True)` order."""
function stack_sheets(d::Sheets, keys_, label)
    parts = DataFrame[]
    for k in keys_
        p = select(get_sheet(d, k), Not("__idx"))
        p[!, label] = fill(k, nrow(p))
        push!(parts, p)
    end
    return reduce(vcat, parts; cols = :union)
end

"""Gas-CT + Gas-T -> one Gas-CT row per Case, Year, hour and market stage; then an 'index' column first with each
row's previous position (the Python's reset_index()). Fixed Dec 2026: the Python grouped by Case only, which summed
every year, hour and stage of both technologies into one row per run (Year and hour added up, market_stage empty), so
Gas-CT/Gas-T were missing from the hourly and annual generation/reserve tables and figures."""
function sum_gas_rows(df::DataFrame, ct, t)
    rest, new, mask = sum_gas_ct_rows(df, ct, t, ["Case", "Year", "hour", "market_stage"])
    out = vcat(rest, new; cols = :union)
    insertcols!(out, 1, "index" => vcat((0:nrow(df)-1)[.!mask], collect(0:nrow(new)-1)))
    return out
end

ms_name_of(ms) = market_rename[ms]

function plot_zonal_price_and_generation()
    c = cfg()
    df_out_price = Sheets(); df_out_gen = Sheets(); df_out_res = Sheets()
    dfin_price = nothing; dfin_gen = nothing; dfin_res = nothing
    println("\n>>>>> Gathering price, generation, and reserves data for all scenarios <<<<<\n")
    for ms in markets_list
        for scen in c.scenarios_list
            println("   -- Gathering price/generation/reserves data: scenario=$scen, market_stage=$ms --")
            scen_dir = joinpath(c.root_dir, scen)
            dfin_price = gather_and_melt_scenario_excel(joinpath(scen_dir, "price_by_hour_" * ms * ".xlsx"), scen, ms, "price")
            dfin_price === nothing && continue
            df_out_price = isempty(df_out_price) ? dfin_price : concat_dicts_of_dfs(df_out_price, dfin_price)
            dfin_gen = gather_and_melt_scenario_excel(joinpath(scen_dir, "gen_output_by_type_hour_" * ms * ".xlsx"), scen, ms, "gen")
            dfin_gen === nothing && continue
            df_out_gen = isempty(df_out_gen) ? dfin_gen : concat_dicts_of_dfs(df_out_gen, dfin_gen)
            dfin_res = gather_and_melt_scenario_excel(joinpath(scen_dir, "reserve_output_by_type_hour_" * ms * ".xlsx"), scen, ms, "gen")
            dfin_res === nothing && continue
            df_out_res = isempty(df_out_res) ? dfin_res : concat_dicts_of_dfs(df_out_res, dfin_res)
        end
    end

    # single dataframes (keys of the last dfin_* read, as the Python)
    price_parts = DataFrame[]
    for reg in sheet_names(dfin_price)
        p = copy(get_sheet(df_out_price, reg)); p[!, "region"] = fill(reg, nrow(p))
        push!(price_parts, p)
    end
    df_all_price = reduce(vcat, price_parts; cols = :union)
    price_index = df_all_price.__idx; select!(df_all_price, Not("__idx"))
    df_all_gen = stack_sheets(df_out_gen, sheet_names(dfin_gen), "tech")
    df_all_res = stack_sheets(df_out_res, sheet_names(dfin_res), "tech")

    # rename technologies w/ custom names; reserves get the '(res) ' tag
    df_all_gen[!, "tech"] = get.(Ref(tech_rename), df_all_gen.tech, missing)
    df_all_res[!, "tech"] = [ismissing(x) ? missing : GSw_res_tag * x for x in get.(Ref(tech_rename), df_all_res.tech, missing)]

    df_all_gen = sum_gas_rows(df_all_gen, "Gas-CT", "Gas-T")
    df_all_res = sum_gas_rows(df_all_res, GSw_res_tag * "Gas-CT", GSw_res_tag * "Gas-T")

    smap = scenario_map()
    for d in (df_all_price, df_all_gen, df_all_res)
        d[!, "Case"] = get.(Ref(smap), d.Case, missing)
        d[!, "market_stage"] = get.(Ref(market_rename), d.market_stage, missing)
    end
    df_all_genres = vcat(df_all_res, df_all_gen; cols = :union)

    to_csv(df_all_price, table_path("df_all_price.csv"); index = price_index)
    to_csv(df_all_gen, table_path("df_all_gen.csv"))
    to_csv(df_all_res, table_path("df_all_res.csv"))
    to_csv(df_all_genres, table_path("df_all_genres.csv"))

    # national values
    df_all_price_nat = mean_by(df_all_price, ["Case", "Year", "hour", "market_stage"])
    df_all_gen_nat = sum_by(df_all_gen, ["Case", "Year", "hour", "tech", "market_stage"])
    df_all_res_nat = sum_by(df_all_res, ["Case", "Year", "hour", "tech", "market_stage"])
    df_all_genres_nat = sum_by(df_all_genres, ["Case", "Year", "hour", "tech", "market_stage"])
    to_csv(df_all_price_nat, table_path("df_all_price_nat_dispatch.csv"))
    to_csv(df_all_gen_nat, table_path("df_all_gen_nat_dispatch.csv"))
    to_csv(df_all_res_nat, table_path("df_all_res_nat_dispatch.csv"))
    to_csv(df_all_genres_nat, table_path("df_all_genres_nat_dispatch.csv"))

    GSw_prcgen_spikes > 0 && plot_price_spikes(df_all_price_nat, df_all_gen_nat, df_all_res_nat, df_all_genres_nat)

    # -- plot 2.1: stacked generation / reserves / both by year, per scenario and market stage --
    ymax = maximum(c.all_years_list)                     # string max, as the Python ("9" for 12 years)
    println("\n   -- Plotting stacked generation/reserves for each scenario and market stage through $ymax --   \n")
    variants = [(df_all_gen, "Generation [MWh]", "Annual Generation", true, "generation_stacked", 8),
                (df_all_res, "Reserves Procurement [MWh]", "Annual Reserves Procurement through " * ymax, false,
                 "reserves_stacked", 8),
                (df_all_genres, "Generation+Reserves [MWh]",
                 "Combined Annual Generation and Reserves Procurement through " * ymax, true,
                 "generation_reserves_stacked", 5)]
    for (df_source, ylabel, suptitle_suffix, sort_techs, prefix, legend_fontsize) in variants
        df_stacked = sum_by(df_source, ["Year", "Case", "tech", "market_stage"])
        for ms in markets_list
            ms_name = ms_name_of(ms)
            df_ms = df_stacked[[x == ms_name for x in df_stacked.market_stage], :]
            for scen in c.scenarios_list
                scen_name = scenario_name(scen)
                println("   -- Plotting stacked generation/reserves: scenario=$scen_name, market_stage=$ms_name --")
                df_plot = df_ms[[x == scen_name for x in df_ms.Case], :]
                nrow(df_plot) == 0 && continue
                save_stacked_bar_by_tech(df_plot, "Year", "gen", color_values(map_color_tech), sorted_name_tech,
                                         sort_techs, "Year", ylabel, ms_name * ": " * suptitle_suffix,
                                         "Scenario: " * scen_name,
                                         fig_path("price_generation", prefix * "_" * ms * "_" * scen_name * ".jpg");
                                         legend_fontsize = legend_fontsize)
            end
        end
    end

    GSw_prcgen_hourly == 1 && plot_hourly(df_all_gen, df_all_res, df_all_genres, df_all_price_nat, df_all_gen_nat,
                                          df_all_res_nat, df_all_genres_nat)

    GSw_prcgen_priceduration == 1 && plot_price_duration(df_all_price_nat)
end

"""Rows a..b-1 (0-based, Python iloc[max(0,i-before):min(len-1,i+after)]) around spike row i."""
spike_window(df, i) = (a = max(0, i - GSw_hours_before_spike); b = min(nrow(df) - 1, i + GSw_hours_after_spike);
                       df[a+1:b, :])

function plot_price_spikes(df_all_price_nat, df_all_gen_nat, df_all_res_nat, df_all_genres_nat)
    c = cfg()
    println("\n   -- Plotting generation/reserves and prices 72 hours around the $GSw_prcgen_spikes highest price spikes --   \n")
    keys4 = ["Case", "Year", "hour", "market_stage"]
    df_gen_plot = sum_by(df_all_gen_nat, keys4)
    df_res_plot = sum_by(df_all_res_nat, keys4)
    df_genres_plot = sum_by(df_all_genres_nat, keys4)

    # spikes in the baseline scenario; head() takes the first rows in table order (the sorted copy is unused)
    p = df_all_price_nat
    sel = findall(r -> !ismissing(p.price[r]) && p.price[r] >= 1000 && p.Case[r] == GSw_scen_spikes_base &&
                       p.market_stage[r] == "Economic Dispatch" && p.Year[r] >= GSw_prcgen_spikes_cutoff_year,
                  1:nrow(p))
    sel = sel[1:min(end, GSw_prcgen_spikes)]
    df_price_spikes = DataFrame(Year = p.Year[sel], hour = p.hour[sel], price = p.price[sel], spike = fill(1, length(sel)))
    to_csv(df_price_spikes, table_path("df_price_spikes.csv"); index = sel .- 1)
    df_price_spikes = select(df_price_spikes, Not("price"))

    # left join, then missing -> 0; makeunique: generation and reserves both carry the summed 'index' column
    # (pandas named the pair index_x / index_y; these frames are only plotted)
    left_fill0(l, r, on) = fill_missing0!(leftjoin(l, r; on = on, matchmissing = :equal, order = :left,
                                                   makeunique = true))
    label_spikes(d) = sort!(left_fill0(d, df_price_spikes, ["Year", "hour"]), ["market_stage", "Case", "Year", "hour"])
    df_price_plot = label_spikes(df_all_price_nat)
    df_gen_plot = label_spikes(df_gen_plot)
    df_res_plot = label_spikes(df_res_plot)
    df_genres_plot = label_spikes(df_genres_plot)

    k5 = ["Case", "Year", "hour", "market_stage", "spike"]
    for ms in markets_list
        ms_name = ms_name_of(ms)
        df_price_ms = df_price_plot[df_price_plot.market_stage .== ms_name, :]
        df_gen_ms = df_gen_plot[df_gen_plot.market_stage .== ms_name, :]
        df_res_ms = rename(df_res_plot[df_res_plot.market_stage .== ms_name, :], "gen" => "res")
        df_plot_ms = left_fill0(df_gen_ms, df_res_ms, k5)
        df_plot_ms = left_fill0(df_plot_ms, df_price_ms, k5)
        for year in c.all_years_list
            df_year = df_plot_ms[df_plot_ms.Year .== parse(Int, year), :]
            for scen in c.scenarios_list
                scen_name = scenario_name(scen)
                println("   -- Checking for price spikes: scenario=$scen_name, market_stage=$ms_name, year=$year --")
                d = df_year[df_year.Case .== scen_name, :]
                for i in findall(==(1), d.spike) .- 1
                    hour = d.hour[i + 1]
                    w = spike_window(d, i)
                    nrow(w) == 0 && continue
                    suffix = "_" * ms_name * "_" * year * "_h" * string(hour) * "_" * scen_name * ".jpg"
                    pdy = fig_path("price_generation", "spikes", year)
                    gmax = maximum(w.gen)
                    save_twin_axis_plot([Dict(:x => w.hour, :y => w.gen, :label => "Generation [MWh]")],
                                        [Dict(:x => w.hour, :y => w.res, :color => "brown", :label => "Reserves Procurement [MWh]")],
                                        "Generation [MWh]", "Reserves Procurement [MWh]", "Hours",
                                        "Generation and Reserves Procurement", joinpath(pdy, "spikes_generation_reserves" * suffix);
                                        ax1_ylim = (0, gmax), ax2_ylim = (0, gmax), title = "Market Stage: " * ms_name)
                    save_twin_axis_plot([Dict(:x => w.hour, :y => w.gen, :label => "Generation [MWh]")],
                                        [Dict(:x => w.hour, :y => w.price, :color => "brown", :label => "Mean Wholesale Price [\$/MWh]")],
                                        "Generation [MWh]", "Mean Wholesale Price [\$/MWh]", "Hours",
                                        "Generation and Mean Wholesale Price", joinpath(pdy, "spikes_generation_price" * suffix);
                                        title = "Market Stage: " * ms_name)
                    save_twin_axis_plot([Dict(:x => w.hour, :y => w.res, :label => "Reserves Procurement [MWh]")],
                                        [Dict(:x => w.hour, :y => w.price, :color => "brown", :label => "Mean Wholesale Price [\$/MWh]")],
                                        "Reserves Procurement [MWh]", "Mean Wholesale Price [\$/MWh]", "Hours",
                                        "Reserves Procurement and Mean Wholesale Price", joinpath(pdy, "spikes_reserves_price" * suffix);
                                        title = "Market Stage: " * ms_name)
                    save_twin_axis_plot([Dict(:x => w.hour, :y => w.gen, :label => "Generation [MWh]"),
                                         Dict(:x => w.hour, :y => w.res, :label => "Reserves Procurement [MWh]")],
                                        [Dict(:x => w.hour, :y => w.price, :color => "brown", :label => "Mean Wholesale Price [\$/MWh]")],
                                        "Generation/Reserves [MWh]", "Mean Wholesale Price [\$/MWh]", "Hours",
                                        "Generation and Mean Wholesale Price",
                                        joinpath(pdy, "spikes_generation_reserves_price" * suffix);
                                        title = "Market Stage: " * ms_name)
                end
            end
        end
    end

    # battery generation / reserves vs price for the base and the alternative scenario
    for (src, tech, print_label, base_color, fname) in
        ((df_all_gen_nat, GSw_prcgen_spikes_tech, "generation", "black", "spikes_batterygen_price"),
         (df_all_res_nat, GSw_res_tag * GSw_prcgen_spikes_tech, "reserves", "blue", "spikes_batteryres_price"))
        d = select(src[[x == tech for x in src.tech], :], Not("tech"))
        d = sort!(left_fill0(d, df_price_spikes, ["Year", "hour"]), ["market_stage", "Case", "Year", "hour"])
        pick(df, case, msn) = df[(df.Case .== case) .& (df.market_stage .== msn), :]
        base = left_fill0(pick(d, GSw_scen_spikes_base, GSw_ms_spikes_base),
                          pick(df_price_plot, GSw_scen_spikes_base, GSw_ms_spikes_base), k5)
        alt = left_fill0(pick(d, GSw_scen_spikes_scen, GSw_ms_spikes_scen),
                         pick(df_price_plot, GSw_scen_spikes_scen, GSw_ms_spikes_scen), k5)
        for year in c.all_years_list
            println("   -- Checking for battery $print_label price spikes: year=$year --")
            by = base[base.Year .== parse(Int, year), :]
            sy = alt[alt.Year .== parse(Int, year), :]
            for i in findall(==(1), sy.spike) .- 1
                hour = sy.hour[i + 1]
                cb = spike_window(by, i); cs = spike_window(sy, i)
                (nrow(cb) == 0 && nrow(cs) == 0) && continue
                save_twin_axis_plot([Dict(:x => cb.hour, :y => cb.gen, :color => base_color, :label => "Gen: LDES_only_wo_Multi-Day - UC"),
                                     Dict(:x => cs.hour, :y => cs.gen, :color => "brown", :label => "Gen: LDES_only_w_Multi-Day - MD")],
                                    [Dict(:x => cb.hour, :y => cb.price, :color => base_color, :linestyle => "--", :label => "Price: LDES_only_wo_Multi-Day - UC"),
                                     Dict(:x => cs.hour, :y => cs.price, :color => "brown", :linestyle => "--", :label => "Price: LDES_only_w_Multi-Day - MD")],
                                    "Generation [MWh]", "Mean Wholesale Price [\$/MWh]", "Hours",
                                    "Battery Generation and Mean Wholesale Price",
                                    fig_path("price_generation", "spikes", year, fname * "__" * year * "_h" * string(hour) * ".jpg");
                                    ax1_color = "black", ax2_color = "black", show_legend = true)
            end
        end
    end
end

"""Plots 3.x / 4.x (GSw_prcgen_hourly = 1; off by default, ported untested)."""
function plot_hourly(df_all_gen, df_all_res, df_all_genres, df_all_price_nat, df_all_gen_nat, df_all_res_nat,
                     df_all_genres_nat)
    c = cfg()
    for (df_source, print_label, ylabel, suptitle_prefix, sort_techs, prefix, legend_fontsize) in
        ((df_all_gen, "generation", "Generation [MWh]", "Hourly Generation", true, "hourly_generation_stacked", 8),
         (df_all_res, "reserves", "Reserves Procurement [MWh]", "Hourly Reserves Procurement", false, "hourly_reserves_stacked", 8),
         (df_all_genres, "generation+reserves", "Generation+Reserves [MWh]", "Hourly Generation and Reserves Procurement",
          false, "hourly_generation_reserves_stacked", 5))
        println("\n   -- Plotting stacked $print_label in $GSw_year --   \n")
        if GSw_year == 1
            df_stacked = sum_by(df_source, ["Case", "hour", "tech", "market_stage"])
            title_year = " (2021-2035)"
        else
            df_stacked = df_source[df_source.Year .== GSw_year, :]
            title_year = " in $GSw_year"
        end
        "Year" in names(df_stacked) && select!(df_stacked, Not("Year"))
        for ms in markets_list
            ms_name = ms_name_of(ms)
            df_ms = df_stacked[[x == ms_name for x in df_stacked.market_stage], :]
            for scen in c.scenarios_list
                scen_name = scenario_name(scen)
                println("   -- Plotting stacked hourly $print_label: scenario=$scen_name, market_stage=$ms_name --")
                df_plot = df_ms[[x == scen_name for x in df_ms.Case], :]
                nrow(df_plot) == 0 && continue
                save_stacked_bar_by_tech(df_plot, "hour", "gen", color_values(map_color_tech), sorted_name_tech,
                                         sort_techs, "Hour", ylabel, suptitle_prefix * title_year, "Scenario: " * scen_name,
                                         fig_path("price_generation", "hourly", string(GSw_year), prefix * "_" * ms * "_" * scen_name * "_" * string(GSw_year) * ".jpg");
                                         legend_fontsize = legend_fontsize)
            end
        end
    end
    for (df_source, print_label, ax1_ylabel, ax1_bar_label, prefix) in
        ((df_all_gen_nat, "generation and price", "Generation [MWh]", "Generation [MWh]\n\n", "price_and_generation_by_hour"),
         (df_all_res_nat, "reserves and price", "Reserves [MWh]", "Reserves Procurement [MWh]\n\n", "price_and_reserves_by_hour"),
         (df_all_genres_nat, "generation+reserves and price", "Reserves [MWh]", "Reserves Procurement [MWh]\n\n",
          "price_and_generation_reserves_by_hour"))
        println("\n   -- Plotting combined hourly $print_label results for each scenario for year $GSw_year --   \n")
        if GSw_year == 1
            dv = sum_by(df_source, ["Case", "hour", "market_stage"]); dv[!, "Year"] = fill("All", nrow(dv))
            dp = mean_by(df_all_price_nat, ["Case", "hour", "market_stage"]); dp[!, "Year"] = fill("All", nrow(dp))
        else
            dv = df_source[df_source.Year .== GSw_year, :]
            dp = df_all_price_nat[df_all_price_nat.Year .== GSw_year, :]
        end
        for ms in markets_list
            ms_name = ms_name_of(ms)
            dvm = dv[[x == ms_name for x in dv.market_stage], :]
            dpm = dp[[x == ms_name for x in dp.market_stage], :]
            for scen in c.scenarios_list
                scen_name = scenario_name(scen)
                println("   -- Plotting combined hourly $print_label: scenario=$scen_name, market_stage=$ms_name --")
                v = sum_by(dvm[[x == scen_name for x in dvm.Case], :], ["Year", "Case", "hour", "market_stage"])
                pr = dpm[[x == scen_name for x in dpm.Case], :]
                d = leftjoin(v, select(pr, ["Year", "Case", "hour", "market_stage", "price"]);
                             on = ["Year", "Case", "hour", "market_stage"], matchmissing = :equal, order = :left)
                save_twin_axis_plot([Dict(:x => d.hour, :y => d.gen, :label => ax1_bar_label)],
                                    [Dict(:x => d.hour, :y => d.price, :color => "k", :label => "Mean Wholesale Price [\$/MWh]")],
                                    ax1_ylabel, "Mean Wholesale Price [\$/MWh]", "Hours",
                                    map_title_out["price_and_generation_by_hour_" * ms] * " in $GSw_year",
                                    fig_path("price_generation", "hourly", string(GSw_year), prefix * "_" * ms * "_" * scen_name * "_" * string(GSw_year) * ".jpg");
                                    title = "Scenario: " * scen_name, ax1_kind = "bar", ax2_kind = "scatter",
                                    ax1_color = "b", ax2_color = "k", ax1_labelpad = 20, ax2_labelpad = 20, title_fontsize = 12)
            end
        end
    end
end

"""Plot 5: national price duration curve per market stage, and its table."""
function plot_price_duration(df_all_price_nat)
    c = cfg()
    println("\n   ----- Formatting the price duration curve for year $GSw_year -----\n")
    if GSw_year == 1
        d = mean_by(df_all_price_nat, ["Case", "hour", "market_stage"])
        title_year = " Years (1-$(maximum(parse.(Int, c.all_years_list))))"
    else
        d = df_all_price_nat[df_all_price_nat.Year .== GSw_year, :]
        title_year = " in $GSw_year"
    end
    "Year" in names(d) && select!(d, Not("Year"))
    for ms in markets_list
        ms_name = ms_name_of(ms)
        println("   -- Plotting price duration curve: market_stage=$ms_name --")
        dm = d[[x == ms_name for x in d.market_stage], :]
        hours, cases, M = pivot_sorted(dm, "hour", "Case", "price")
        # each column sorted descending (NaN last); hour ascending
        for j in 1:size(M, 2)
            col = M[:, j]
            vals = sort([x for x in col if !ismissing(x) && !isnan(x)]; rev = true)
            M[:, j] = vcat(vals, fill(missing, length(col) - length(vals)))
        end
        hours = sort(hours)
        tbl = DataFrame("hour" => hours)
        for (j, cs) in enumerate(cases)
            tbl[!, string(cs)] = M[:, j]
        end
        mf = mpl_figure(; figsize = (10, 5), suptitle = "Price duration curve " * title_year, xlabel = "Hour",
                        ylabel = "Mean Wholesale Price [\$/MWh]", xtick_rotation = 80, tick_fontsize = 8, grid = true)
        elems, _ = pd_lines!(mf, hours, cases, M)
        # Fixed Dec 2026: the Python passed df_plot.columns (['hour', case1, ...]), so line k got the label of line k-1
        # (first line "hour", last case unlabeled). Each line now carries its own case name.
        labs = string.(cases)
        add_legend!(mf, elems, labs; ncol = 2, fontsize = 8)
        save_figure(mf, fig_path("price_generation", "price_duration_nat_" * ms * string(GSw_year) * ".jpg"))
        to_csv(tbl, table_path("price_duration_nat_" * ms * string(GSw_year) * ".csv"))
    end
end
