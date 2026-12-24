# ORDC comparison figures and tables: port of
#   working_space/test_runs/no_ordc_rts_2yr/analysis/ordc_vs_base.py   (per sim year: fig1-fig10, summary, all_outputs)
#   working_space/test_runs/ordc_rts_6yr_comparison/analysis/horizon.py (over the years: h1-h3, horizon tables)
# Output: <plot_dir>/ordc/year_<N>/fig*.png, <plot_dir>/ordc/horizon/h*.png, tables in <plot_dir>/tables/ordc/.
#
# Generalized from the RTS scripts (3 fixed runs, 3 zones, RTS limits) so any runs and systems work:
# - runs = the plotted cases with a run_dir, in cases-CSV order; differences are taken against the first one;
#   "ORDC runs" = runs whose UC store has ReserveDemandCurve products (figs 1, 2, 4 and the reserve summary cover them)
# - zones from the data; axis ranges from the data (the scripts fixed them for RTS)
# - fig 4 technology from the run's checkpoint (the RTS name token as before when the name has one)
# - notes that stated RTS findings are replaced by data-driven ones (EMIS provision check, requirement ratio)
# - h1: "online" / "cancelled" bars are lighter with an outline instead of hatched

const ORDC_RUN_COLORS = ["#1baf7a", "#eb6834", "#2a78d6", "#c84bb5", "#8a6d3b", "#17becf"]
const O_INK, O_INK2, O_MUTED, O_GRID = "#0b0b0b", "#52514e", "#8a8984", "#e4e3df"
const ORDC_TCOL = Dict("CT" => "#eda100", "Wind" => "#e87ba4", "Storage" => "#6250d6", "CC" => "#008300", "PV" => "#e34948")
const ORDC_TCOL_ORDER = ["CT", "Wind", "Storage", "CC", "PV"]
const ORDC_OTHER = "#8a8984"
const MONTHS = month.(DateTime(2020, 1, 1) .+ Hour.(0:8759))     # pd.date_range("2020-01-01", periods=8760, freq="h")
const MONTH_TICKS = (1:12, split("JFMAMJJASOND", ""))

ocol(c) = parse(Makie.Colors.Colorant, c)
runcolor(i) = ocol(ORDC_RUN_COLORS[mod1(i, length(ORDC_RUN_COLORS))])
"""Color mixed with white (w = white share)."""
lighten(c::AbstractString, w = 0.55) = lighten(ocol(c), w)
lighten(c::Makie.Colors.Colorant, w = 0.55) =
    Makie.Colors.weighted_color_mean(1 - w, Makie.Colors.RGB(c), Makie.Colors.RGB(1.0, 1.0, 1.0))

"""Number with thousands separators."""
function commas(x::Real; digits::Int = 0)
    isfinite(x) || return string(x)
    s = digits == 0 ? string(round(Int, x)) : string(round(x; digits = digits))
    neg = startswith(s, "-"); s = lstrip(s, '-')
    ip, fp = occursin('.', s) ? split(s, '.') : (s, "")
    ip = reverse(join([reverse(ip)[i:min(i + 2, end)] for i in 1:3:length(ip)], ","))
    digits > 0 && (fp = rpad(fp, digits, '0'))
    return (neg ? "-" : "") * ip * (digits > 0 ? "." * fp : "")
end
kfmt(vs) = [abs(v) >= 1000 ? commas(v / 1000) * "k" : commas(v) for v in vs]
monthly(f, v) = [f(v[MONTHS .== m]) for m in 1:12]
nanmax(v) = (w = filter(isfinite, v); isempty(w) ? NaN : maximum(w))
nanmin(v) = (w = filter(isfinite, v); isempty(w) ? NaN : minimum(w))

function ofig(w_in, h_in)
    return Figure(size = (72 * w_in, 72 * h_in), fontsize = 10, backgroundcolor = :white)
end
"""Tick labels: thousands separators from 1,000 up, else plain numbers (Makie would write 5.0×10³)."""
ofmt(vs) = [abs(v) >= 1000 ? commas(v) : isinteger(v) ? string(Int(v)) : string(round(v; sigdigits = 3)) for v in vs]
function oaxis(pos; title = "", xlabel = "", ylabel = "", kw...)
    # explicit (positions, labels) ticks cannot take a formatter (Makie): use ofmt only on axes without them
    fx = get(kw, :xtickformat, haskey(kw, :xticks) ? Makie.automatic : ofmt)
    fy = get(kw, :ytickformat, haskey(kw, :yticks) ? Makie.automatic : ofmt)
    kw = filter(p -> !(p.first in (:xtickformat, :ytickformat)), kw)
    return Axis(pos; xtickformat = fx, ytickformat = fy, title = title, titlealign = :left, titlesize = 11, titlefont = :bold, titlecolor = ocol(O_INK),
                xlabel = xlabel, ylabel = ylabel, xlabelcolor = ocol(O_INK2), ylabelcolor = ocol(O_INK2),
                xticklabelcolor = ocol(O_INK2), yticklabelcolor = ocol(O_INK2), xgridcolor = ocol(O_GRID),
                ygridcolor = ocol(O_GRID), topspinevisible = false, rightspinevisible = false,
                leftspinecolor = ocol(O_GRID), bottomspinecolor = ocol(O_GRID), kw...)
end
"""Bold left-aligned figure title above everything, and a small gray note (source + caveats) below."""
function ofinish(fig, sub, name, title, note)
    ncol = max(1, size(fig.layout)[2])
    width_pt = fig.scene.viewport[].widths[1]
    # rows of fixed height for the wrapped title and note (Makie would otherwise give them a large share of the height)
    nlines(txt, fs) = sum(max(1, ceil(Int, length(l) * 0.5 * fs / (width_pt - 20))) for l in split(txt, "\n"))
    # GridLayout keeps the indices rows were given (a row placed at 0 stays row 0): address the first/last rows directly
    GL = Makie.GridLayoutBase
    top = GL.firstrow(fig.layout) - 1
    Label(fig[top, 1:ncol], title; halign = :left, fontsize = 12, font = :bold, color = ocol(O_INK), tellwidth = false,
          word_wrap = true, justification = :left)
    rowsize!(fig.layout, top, Fixed(nlines(title, 12) * 15 + 4))
    bottom = GL.lastrow(fig.layout) + 1
    Label(fig[bottom, 1:ncol], note; halign = :left, fontsize = 7.5, color = ocol(O_MUTED), tellwidth = false,
          word_wrap = true, justification = :left)
    rowsize!(fig.layout, bottom, Fixed(nlines(note, 7.5) * 10 + 4))
    save_figure(fig, fig_path("ordc", sub, name))
    println("   wrote ordc/$sub/$name")
end
ordc_table(name) = table_path(joinpath("ordc", name))
legend_in!(ax, pos = :rt; kw...) = axislegend(ax; position = pos, framevisible = false, labelsize = 8, rowgap = 0,
                                              patchsize = (14, 8), kw...)

"""Rows given as vectors of key => value pairs -> DataFrame with the union of keys in first-seen order (pandas)."""
function rows_df(rows::Vector{Vector{Pair{String, Any}}})
    cols = String[]
    for r in rows, (k, _) in r
        k in cols || push!(cols, k)
    end
    df = DataFrame()
    for c in cols
        df[!, c] = Any[(i = findfirst(p -> p.first == c, r); i === nothing ? missing : r[i].second) for r in rows]
    end
    return df
end
round_df(df, d) = transform(df, names(df) .=> ByRow(x -> x isa AbstractFloat ? round(x; digits = d) : x) .=> names(df))

# ======================================================================================================
"""Figures and tables of the ORDC comparison for each year in `years` plus the horizon over those years."""
function plot_ordc_runs(runs::Vector{OrdcRun}, years::Vector{Int})
    isempty(runs) && (println("   no run has a run_dir in the cases CSV: ORDC figures skipped"); return)
    isempty(years) && (println("   ordc_years is empty: ORDC figures skipped"); return)
    println("   runs: ", join(["$(r.label) ($(r.run_dir))" for r in runs], ", "), "\n   years: ", join(years, ", "))
    per_year = Dict{Int, Any}()
    for y in years
        t0 = time()
        per_year[y] = plot_ordc_year(runs, y)
        println("   [ORDC year $y done in $(round(time() - t0; digits = 1))s]")
    end
    plot_ordc_horizon(runs, years, per_year)
end

"""One sim year: figs 1-10, summary_yN.csv, all_outputs_yN.csv, units_<run>_yN.csv. Returns (units, all_outputs)."""
function plot_ordc_year(runs::Vector{OrdcRun}, Y::Int)
    sub = "year_$Y"
    psi = [ordc_load_psi(r, Y) for r in runs]
    em = [ordc_load_emis(r, Y) for r in runs]
    for (r, d) in zip(runs, psi)
        d === nothing && println("   Warning: no PSI UC store for $(r.label) year $Y ($(ordc_store_path_expected(r, Y))): " *
                                 "reserve figures 1-5 leave it out")
    end
    names_ = [r.label for r in runs]
    P = [i for i in eachindex(runs) if psi[i] !== nothing]                         # runs with a store
    # runs with each ORDC product, and with any of them (a run can have one product without the other)
    Op = Dict(p => [i for i in P if psi[i][p] !== nothing] for p in ORDC_PRODUCTS)
    O = [i for i in P if any(psi[i][p] !== nothing for p in ORDC_PRODUCTS)]
    p_title = something(findfirst(p -> !isempty(Op[p]), collect(ORDC_PRODUCTS)), 1)
    p_title = ORDC_PRODUCTS[p_title]                                                # product named in the fig 1 title
    src = "Source: sim year $Y of " * join(["$(r.label) ($(basename(r.run_dir)))" for r in runs], ", ") *
          ". PSI UC results store and EMIS run outputs."
    tech_of_unit = [Dict(zip(e["units"].unit, e["units"].tech)) for e in em]

    # ---------------------------------------------------------------------------------------------
    # 1. Hourly clearing points (cleared MW, UC price) on top of the curves Sienna used
    if !isempty(O)
        fig = ofig(13, 5.6)
        axs = Axis[]
        for (j, p) in enumerate(ORDC_PRODUCTS)
            ax = oaxis(fig[1, j]; title = p, xlabel = "Reserves (MW)", ylabel = j == 1 ? "UC reserve price (\$/MWh)" : "")
            push!(axs, ax)
            if isempty(Op[p])
                text!(ax, 0.5, 0.5; text = "no run has a $p ORDC product", space = :relative, align = (:center, :center))
                continue
            end
            # x range: the cleared quantities (+25%) and the first block of each curve; the last breakpoints can lie far out
            xmax = max(1.25 * maximum(maximum(psi[i][p]["mw"]) for i in Op[p]),
                       1.1 * maximum(median(psi[i][p]["bp"][:, min(2, end)]) for i in Op[p]))
            ymax = maximum(max(maximum(psi[i][p]["slope"]), maximum(psi[i][p]["price"])) for i in Op[p]) * 1.08
            elems, labs = Any[], String[]
            for i in Op[p]
                d = psi[i][p]
                seen = Set{Vector{Float64}}()
                for h in 1:size(d["bp"], 1)                                  # the distinct curves
                    key = round.(d["bp"][h, :]; digits = 1)
                    key in seen && continue
                    push!(seen, key)
                    x, yv = d["bp"][h, :], d["slope"][h, :]
                    stairs!(ax, vcat(x, xmax), vcat(yv, 0.0, 0.0); step = :post, color = lighten(runcolor(i)), linewidth = 1.1)
                end
                push!(elems, LineElement(color = lighten(runcolor(i)), linewidth = 1.5))
                push!(labs, "$(names_[i]): curve as modeled in UC ($(length(seen)) distinct)")
            end
            for i in Op[p]
                d = psi[i][p]
                scatter!(ax, d["mw"], d["price"]; markersize = 2.5, color = (runcolor(i), 0.25), strokewidth = 0)
                push!(elems, MarkerElement(color = runcolor(i), marker = :circle, markersize = 7))
                push!(labs, "$(names_[i]): hourly clearing (mean $(commas(mean(d["mw"]))) MW, \$$(commas(mean(d["price"])))/MWh)")
            end
            limits!(ax, 0, xmax, 0, ymax)
            axislegend(ax, elems, labs; position = :rt, framevisible = false, labelsize = 7.5, rowgap = 0)
        end
        linkyaxes!(axs...)
        Ot = Op[p_title]
        s = [psi[i][p_title] for i in Ot]
        title = length(Ot) >= 2 ?
            (dm = mean(s[end]["mw"]) - mean(s[1]["mw"]);
             "Year $Y: $(names_[Ot[end]]) clears $(commas(abs(dm))) MW $(dm >= 0 ? "more" : "less") $p_title reserve than " *
             "$(names_[Ot[1]]) on average (mean price \$$(commas(mean(s[end]["price"]))) vs \$$(commas(mean(s[1]["price"])))/MWh)") :
            "Year $Y: $(names_[Ot[1]]) $p_title reserve clearing (mean $(commas(mean(s[1]["mw"]))) MW, \$$(commas(mean(s[1]["price"])))/MWh)"
        ofinish(fig, sub, "fig1_clearing_points.png", title,
                "Each dot is one hour: total reserves cleared in UC and the UC price (requirement-constraint dual). Curves are " *
                "drawn as the price blocks Sienna optimizes (segment price between breakpoints).\n" * src)
    end

    # ---------------------------------------------------------------------------------------------
    # 2. Cleared reserves by month (mean) with the 5th-95th percentile band
    if !isempty(O)
        fig = ofig(13, 4.9)
        axs = Axis[]
        top = 0.0
        for (j, p) in enumerate(ORDC_PRODUCTS)
            ax = oaxis(fig[1, j]; title = p, xlabel = "Month", ylabel = j == 1 ? "Reserves cleared in UC (MW)" : "",
                       xticks = MONTH_TICKS)
            push!(axs, ax)
            for i in Op[p]
                v = psi[i][p]["mw"]
                lo, hi = monthly(x -> quantile(x, 0.05), v), monthly(x -> quantile(x, 0.95), v)
                band!(ax, 1:12, lo, hi; color = (runcolor(i), 0.12))
                scatterlines!(ax, 1:12, monthly(mean, v); color = runcolor(i), linewidth = 2, markersize = 7, label = names_[i])
                top = max(top, maximum(hi))
            end
            j == 1 && legend_in!(ax, :lb)
        end
        for ax in axs; ylims!(ax, 0, top * 1.08); end
        ofinish(fig, sub, "fig2_cleared_reserves.png", "Year $Y: reserves cleared in UC by month, " * join(names_[O], " vs "),
                "Lines: monthly mean; bands: 5th–95th percentile of hours in the month.\n" * src)
    end

    # ---------------------------------------------------------------------------------------------
    # 3. Price duration curves: Synchronous reserve (UC), energy UC, energy ED
    if !isempty(P)
        fig = ofig(15, 4.9)
        panels = [("Synchronous reserve price, UC", d -> d["Synchronous"] === nothing ? nothing : d["Synchronous"]["price"]),
                  ("Energy price, UC (zone mean)", d -> d["energy_uc"]), ("Energy price, ED (zone mean)", d -> d["energy_ed"])]
        axs = Axis[]
        for (j, (title, f)) in enumerate(panels)
            ax = oaxis(fig[1, j]; title = title, xlabel = "Hours of the year, highest price first",
                       ylabel = j == 1 ? "Price (\$/MWh)" : "", ytickformat = kfmt)
            push!(axs, ax)
            for i in P
                v = f(psi[i]); v === nothing && continue
                v = sort(v; rev = true)
                lines!(ax, 1:8760, v; color = runcolor(i), linewidth = 2, label = "$(names_[i]) (mean \$$(commas(mean(v)))/MWh)")
            end
            xlims!(ax, 0, 8760)
            legend_in!(ax, :rt)
        end
        ylims!(axs[1], 0, nothing)
        etop = maximum(max(maximum(psi[i]["energy_uc"]), maximum(psi[i]["energy_ed"])) for i in P) * 1.05
        for ax in axs[2:3]; ylims!(ax, 0, etop); end
        m = Dict(i => (mean(psi[i]["energy_uc"]), mean(psi[i]["energy_ed"])) for i in P)
        title = "Year $Y: mean energy price UC " * join(["\$" * commas(m[i][1]) for i in P], " vs ") * "; ED " *
                join(["\$" * commas(m[i][2]) for i in P], " vs ") * "/MWh (" * join(names_[P], ", ") * ")"
        both = intersect(Op["Primary"], Op["Synchronous"])                           # runs with both products
        eq = !isempty(both) && all(isapprox(psi[i]["Primary"]["price"], psi[i]["Synchronous"]["price"]; rtol = 1e-5, atol = 1e-8)
                                   for i in both)
        noordc = names_[setdiff(P, Op["Synchronous"])]
        ofinish(fig, sub, "fig3_price_duration.png", title,
                (eq ? "Primary prices equal Synchronous in every hour of the ORDC runs. " : "Primary prices are not shown. ") *
                (isempty(noordc) ? "" : join(noordc, ", ") * " has no Synchronous product. ") *
                "Energy panels share the y range.\n" * src)
    end

    # ---------------------------------------------------------------------------------------------
    # 4. ORDC revenue by technology (price x provision from the PSI store)
    rev = DataFrame(run = String[], product = String[], unit = String[], tech = String[], revenue = Float64[])
    for i in O, p in ORDC_PRODUCTS
        d = psi[i][p]
        d === nothing && continue
        r = vec(sum(d["prov"] .* d["price"]; dims = 1))
        for (u, v) in zip(d["units"], r)
            tok = split(u, "_"); tk = length(tok) > 1 ? String(tok[2]) : u
            push!(rev, (names_[i], p, u, get(tech_of_unit[i], u, get(ORDC_TECH, tk, tk)), v))
        end
    end
    if !isempty(O)
        to_csv(rev, ordc_table("ordc_revenue_by_unit_y$Y.csv"); index = nothing)
        g = combine(groupby(rev, [:tech, :run]), :revenue => (x -> sum(x) / 1e6) => :musd)
        techs = unique(g.tech)
        tab = Dict((t, r) => 0.0 for t in techs, r in names_[O])
        for row in eachrow(g); tab[(row.tech, row.run)] = row.musd; end
        techs = [t for t in techs if maximum(tab[(t, r)] for r in names_[O]) > 0.5]
        sort!(techs; by = t -> -tab[(t, names_[O[end]])])
        fig = ofig(11, 4.9)
        ax = oaxis(fig[1, 1]; ylabel = "Synchronous + Primary revenue (\$M, year $Y)",
                   xticks = (1:length(techs), techs))
        w = 0.8 / length(O)
        for (j, i) in enumerate(O)
            v = [tab[(t, names_[i])] for t in techs]
            barplot!(ax, (1:length(techs)) .+ (j - (length(O) + 1) / 2) * w, v; width = w * 0.95, color = runcolor(i),
                     label = "$(names_[i]) (total \$$(commas(sum(v)))M)")
        end
        legend_in!(ax, :rt)
        match_ok = [(names_[i], p) for i in O, p in ORDC_PRODUCTS if psi[i][p] !== nothing && !ordc_emis_matches(psi[i][p])]
        ofinish(fig, sub, "fig4_ordc_revenue_by_tech.png", "ORDC revenue by technology, year $Y (UC price × UC reserve provision)",
                "Computed from the PSI store. " *
                (isempty(match_ok) ? "EMIS records the same provision (realized reserve_perc_uc has the PSI pattern), so investors receive this revenue." :
                 "EMIS's realized reserve_perc_uc does not match the PSI provision for " *
                 join(["$a $b" for (a, b) in match_ok], ", ") * " (see summary_y$Y.csv).") * "\n" * src)
    end

    # ---------------------------------------------------------------------------------------------
    # 5. Regulation: input requirement vs what Sienna enforced vs shortage
    if !isempty(P)
        fig = ofig(13, 4.9)
        b = psi[P[1]]
        axs = Axis[]
        for (j, p) in enumerate(("Reg_Up", "Reg_Down"))
            ax = oaxis(fig[1, j]; title = p, xlabel = "Month", ylabel = j == 1 ? "MW, monthly mean" : "", xticks = MONTH_TICKS)
            push!(axs, ax)
            scatterlines!(ax, 1:12, monthly(mean, b[p]["input"]); color = ocol(O_INK2), linestyle = :dash, linewidth = 2,
                          markersize = 6, label = "Input requirement (Reserves CSV)")
            scatterlines!(ax, 1:12, monthly(mean, b[p]["req"]); color = ocol(O_INK), linewidth = 2, markersize = 6,
                          label = "Requirement enforced in UC")
            for i in P
                scatterlines!(ax, 1:12, monthly(mean, psi[i][p]["short"]); color = runcolor(i), linewidth = 2, markersize = 6,
                              label = "Shortage, $(names_[i])")
            end
            ylims!(ax, 0, nothing)
            j == 2 && legend_in!(ax, :rc)
        end
        linkyaxes!(axs...)
        ratio = median(filter(isfinite, b["Reg_Up"]["req"] ./ b["Reg_Up"]["input"]))
        sh = Dict(i => count(>(1e-3), psi[i]["Reg_Up"]["short"]) + count(>(1e-3), psi[i]["Reg_Down"]["short"]) for i in P)
        ofinish(fig, sub, "fig5_regulation_requirement.png",
                "Year $Y: Sienna enforces $(round(ratio; digits = 3))× the input regulation requirement (median); short in " *
                join(["$(commas(sh[i])) ($(names_[i]))" for i in P], ", ") * " of 17,520 Reg_Up + Reg_Down hours",
                (abs(ratio - 1) < 1e-3 ? "The input and enforced requirement lines coincide. " : "") *
                "Requirement enforced = RequirementTimeSeriesParameter in the UC store × 100 MW base; equals provision + " *
                "shortage in every hour (constraint binding). Input and enforced requirement from $(names_[P[1]]).\n" * src)
    end

    # ---------------------------------------------------------------------------------------------
    summary = Vector{Pair{String, Any}}[]
    for i in P
        d = psi[i]
        row = Pair{String, Any}["run" => names_[i]]
        for p in ORDC_PRODUCTS
            d[p] === nothing && continue
            x = d[p]
            push!(row, "$(p)_MW_mean" => mean(x["mw"]), "$(p)_price_mean" => mean(x["price"]),
                  "$(p)_hours_price_ge_990" => count(>=(990), x["price"]),
                  "$(p)_emis_unit_hours_gt0" => count(v -> !isnan(v) && v > 1e-9, x["emis_perc"]),
                  "$(p)_psi_unit_hours_gt0" => count(>(1e-6), x["prov"]),
                  "$(p)_emis_matches_psi_pattern" => ordc_emis_matches(x),
                  "$(p)_emis_ratio_max_spread" => ordc_ratio_spread(x))
        end
        for p in ("Reg_Up", "Reg_Down")
            push!(row, "$(p)_input_MW_mean" => mean(d[p]["input"]), "$(p)_price_mean" => mean(d[p]["price"]),
                  "$(p)_req_MW_mean" => mean(d[p]["req"]), "$(p)_short_MW_mean" => mean(d[p]["short"]),
                  "$(p)_hours_short" => count(>(1e-3), d[p]["short"]))
        end
        push!(row, "energy_uc_mean" => mean(d["energy_uc"]), "energy_ed_mean" => mean(d["energy_ed"]),
              "ordc_revenue_musd" => sum(rev.revenue[rev.run .== names_[i]]; init = 0.0) / 1e6)
        push!(summary, row)
    end
    isempty(summary) || to_csv(round_df(rows_df(summary), 4), ordc_table("summary_y$Y.csv"); index = nothing)

    # =============================================================================================
    # All other EMIS outputs of the year (figs 6-10, all_outputs_yN.csv)
    nR = length(runs)
    WB = 0.8 / nR
    OFF(j) = (j - (nR - 1) / 2 - 1) * WB
    hours_idx = MONTHS

    # 6. Every realized price by month (zone mean for energy)
    fig = ofig(15, 8.4)
    panels = [("Energy, UC (day-ahead)", o -> vec(mean(o["energy_uc_z"]; dims = 2))),
              ("Energy, ED (real-time)", o -> vec(mean(o["energy_ed_z"]; dims = 2)))]
    append!(panels, [("$p, UC", (o -> o["rp_$p"])) for p in ("Synchronous", "Primary", "Reg_Up", "Reg_Down")])
    for (k, (title, f)) in enumerate(panels)
        ax = oaxis(fig[(k - 1) ÷ 3 + 1, (k - 1) % 3 + 1]; title = title, xticks = MONTH_TICKS,
                   ylabel = (k - 1) % 3 == 0 ? "Monthly mean price (\$/MWh)" : "")
        top = 0.0
        for i in 1:nR
            v = f(em[i]); mv = monthly(mean, v)
            scatterlines!(ax, 1:12, mv; color = runcolor(i), linewidth = 2, markersize = 6,
                          label = "$(names_[i]) (year mean \$$(commas(mean(v)))/MWh)")
            top = max(top, maximum(mv))
        end
        ylims!(ax, 0, max(top * 1.05 * (1 + 0.12 * nR), 1))
        legend_in!(ax, :lt; labelsize = 7.5)
    end
    ofinish(fig, sub, "fig6_prices_by_month.png", "Year $Y: realized prices by month, " * join(names_, " vs "),
            "EMIS realized_market_data (the prices investors are settled on). Energy: mean of the $(length(em[1]["zones"])) zones. " *
            "Each panel has its own y range; all runs share it. MD prices are not shown.\n" * src)

    # 7. Energy price spikes: zone-hours at the cap by month, and mean ED price by zone
    zones = em[1]["zones"]; nz = length(zones)
    fig = ofig(15, 4.9)
    cnt(o, st) = [sum(sum(o["energy_$(st)_z"][hours_idx .== m, :] .>= o["cap_$st"])) for m in 1:12]
    ymaxc = maximum(maximum(cnt(em[i], st)) for i in 1:nR, st in ("uc", "ed"))
    for (j, st) in enumerate(("uc", "ed"))
        ax = oaxis(fig[1, j]; title = "Zone-hours at the \$10,000/MWh cap, $(uppercase(st))", xlabel = "Month",
                   ylabel = j == 1 ? "Zone-hours per month ($nz zones)" : "", xticks = MONTH_TICKS)
        for i in 1:nR
            c = cnt(em[i], st)
            scatterlines!(ax, 1:12, c; color = runcolor(i), linewidth = 2, markersize = 6, label = "$(names_[i]) ($(commas(sum(c))) zone-hours)")
        end
        ylims!(ax, 0, ymaxc * 1.35 + 1)
        legend_in!(ax, :lt)
    end
    ax = oaxis(fig[1, 3]; title = "ED energy price by zone, year mean", ylabel = "Mean price (\$/MWh)",
               xticks = (1:nz, [titlecase(replace(z, "_" => " ")) for z in zones]), xticklabelrotation = nz > 4 ? π / 4 : 0)
    zt = 0.0
    for i in 1:nR
        zm = vec(mean(em[i]["energy_ed_z"]; dims = 1))
        barplot!(ax, (1:nz) .+ OFF(i), zm; width = WB * 0.95, color = runcolor(i), label = names_[i])
        nz * nR <= 12 && text!(ax, (1:nz) .+ OFF(i), zm; text = ["\$" * commas(v) for v in zm], align = (:left, :center),
                               rotation = π / 2, fontsize = 6.5, color = ocol(O_INK2))    # labels only while they fit
        zt = max(zt, maximum(zm))
    end
    ylims!(ax, 0, zt * 1.3)
    legend_in!(ax, :rt)
    ue = [em[i]["unserved_ed"] for i in 1:nR]
    cz = [count(>=(em[i]["cap_ed"]), em[i]["energy_ed_z"]) for i in 1:nR]
    ofinish(fig, sub, "fig7_energy_price_spikes.png",
            "Year $Y: ED zone-hours at the price cap " * join(commas.(cz), " vs ") * "; unserved energy " *
            join([string(round(v; digits = 2)) for v in ue], " vs ") * " MWh (" * join(names_, ", ") * ")",
            "A zone-hour counts when the zone price is at least \$9,999/MWh. Unserved energy: EMIS energy_voll (ED), summed over " *
            "zones and hours.\n" * src)

    # 8. Generation by technology (ED) and its change vs the first run
    gsum = [combine(groupby(em[i]["units"], :tech), :gen_ed_MWh => (x -> sum(x) / 1e6) => :twh) for i in 1:nR]
    gtech = unique(vcat([g.tech for g in gsum]...))
    gen = Dict((t, i) => 0.0 for t in gtech, i in 1:nR)
    for i in 1:nR, row in eachrow(gsum[i]); gen[(row.tech, i)] = row.twh; end
    gtech = [t for t in gtech if maximum(gen[(t, i)] for i in 1:nR) > 0.005]
    sort!(gtech; by = t -> -gen[(t, nR)])
    fig = ofig(14, 4.9)
    ax = oaxis(fig[1, 1]; title = "Generation by technology", ylabel = "ED generation, year $Y (TWh)",
               xticks = (1:length(gtech), gtech))
    for i in 1:nR
        v = [gen[(t, i)] for t in gtech]
        barplot!(ax, (1:length(gtech)) .+ OFF(i), v; width = WB * 0.95, color = runcolor(i),
                 label = "$(names_[i]) (total $(commas(sum(v); digits = 2)) TWh)")
    end
    legend_in!(ax, :rt)
    if nR > 1
        ax2 = oaxis(fig[1, 2]; title = "Change vs $(names_[1])", xlabel = "Minus $(names_[1]) (GWh)",
                    yticks = (1:length(gtech), gtech), yreversed = true)
        hb = 0.8 / (nR - 1)
        lim = 1.0
        for (j, i) in enumerate(2:nR)
            dv = [(gen[(t, i)] - gen[(t, 1)]) * 1000 for t in gtech]
            barplot!(ax2, (1:length(gtech)) .+ (j - (nR - 2) / 2 - 1) * hb, dv; width = hb * 0.9, color = runcolor(i),
                     direction = :x, label = names_[i])
            lim = max(lim, maximum(abs, dv; init = 0.0) * 1.15)
        end
        vlines!(ax2, [0.0]; color = ocol(O_INK2), linewidth = 0.8)
        xlims!(ax2, -lim, lim)
        nR > 2 && legend_in!(ax2, :rb)
        colsize!(fig.layout, 1, Relative(0.6))
    end
    ofinish(fig, sub, "fig8_generation_mix.png",
            "Year $Y: generation mix, " * join(names_, " vs ") * " (start-up costs " *
            join(["\$" * commas(em[i]["startup"] / 1e6; digits = 1) * "M" for i in 1:nR], " vs ") * ")",
            "ED output = EMIS capacity_factors_ed × unit size, summed over 8,760 hours. Storage is net discharge as recorded by EMIS.\n" * src)

    # 9. Investor revenue by product and technology (EMIS realized_profit for this year)
    pcols = ["profit_$k" for k in ORDC_PROFIT_PRODUCTS]
    prof = [combine(groupby(em[i]["units"], :tech), [c => (x -> sum(x) / 1e6) => c for c in pcols]...) for i in 1:nR]
    pv(i, k, t) = (r = findfirst(==(t), prof[i].tech); r === nothing ? 0.0 : prof[i][r, "profit_$k"])
    shown = [k for k in ORDC_PROFIT_PRODUCTS if maximum(sum(abs, prof[i][!, "profit_$k"]) for i in 1:nR) > 0.5]
    alltech = unique(vcat([p.tech for p in prof]...))
    tot = Dict(t => sum(abs(sum(pv(i, k, t) for k in ORDC_PROFIT_PRODUCTS)) for i in 1:nR) for t in alltech)
    ptech = [t for t in sort(alltech; by = t -> -tot[t]) if tot[t] > 0.5]
    tt = Dict(i => sum(sum(prof[i][!, "profit_$k"]) for k in shown; init = 0.0) for i in 1:nR)
    if !isempty(shown) && !isempty(ptech)
        fig = ofig(3.2 * length(shown) + 1, 5.2)
        for (c, k) in enumerate(shown)
            tv = [sum(prof[i][!, "profit_$k"]) for i in 1:nR]
            ax = oaxis(fig[1, c]; title = (k == "Energy" ? "Energy (net of fuel)" : k) * "\n" *
                       join(["\$" * commas(x) * "M" for x in tv], " / "), xlabel = "\$M",
                       yticks = (1:length(ptech), c == 1 ? ptech : fill("", length(ptech))), yreversed = true, titlesize = 9.5)
            for i in 1:nR
                barplot!(ax, (1:length(ptech)) .+ OFF(i), [pv(i, k, t) for t in ptech]; width = WB * 0.95, color = runcolor(i),
                         direction = :x, label = names_[i])
            end
            vlines!(ax, [0.0]; color = ocol(O_INK2), linewidth = 0.8)
        end
        Legend(fig[2, 1:length(shown)], [PolyElement(color = runcolor(i)) for i in 1:nR], names_; orientation = :horizontal,
               framevisible = false, labelsize = 9, tellheight = true)
        ofinish(fig, sub, "fig9_revenue_by_product.png",
                "Year $Y: realized investor revenue by product, total " * join(["\$" * commas(tt[i]) * "M" for i in 1:nR], " vs ") *
                " (" * join(names_, ", ") * ")",
                "Panel titles: totals in legend order. EMIS realized_profit (checkpoint simulation_data_year_N.h5). Energy = UC price × UC " *
                "output + ED price × (ED − UC output) − fuel cost; reserves = UC price × provision; Capacity = clearing price × " *
                "accepted accredited MW.\n" * src)
    end

    # 10. Investor outlook: expected capacity price from the CEM forecast made at the end of this year
    fig = ofig(8, 4.9)
    ax = oaxis(fig[1, 1]; xlabel = "CEM investment period", ylabel = "Capacity price (\$/MW-day)")
    for i in 1:nR
        e = em[i]["expected"]
        nrow(e) == 0 && continue
        g = sort(combine(groupby(e, :invperiod), :cap_price => (x -> mean(x) / 365) => :v), :invperiod)
        scatterlines!(ax, g.invperiod, g.v; color = runcolor(i), linewidth = 2, markersize = 7, label = names_[i])
    end
    for i in 1:nR
        hlines!(ax, [em[i]["cap_price"] / 365]; color = runcolor(i), linewidth = 1, linestyle = :dot,
                label = "Realized this year, $(names_[i])")
    end
    ylims!(ax, 0, nothing)
    legend_in!(ax, :lb)
    ofinish(fig, sub, "fig10_investor_capacity_outlook.png",
            "Year $Y: capacity price the investors expect (CEM forecast made in sim year $Y)",
            "Investor expected_market_data/scenario_1_year_N.h5, mean over the investors; \$/MW-year ÷ 365. The CEM's expected " *
            "energy and reserve prices and build/retire plans are not shown: their saved values are not in \$/MWh / MW " *
            "(to check in cem.jl).\n" * src)

    # ---------------------------------------------------------------------------------------------
    # All outputs in one long table: metric, unit, one column per run, differences vs the first run
    out = Vector{Pair{String, Any}}[]
    function add(group, metric, unit, f)
        v = [f(em[i]) for i in 1:nR]
        row = Pair{String, Any}["group" => group, "metric" => metric, "unit" => unit]
        append!(row, [names_[i] => v[i] for i in 1:nR])
        for i in 2:nR
            tag = nR == 2 ? "" : "_$(names_[i])_vs_$(names_[1])"
            push!(row, "diff" * tag => v[i] - v[1], "pct" * tag => v[1] != 0 ? (v[i] - v[1]) / abs(v[1]) * 100 : NaN)
        end
        push!(out, row)
    end
    for (st, L) in (("uc", "UC"), ("ed", "ED"))
        add("Energy price", "$L mean (zone mean)", "\$/MWh", o -> mean(o["energy_$(st)_z"]))
        add("Energy price", "$L median", "\$/MWh", o -> median(vec(mean(o["energy_$(st)_z"]; dims = 2))))
        add("Energy price", "$L zone-hours at cap", "count", o -> count(>=(o["cap_$st"]), o["energy_$(st)_z"]))
        for z in 1:nz
            add("Energy price", "$L mean, zone $z", "\$/MWh", o -> mean(o["energy_$(st)_z"][:, z]))
        end
    end
    for p in ORDC_RES_PRODUCTS
        add("Reserve price", "$p UC mean", "\$/MWh", o -> mean(o["rp_$p"]))
        add("Reserve price", "$p UC hours > \$0.01", "count", o -> count(>(0.01), o["rp_$p"]))
        add("Reserve shortage", "$p UC shortage", "MWh", o -> o["rshort_$p"])
    end
    add("Capacity market", "clearing price", "\$/MW-day", o -> o["cap_price"] / 365)
    add("Capacity market", "cleared accredited capacity", "MW",
        o -> sum(o["units"].cap_accepted .* o["units"].maxcap .* coalesce.(replace(o["units"].derating, NaN => 0.0), 0.0)))
    add("Capacity market", "cleared nameplate capacity", "MW", o -> sum(o["units"].cap_accepted .* o["units"].maxcap))
    add("REC / clean energy", "REC price", "\$/MWh", o -> o["rec_price"])
    add("REC / clean energy", "clean energy target achieved (ratio)", "-", o -> o["cet_ratio"])
    add("Reliability", "unserved energy ED", "MWh", o -> o["unserved_ed"])
    add("Reliability", "unserved energy UC", "MWh", o -> o["unserved_uc"])
    add("Reliability", "PRAS EUE (next-year system)", "MWh", o -> o["eue"])
    add("Reliability", "PRAS LOLE (next-year system)", "event-h", o -> o["lole"])
    add("Operations", "start-up costs", "\$M", o -> o["startup"] / 1e6)
    add("Operations", "shut-down costs", "\$M", o -> o["shutdown"] / 1e6)
    add("Operations", "ED generation total", "TWh", o -> sum(o["units"].gen_ed_MWh) / 1e6)
    for t in gtech
        add("Generation ED", t, "GWh", o -> sum(o["units"].gen_ed_MWh[o["units"].tech .== t]; init = 0.0) / 1e3)
    end
    for k in ORDC_PROFIT_PRODUCTS
        add("Investor revenue", k * (k == "Energy" ? " (net of fuel)" : ""), "\$M", o -> sum(o["units"][!, "profit_$k"]) / 1e6)
    end
    for t in ptech
        add("Investor revenue by tech", t * " (all products)", "\$M",
            o -> sum(sum(o["units"][o["units"].tech .== t, c]; init = 0.0) for c in pcols) / 1e6)
    end
    for ph in ("Existing", "Planned", "Queue", "Option", "Retired")
        add("Portfolio (end of year)", "$ph MW", "MW", o -> sum(o["units"].maxcap[o["units"].phase .== ph]; init = 0.0))
    end
    add("Investor outlook (CEM)", "expected capacity price, period 1", "\$/MW-day",
        o -> (e = o["expected"][o["expected"].invperiod .== 1, :]; nrow(e) == 0 ? NaN : mean(e.cap_price) / 365))
    allout = rows_df(out)
    to_csv(allout, ordc_table("all_outputs_y$Y.csv"); index = nothing)
    units = [em[i]["units"] for i in 1:nR]
    for i in 1:nR
        to_csv(hcat(units[i], DataFrame(run = fill(names_[i], nrow(units[i])))),
               ordc_table("units_$(ordc_slug(runs[i]))_y$Y.csv"); index = nothing)
    end
    return (units = units, allout = allout)
end

ordc_store_path_expected(r::OrdcRun, Y) = (cd = dirname(dirname(r.run_dir));
    joinpath(cd, "emis_" * basename(cd) * (Y == 1 ? "" : "-$Y"), "data_store", "simulation_store.h5"))
ordc_slug(r::OrdcRun) = basename(r.run_dir)

"""EMIS's recorded provision (fraction) is positive exactly where the PSI provision is (ordc_vs_base summary check)."""
ordc_emis_matches(x) = all((x["prov"] .> 1e-6) .== (map(v -> !isnan(v) && v > 1e-9, x["emis_perc"])))
"""Largest per-unit spread of PSI MW / EMIS fraction over the hours where both are positive (1 = one unit size)."""
function ordc_ratio_spread(x)
    both = (x["prov"] .> 1e-6) .& map(v -> !isnan(v) && v > 1e-9, x["emis_perc"])
    any(both) || return NaN
    sp = Float64[]
    for u in 1:size(both, 2)
        r = [x["prov"][h, u] / x["emis_perc"][h, u] for h in 1:size(both, 1) if both[h, u]]
        isempty(r) || push!(sp, maximum(r) / minimum(r))
    end
    return isempty(sp) ? NaN : maximum(sp)
end

# ======================================================================================================
"""Horizon figures over the years (horizon.py): h1 build-phase events, h2 operating capacity, h3 market outcomes."""
function plot_ordc_horizon(runs::Vector{OrdcRun}, years::Vector{Int}, per_year)
    nR = length(runs)
    names_ = [r.label for r in runs]
    sub = "horizon"
    src = "Source: end-of-year EMIS checkpoints and realized market data of " *
          join(["$(r.label) ($(basename(r.run_dir)))" for r in runs], ", ") * "."
    ACTIVE = Set(["Queue", "Planned", "Existing"])
    ev = DataFrame(run = String[], year = Int[], event = String[], unit = String[], tech = String[], investor = String[],
                   MW = Float64[], from_phase = String[], to_phase = String[])
    # events come from consecutive end-of-year checkpoints over years[1]..years[end], not only the selected years, so
    # an event is dated in the year it happened even when ordc_years is sparse (e.g. [1, 5, 13])
    y_first, y_last = extrema(years)
    ev_years = collect(y_first:y_last)
    for (i, r) in enumerate(runs)
        u1 = per_year[y_first].units[i]
        prev = Dict{String, String}(row.unit => (row.phase == "Option" ? "Option" : "Existing")
                                    for row in eachrow(u1) if !occursin("_year_", row.unit))
        for y in ev_years
            u = haskey(per_year, y) ? per_year[y].units[i] : ordc_unit_phases(r, y)
            if u === nothing
                println("   Warning: no checkpoint simulation_data_year_$y.h5 for $(r.label): its events are counted in the next year")
                continue
            end
            for row in eachrow(u)
                a, b = get(prev, row.unit, nothing), row.phase
                kind = a === nothing && b in ACTIVE ? "new investment" :
                       a in ("Queue", "Planned") && b == "Existing" ? "online" :
                       a == "Existing" && b == "Retired" ? "retired" :
                       (a === nothing || a in ("Queue", "Planned")) && b == "Retired" ? "cancelled" : nothing
                kind === nothing || push!(ev, (names_[i], y, kind, row.unit, row.tech, row.investor, row.maxcap,
                                               something(a, "-"), b))
            end
            prev = Dict(zip(u.unit, u.phase))
        end
    end
    to_csv(ev, ordc_table("horizon_events.csv"); index = nothing)
    # technology colors: the five decision hues, then distinct neutral shades (same palette as h2)
    alltechs = sort(unique(vcat(ev.tech, [u.tech for y in years for i in 1:nR for u in eachrow(per_year[y].units[i])])))
    extra_h = ["#52514e", "#8a8984", "#b5b4ae", "#2f2e2b", "#d6d5cf"]
    TPAL = Dict(t => haskey(ORDC_TCOL, t) ? ocol(ORDC_TCOL[t]) : (isempty(extra_h) ? ocol(ORDC_OTHER) : ocol(popfirst!(extra_h)))
                for t in sort(alltechs; by = t -> (!haskey(ORDC_TCOL, t), t)))
    tc(t) = TPAL[t]

    # ---- h1: investment and retirement decisions per year
    KINDS = [("new investment", 1, false), ("online", 1, true), ("retired", -1, false), ("cancelled", -1, true)]
    techs = sort(unique(ev.tech); by = t -> (!(t in ORDC_TCOL_ORDER), something(findfirst(==(t), ORDC_TCOL_ORDER), 0), t))
    fig = ofig(16, 6.4)
    W = 0.2
    ymax = ymin = 0.0
    axs = Axis[]
    for (i, nm) in enumerate(names_)
        ax = oaxis(fig[2, i]; xticks = (ev_years, ["Year $y" for y in ev_years]), xgridvisible = false,
                   ylabel = i == 1 ? "MW nameplate (+ invest / online, − retire / cancel)" : "",
                   xticklabelrotation = length(ev_years) > 8 ? π / 4 : 0)
        Label(fig[1, i], nm; halign = :left, font = :bold, color = runcolor(i), tellwidth = false)
        push!(axs, ax)
        e = ev[ev.run .== nm, :]
        for (k, (kind, sgn, light)) in enumerate(KINDS)
            x = Float64.(ev_years) .+ (k - 2.5) * (W + 0.02)
            base = zeros(length(x))
            for t in techs
                v = [sum(e.MW[(e.year .== y) .& (e.event .== kind) .& (e.tech .== t)]; init = 0.0) for y in ev_years] .* sgn
                any(!=(0), v) || continue
                barplot!(ax, x, v; offset = base, width = W, color = light ? lighten(tc(t), 0.5) : tc(t),
                         strokecolor = light ? ocol(O_INK2) : :white, strokewidth = light ? 0.6 : 1)
                base .+= v
            end
            for (xi, bv) in zip(x, base)
                bv == 0 && continue
                text!(ax, xi, bv; text = commas(abs(bv)), rotation = π / 2, fontsize = 6.5, color = ocol(O_INK2),
                      align = bv > 0 ? (:left, :center) : (:right, :center), offset = (0, bv > 0 ? 2 : -2))
            end
            ymax, ymin = max(ymax, maximum(base; init = 0.0)), min(ymin, minimum(base; init = 0.0))
        end
        hlines!(ax, [0.0]; color = ocol(O_INK2), linewidth = 0.8)
    end
    for ax in axs; ylims!(ax, ymin * 1.6 - 100, ymax * 1.6 + 100); end
    linkyaxes!(axs...)
    elems = Any[PolyElement(color = tc(t)) for t in techs]
    append!(elems, [PolyElement(color = :white, strokecolor = ocol(O_INK2), strokewidth = 1),
                    PolyElement(color = lighten(ocol(O_MUTED), 0.5), strokecolor = ocol(O_INK2), strokewidth = 0.6)])
    Legend(fig[3, 1:nR], elems, vcat(techs, ["solid: new investment (+) / retirement (−)", "light: online (+) / cancelled from queue (−)"]);
           orientation = :horizontal, framevisible = false, labelsize = 8.5, tellheight = true)
    nI = [sum(ev.MW[(ev.run .== nm) .& (ev.event .== "new investment")]; init = 0.0) for nm in names_]
    nX = [sum(ev.MW[(ev.run .== nm) .& (ev.event .== "retired")]; init = 0.0) for nm in names_]
    ofinish(fig, sub, "h1_investment_retirement_events.png",
            "Investment and retirement decisions by year — new investment " * join(commas.(nI), " / ") * " MW, retired " *
            join(commas.(nX), " / ") * " MW (" * join(names_, " / ") * ")",
            "Each year: four bars = new investment decisions (project enters the queue), projects coming online, retirements of " *
            "operating units, cancellations of queued projects. Bars stacked by technology; labels = bar total in MW. Unit list in " *
            "tables/ordc/horizon_events.csv.\n" * src)

    # ---- h2: operating capacity by technology
    cap = vcat([begin
                    u = per_year[y].units[i]
                    g = combine(groupby(u[u.phase .== "Existing", :], :tech), :maxcap => sum => :MW)
                    insertcols!(g, :run => names_[i], :year => y)
                end for i in 1:nR for y in years]...)
    to_csv(cap, ordc_table("horizon_capacity.csv"); index = nothing)
    ct = sort(unique(cap.tech); by = t -> -maximum(cap.MW[cap.tech .== t]))
    pal = Dict{String, Any}(t => tc(t) for t in ct)          # same colors as h1
    capv(i, y, t) = sum(cap.MW[(cap.run .== names_[i]) .& (cap.year .== y) .& (cap.tech .== t)]; init = 0.0)
    top = maximum(sum(capv(i, y, t) for t in ct) for i in 1:nR, y in years) * 1.08
    fig = ofig(17, 6.0)
    for i in 1:nR
        ax = oaxis(fig[1, i]; title = names_[i], titlecolor = runcolor(i), xgridvisible = false,
                   xticks = (years, ["Y$y" for y in years]), ylabel = i == 1 ? "Operating capacity at end of year (MW nameplate)" : "")
        base = zeros(length(years))
        for t in ct
            v = [capv(i, y, t) for y in years]
            barplot!(ax, years, v; offset = base, width = 0.7, color = pal[t], strokecolor = :white, strokewidth = 1)
            base .+= v
        end
        text!(ax, years, base; text = commas.(base), align = (:center, :bottom), fontsize = 6.5, color = ocol(O_INK2),
              offset = (0, 2))
        ylims!(ax, 0, top)
    end
    Legend(fig[1, nR + 1], [PolyElement(color = pal[t]) for t in ct], ct, "Technology"; framevisible = false, labelsize = 8,
           titlesize = 8)
    if nR > 1
        yl = years[end]
        ax = oaxis(fig[1, nR + 2]; title = "Year $yl: difference vs $(names_[1])", xlabel = "MW",
                   yticks = (1:length(ct), ct), ygridvisible = false)
        hb = 0.8 / (nR - 1)
        for (j, i) in enumerate(2:nR)
            dv = [capv(i, yl, t) - capv(1, yl, t) for t in ct]
            barplot!(ax, (1:length(ct)) .+ (j - (nR - 2) / 2 - 1) * hb, dv; width = hb * 0.9, color = runcolor(i),
                     direction = :x, label = "$(names_[i]) − $(names_[1])")
        end
        vlines!(ax, [0.0]; color = ocol(O_INK2), linewidth = 0.8)
        legend_in!(ax, :rb; labelsize = 7.5)
    end
    tl = [sum(capv(i, years[end], t) for t in ct) for i in 1:nR]
    ofinish(fig, sub, "h2_operating_capacity_by_tech.png",
            "Operating capacity by technology, end of each year — Year $(years[end]) total " * join(commas.(tl), " / ") *
            " MW (" * join(names_, " / ") * ")",
            "Units in build phase Existing at the end of each year (option and queued projects excluded).\n" * src)

    # ---- h3: key market outcomes over the horizon
    METRICS = [("Energy price", "UC mean (zone mean)", "UC energy price, mean", "\$/MWh"),
               ("Energy price", "ED mean (zone mean)", "ED energy price, mean", "\$/MWh"),
               ("Energy price", "ED zone-hours at cap", "ED zone-hours at the price cap", "zone-hours"),
               ("Capacity market", "clearing price", "Capacity clearing price", "\$/MW-day"),
               (nothing, "investor revenue", "Investor revenue, all products", "\$M"),
               ("REC / clean energy", "clean energy target achieved (ratio)", "Clean-energy target achieved", "ratio"),
               ("Generation ED", "Wind", "Wind generation (ED)", "GWh"),
               ("Operations", "start-up costs", "Start-up costs", "\$M")]
    mt = DataFrame(year = Int[], metric = String[], unit = String[], run = String[], value = Float64[])
    for y in years
        a = per_year[y].allout
        for (g, m, lab, dunit) in METRICS
            if g === nothing
                sel = a[a.group .== "Investor revenue", :]
                vals = [sum(Float64.(coalesce.(sel[!, nm], NaN))) for nm in names_]
                unit = nrow(sel) > 0 ? sel.unit[1] : dunit
            else
                sel = a[(a.group .== g) .& (a.metric .== m), :]
                vals = [nrow(sel) > 0 ? Float64(coalesce(sel[1, nm], NaN)) : NaN for nm in names_]
                unit = nrow(sel) > 0 ? sel.unit[1] : dunit   # metric absent this year: the default unit
            end
            for (i, nm) in enumerate(names_); push!(mt, (y, lab, string(unit), nm, vals[i])); end
        end
    end
    to_csv(mt, ordc_table("horizon_metrics.csv"); index = nothing)
    fig = ofig(17, 8.6)
    for (k, (_, _, lab, _)) in enumerate(METRICS)
        s = mt[mt.metric .== lab, :]
        ax = oaxis(fig[(k - 1) ÷ 4 + 1, (k - 1) % 4 + 1]; title = lab, ylabel = isempty(s.unit) ? "" : s.unit[1],
                   xticks = (years, ["Y$y" for y in years]), titlesize = 10)
        for (i, nm) in enumerate(names_)
            v = sort(s[s.run .== nm, :], :year)
            scatterlines!(ax, v.year, v.value; color = runcolor(i), linewidth = 2, markersize = 7, label = nm)
        end
        ylims!(ax, 0, nothing)
        startswith(lab, "Clean") && hlines!(ax, [1.0]; color = ocol(O_MUTED), linewidth = 0.8, linestyle = :dash)
        k == 1 && legend_in!(ax, :lt; labelsize = 8.5)
    end
    ofinish(fig, sub, "h3_market_outcomes_by_year.png",
            "Market outcomes over the horizon: " * join(names_, " vs "),
            "Values per sim year from tables/ordc/all_outputs_yN.csv. Investor revenue = sum of realized revenue over all products " *
            "(energy net of fuel). Clean-energy dashed line = target met.\n" * src)
end

"""viz stage: ORDC comparison of the plotted runs that have a run_dir, for the years in ordc_years."""
function plot_ordc()
    c = cfg()
    plot_ordc_runs([OrdcRun(l, d) for (l, d) in c.ordc_runs], c.ordc_years)
end
