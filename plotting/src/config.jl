# Port of EMISPlotting/viz_config.py: command-line flags, directories, user switches, lists and name/color/label maps.
# The Python module parses sys.argv at import; here `init!(args)` parses the same flags and fills `CFG`, which the
# plotting functions read through `cfg()`. With no flags the hard-coded defaults below are used, as in the Python.

# ---------------------------------
# --------- User Switches ---------
# ---------------------------------
const GSw_prcgen = 1                  # '1' plot generation and price, '0' do not plot
const GSw_prcgen_hourly = 0           # '1' plot 8760 results, '0' do not plot 8760 results
const GSw_prcgen_priceduration = 1    # '1' plot national mean price (works only with GSw_prcgen = 1)

const GSw_npv_tech = 1
const GSw_npv_inv = 1
const GSw_npv_rrp = 1
const GSw_sc = 1
const Gsw_sc_first_stage = 1
const GSw_cap = 1
const GSw_gen = 1
const GSw_ra = 1
const GSw_cap_price = 0
const GSw_ordc = 1                    # '1' ORDC comparison figures (src/ordc.jl) of the cases with a run_dir

const GSw_npv_tech_first_stage = 1
const GSw_npv_inv_first_stage = 1
const GSW_npv_rrp_first_stage = 1
const GSW_annual_cashflows = 1
const GSW_annual_cashflows_tech = 1
const GSW_annual_cashflows_first_stage = 1
const GSW_annual_cashflows_tech_first_stage = 1

const GSw_year = 1                    # '1' sum all years, 'XXXX' only plot year XXXX

# price spikes switches: work only with GSw_prcgen = 1
const GSw_prcgen_spikes = 1
const GSw_hours_before_spike = 15
const GSw_hours_after_spike = 14
const GSw_scen_spikes_base = "LDES_only_w_Multi-Day"
const GSw_ms_spikes_base = "Multi-Day"
const GSw_scen_spikes_scen = "LDES_only_wo_Multi-Day"
const GSw_ms_spikes_scen = "Day-Ahead"
const GSw_prcgen_spikes_tech = "Long Duration Energy Storage"
const GSw_prcgen_spikes_cutoff_year = 2029
const GSw_stacked_dispatch = 0        # defined in the Python, used nowhere

const GSw_res_tag = "(res) "

# ---------------------------------
# ---------- User Inputs ----------
# ---------------------------------
const months_list = ["Jan", "Feb", "March", "April", "May", "June", "July", "Aug", "Sept", "Oct", "Nov", "Dec"]

const all_investors_list = ["investor1", "investor2", "investor3", "investor4"]

# list of all technologies (in alphabetic order!)
const all_techs_list = ["BA", "CC", "CT", "GT", "HY", "LDES", "NU_ST", "PVe", "RE_CT", "ST", "WT", "IC"]
const all_techs_csv_list = ["ba", "cc", "ct", "gt", "hy", "ldes", "nust", "pv", "rect", "st", "wt", "ic"]

const markets_list = ["ed", "md", "uc"]

const all_costs_list = ["investment", "queue", "O_n_M", "fuel", "carbon", "start_up", "shut_down", "lost_load",
                        "insufficient_reserve"]

const all_revs_list = ["Reg_Down", "Inertia", "Flex_Down", "Primary", "Flex_Up", "Synchronous", "CarbonTax", "Energy",
                       "REC", "Reg_Up", "Capacity", "Uplift"]

const DEFAULT_SCENARIOS = [
    "20250310_no_sdes_High_RECT_Static_ORDC_RA_Cap_wo_md_storff_High_RPS_20260705_1305",
    "20250310_no_sdes_High_RECT_Static_ORDC_RA_Cap_wo_md_storff_High_RPS_20260709_1632",
]
const DEFAULT_SCENARIO_NAMES = ["No ORDC", "ORDC"]

const all_results_list = ["gen_output_by_type_year", "neue", "lole", "total_cap_by_year", "investment_cap_by_year",
    "retire_cap_by_year", "derated_cap_by_year", "Total_Cost", "realized_revenues_by_tech", "cost_by_tech",
    "realized_revenues_by_investor", "cost_by_investor", "realized_revenues_by_product", "price_by_hour_md",
    "gen_output_by_type_hour_md", "price_by_hour_ed", "gen_output_by_type_hour_ed", "price_by_hour_uc",
    "gen_output_by_type_hour_uc", "reserve_output_by_type_hour_ed", "reserve_output_by_type_hour_md",
    "reserve_output_by_type_hour_uc", "pras_results", "annual_cashflows"]

const all_xlsx2csv_list = ["neue", "lole", "gen_output_by_type_year", "total_cap_by_year", "investment_cap_by_year",
                           "retire_cap_by_year", "derated_cap_by_year"]

const prcgen_results_list = ["price_by_hour_md", "gen_output_by_type_hour_md", "price_by_hour_ed",
    "gen_output_by_type_hour_ed", "price_by_hour_uc", "gen_output_by_type_hour_uc", "reserve_output_by_type_hour_ed",
    "reserve_output_by_type_hour_md", "reserve_output_by_type_hour_uc"]
const npv_by_tech_results_list = ["realized_revenues_by_tech", "cost_by_tech"]
const npv_by_investor_results_list = ["realized_revenues_by_investor", "cost_by_investor"]
const rrp_results_list = ["realized_revenues_by_product"]
const sc_results_list = ["Total_Cost"]
const cap_results_list = ["total_cap_by_year", "investment_cap_by_year", "retire_cap_by_year", "derated_cap_by_year"]
# column of post-processing's capacity_by_year.csv holding each capacity result
const cap_by_year_column = Dict("total_cap_by_year" => "total_mw", "investment_cap_by_year" => "investment_mw",
                                "retire_cap_by_year" => "retirement_mw", "derated_cap_by_year" => "derated_mw")
const gen_results_list = ["gen_output_by_type_year"]
const ra_results_list = ["neue", "lole"]
const pras_results_list = ["pras_results"]
const annual_cashflows_list = ["annual_cashflows"]
const annual_cashflows_by_tech = ["cost_revenue_uplift_by_tech"]

# mappings (Python: map_* DataFrames; lookups there take the first matching row)
const map_results_out = Dict(
    "neue" => "neue", "lole" => "lole", "gen_output_by_type_year" => "gen_output_by_type_year",
    "total_cap_by_year" => "total_cap_by_year", "investment_cap_by_year" => "investment_cap_by_year",
    "retire_cap_by_year" => "retire_cap_by_year", "derated_cap_by_year" => "derated_cap_by_year",
    "Total_Cost" => "Total_Cost", "realized_revenues_by_tech" => "npv_by_tech", "cost_by_tech" => "npv_by_tech",
    "realized_revenues_by_investor" => "npv_by_investor", "cost_by_investor" => "npv_by_investor",
    "realized_revenues_by_product" => "realized_revenues_by_product",
    "price_by_hour_ed" => "price_and_generation_by_hour_ed", "gen_output_by_type_hour_ed" => "price_and_generation_by_hour_ed",
    "price_by_hour_md" => "price_and_generation_by_hour_md", "gen_output_by_type_hour_md" => "price_and_generation_by_hour_md",
    "price_by_hour_uc" => "price_and_generation_by_hour_uc", "gen_output_by_type_hour_uc" => "price_and_generation_by_hour_uc",
    "reserve_output_by_type_hour_ed" => "reserve_output_by_type_hour",
    "reserve_output_by_type_hour_md" => "reserve_output_by_type_hour",
    "reserve_output_by_type_hour_uc" => "reserve_output_by_type_hour",
    "pras_results" => "shortfall", "annual_cashflows" => "annual_cashflows",
    "cost_revenue_uplift_by_tech" => "annual_cashflows_by_tech")

const map_ylabel_out = Dict(
    "neue" => "NEUE [ppm]", "lole" => "LOLE [h/yr]", "gen_output_by_type_year" => "Generation [MWh]",
    "total_cap_by_year" => "Capacity [MW]", "investment_cap_by_year" => "Capacity [MW]",
    "retire_cap_by_year" => "Capacity [MW]", "derated_cap_by_year" => "Capacity [MW]", "Total_Cost" => "Cost [\$]",
    "npv_by_tech" => "Cash Flows [\$]", "npv_by_investor" => "Cash Flows [\$]",
    "realized_revenues_by_product" => "Revenues [\$]",
    "price_and_generation_by_hour_ed" => "Economic Dispatch Stage: Price and Generation",
    "price_and_generation_by_hour_md" => "Multi-Day Stage: Price and Generation",
    "price_and_generation_by_hour_uc" => "Day-Ahead Stage: Price and Generation",
    "reserve_output_by_type_hour_ed" => "Economic Dispatch: Reserves Procurement",
    "reserve_output_by_type_hour_md" => "Multi-Day Stage: Reserves Procurement",
    "reserve_output_by_type_hour_uc" => "Day-Ahead Stage: Reserves Procurement",
    "npv_by_investor_grouped_stacked" => "Cash Flows [\$ Billions]", "pras_results" => "Year",
    "annual_cashflows" => "Cash Flows [\$ Billions]", "annual_cashflows_by_tech" => "Cash Flows [\$ Billions]")

const map_title_out = Dict(
    "neue" => "Resource Adequacy: Net Expected Unserved Energy (NEUE)",
    "lole" => "Resource Adequacy: Loss of Load Expectation (LOLE)",
    "gen_output_by_type_year" => "Generation: By Technology",
    "total_cap_by_year" => "Total Capacity", "investment_cap_by_year" => "Capacity Investments",
    "retire_cap_by_year" => "Retired Capacity", "derated_cap_by_year" => "Derated Capacity",
    "Total_Cost" => "Average Annual System Cost",
    "npv_by_tech" => "Cumulative Cash Flows by Technology", "npv_by_investor" => "Cumulative Cash Flows by Investor",
    "realized_revenues_by_product" => "Realized Revenues by Product",
    "price_and_generation_by_hour_ed" => "Economic Dispatch: National Wholesale Price and Generation",
    "price_and_generation_by_hour_md" => "Multi-Day Stage: National Wholesale Price and Generation",
    "price_and_generation_by_hour_uc" => "Day-Ahead Stage: National Wholesale Price and Generation",
    "npv_by_investor_grouped_stacked" => "Cumulative Cash Flows by Investor",
    "pras_results" => "Shortfall (MW)",
    "annual_cashflows" => "Annual Cash Flows by Year", "annual_cashflows_by_tech" => "Annual Cash Flows by Year")

# map_name_tech
const tech_rename = Dict(zip(all_techs_list,
    ["SDES", "Gas-CC", "Gas-CT", "Gas-T", "Hydro", "LDES", "Nuclear", "PV", "RE-CT", "Coal", "Wind", "IC"]))
const tech_csv_to_tech = Dict(zip(all_techs_csv_list, all_techs_list))

const sorted_name_tech = ["Coal", "Nuclear", "Gas-CC", "Gas-CT", "RE-CT", "IC", "Hydro", "Wind", "PV", "LDES", "SDES"]
# map_color_tech: order follows sorted_name_tech
const map_color_tech = Pair{String, String}[
    "Coal" => "#000000", "Nuclear" => "#964B00", "Gas-CC" => "#748cab", "Gas-CT" => "#7644c3", "RE-CT" => "#90ee90",
    "IC" => "#003f75", "Hydro" => "#0000ff", "Wind" => "#0096ff", "PV" => "#ffa500", "LDES" => "#8b0000",
    "SDES" => "#ffc0cb"]

const inv_rename = Dict(zip(all_investors_list, ["Investor 1", "Investor 2", "Investor 3", "Investor 4"]))

const cost_rename = Dict(zip(all_costs_list,
    ["Investment", "Queue", "O&M", "Fuel", "Carbon", "Start Up", "Shut Down", "Lost Load", "Insufficient Reserve"]))

const sorted_name_cost = ["Investment", "Queue", "O&M", "Fuel", "Carbon", "Start Up + Shut Down", "Lost Load",
                          "Insufficient Reserve"]
const map_color_cost = Pair{String, String}[
    "Investment" => "#124559", "Queue" => "#a6cee3", "O&M" => "#1f78b4", "Fuel" => "#7a0177", "Carbon" => "#77bfa3",
    "Start Up + Shut Down" => "#fec44f", "Lost Load" => "#cb181d", "Insufficient Reserve" => "#ffff33"]

const rev_rename_names = ["Regulation Down", "Inertia", "Flexibility Down", "Primary", "Flexibility Up", "Synchronous",
                          "Carbon Tax", "Energy", "REC", "Regulation Up", "Capacity", "Uplift"]
const rev_rename = Dict(zip(all_revs_list, rev_rename_names))
const map_color_rev = Pair{String, String}[a => b for (a, b) in zip(rev_rename_names,
    ["#e41a1c", "#377eb8", "#ffffb3", "#9a031e", "#984ea3", "#4daf4a", "#35978f", "#9c92a3", "#fb8b24", "#322a20",
     "#bf4342", "#ffe74c"])]

# npv colors are combined rev + cost
const map_color_npv = vcat(map_color_cost, map_color_rev)

const market_rename = Dict("ed" => "Economic Dispatch", "md" => "Multi-Day", "uc" => "Day-Ahead")

# matplotlib's default color cycle (pandas uses it when no colors are given)
const MPL_CYCLE = ["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728", "#9467bd", "#8c564b", "#e377c2", "#7f7f7f", "#bcbd22",
                   "#17becf"]

# first color of a name in a (name => color) list, as `df[df.col == name]['color'].values[0]`
function lookup_color(map::Vector{Pair{String, String}}, name)
    for (k, v) in map
        k == name && return v
    end
    throw(KeyError(name))
end
color_names(map::Vector{Pair{String, String}}) = first.(map)
color_values(map::Vector{Pair{String, String}}) = last.(map)

# ---------------------------------
# ------ Command-line flags -------
# ---------------------------------
Base.@kwdef mutable struct Config
    results_dir_flag::Bool = false
    plot_dir_flag::Bool = false
    runs_flag::Bool = false
    root_dir::String = "/projects/gmlcmarkets/Phase2_EMIS_Analysis/GS_AAYAD/Output_processing/Results"
    plot_dir::String = ""
    fig_formats::Vector{String} = ["png"]
    fig_dpi::Int = 300
    num_years::Int = 15
    num_years_flag::Bool = false
    all_years_list::Vector{String} = String[]
    all_scenarios_list::Vector{String} = String[]
    scenarios_list::Vector{String} = String[]
    scenario_rename::Vector{Pair{String, String}} = Pair{String, String}[]   # map_name_scenario (scenario => rename)
    years_scale::Dict{String, Int} = Dict{String, Int}()                     # years_by_scenario
    ordc_runs::Vector{Tuple{String, String}} = Tuple{String, String}[]        # (label, run_dir) of plotted cases with a run_dir
    ordc_years::Vector{Int} = Int[]                                          # sim years of the ORDC figures
    share_axes::Bool = true                  # per-run figures (cash flows, capacity, generation by year): same y range
end

const CFG = Ref{Config}()
cfg() = CFG[]

const USAGE = """
EMIS plotting (reads post-processing CSV output). All optional; none = the defaults in config.jl.
  --config FILE       settings YAML (results_dir, cases, num_years, plot_dir, formats, dpi); the cases CSV it names
                      lists the runs. Flags below override the YAML; --runs overrides its cases CSV.
  --results-dir DIR   post-processing output folder holding one subfolder per run
  --runs R [R ...]    run subfolders to plot
  --labels L [L ...]  display name per run, in --runs order (default: the run names)
  --num-years N       years to plot (and the divisor of the average annual system cost)
  --plot-dir DIR      where figures go (default: <results-dir>/plots_20260915)
  --formats F         comma-separated figure formats: png, pdf, svg (default: png)
  --dpi N             figure resolution (default: 300)
  --ordc-years Y      sim years of the ORDC figures: all (default: 1..num-years), none, or e.g. 1,5,13 / 1-13
  --share-axes B      true (default): the per-run figures of one kind (annual cash flows, capacity and generation by
                      year) share one y range so runs can be compared; false: each figure scales to its own data
See plotting/README.md and plotting/templates/ for the YAML and CSV formats."""

# argparse.parse_known_args equivalent: known flags take values (--runs/--labels: one or more, up to the next --flag);
# anything else is ignored.
function parse_cli(args::Vector{String})
    opts = Dict{String, Vector{String}}()
    known = ("--config", "--results-dir", "--runs", "--labels", "--num-years", "--plot-dir", "--formats", "--dpi",
             "--ordc-years", "--share-axes")
    i = 1
    while i <= length(args)
        a = args[i]
        if a in ("-h", "--help")
            println(USAGE); exit(0)
        end
        key, inline = occursin('=', a) ? (split(a, '='; limit = 2)...,) : (a, nothing)
        if key in known
            vals = String[]
            if inline !== nothing
                push!(vals, String(inline))
            elseif key in ("--runs", "--labels")
                while i + 1 <= length(args) && !startswith(args[i + 1], "--")
                    push!(vals, args[i + 1]); i += 1
                end
            elseif i + 1 <= length(args)
                push!(vals, args[i + 1]); i += 1
            end
            isempty(vals) && error("argument $key: expected a value")
            opts[String(key)] = vals
        end
        i += 1
    end
    return opts
end

# ---------------------------------
# --- Settings YAML + cases CSV ---
# ---------------------------------
"""One row of the cases CSV."""
struct PlotCase
    run::String                       # run folder under results_dir
    label::String                     # display name (map_name_scenario)
    plot::Bool                        # false: listed (all_scenarios_list) but not plotted (scenarios_list)
    cost_years::Union{Nothing, Int}   # divisor of the average annual system cost (years_by_scenario); nothing = num_years
    run_dir::Union{Nothing, String}   # the run's raw results folder (<case>/Results/<run>) for the ORDC figures; nothing = none
end

const YAML_KEYS = Dict("results_dir" => "--results-dir", "plot_dir" => "--plot-dir", "num_years" => "--num-years",
                       "formats" => "--formats", "dpi" => "--dpi", "ordc_years" => "--ordc-years",
                       "share_axes" => "--share-axes")
const CASE_COLUMNS = ["run", "label", "plot", "cost_years", "run_dir"]

resolve_path(base, p) = abspath(joinpath(base, expanduser(string(p))))   # relative paths: relative to the YAML file

"""Settings YAML -> (the same option dict the flags give, the cases of its cases CSV or nothing)."""
function load_settings(path::AbstractString)
    isfile(path) || error("settings file not found: $path")
    y = YAML.load_file(path)
    y === nothing && (y = Dict())
    y isa AbstractDict || error("$path: expected key: value settings")
    allowed = vcat(sort(collect(keys(YAML_KEYS))), ["cases"])
    unknown = setdiff(string.(keys(y)), allowed)
    isempty(unknown) || error("$path: unknown setting(s) $(join(unknown, ", ")); allowed: $(join(allowed, ", "))")
    base = dirname(abspath(path))
    opts = Dict{String, Vector{String}}()
    for (k, flag) in YAML_KEYS
        v = get(y, k, nothing)
        v === nothing && continue
        v = k in ("formats", "ordc_years") ? (v isa AbstractVector ? join(string.(v), ",") : string(v)) :
            k in ("results_dir", "plot_dir") ? resolve_path(base, v) : string(v)
        opts[flag] = [v]
    end
    cases_file = get(y, "cases", nothing)
    cases = cases_file === nothing ? nothing : load_cases(resolve_path(base, cases_file))
    return opts, cases
end

function parse_flag(v, what)
    s = lowercase(strip(v))
    s in ("true", "yes", "y", "1") && return true
    s in ("false", "no", "n", "0") && return false
    error("$what: expected true/false, got '$v'")
end

"""Cases CSV: header row, one run per row. Columns: run (required), label, plot, cost_years, run_dir (optional;
a relative run_dir is relative to the CSV).
Lines starting with # are comments."""
function load_cases(path::AbstractString)
    isfile(path) || error("cases file not found: $path")
    df = CSV.read(path, DataFrame; types = String, comment = "#", stripwhitespace = true, normalizenames = false)
    cols = names(df)
    "run" in cols || error("$path: needs a 'run' column (has: $(join(cols, ", ")))")
    unknown = setdiff(cols, CASE_COLUMNS)
    isempty(unknown) || error("$path: unknown column(s) $(join(unknown, ", ")); allowed: $(join(CASE_COLUMNS, ", "))")
    given(r, c) = c in cols && !ismissing(r[c]) && !isempty(r[c])
    cases = PlotCase[]
    for (i, r) in enumerate(eachrow(df))
        where_ = "$path data row $i"
        given(r, "run") || error("$where_: empty run")
        run = String(r["run"])
        label = given(r, "label") ? String(r["label"]) : run
        plot = given(r, "plot") ? parse_flag(r["plot"], "$where_ plot") : true
        cy = nothing
        if given(r, "cost_years")
            cy = tryparse(Int, r["cost_years"])
            cy === nothing && error("$where_: cost_years must be an integer, got '$(r["cost_years"])'")
        end
        rd = given(r, "run_dir") ? resolve_path(dirname(abspath(path)), r["run_dir"]) : nothing
        rd === nothing || isdir(rd) || error("$where_: run_dir not found: $rd")
        push!(cases, PlotCase(run, label, plot, cy, rd))
    end
    isempty(cases) && error("$path: no cases")
    for (what, v) in (("run", [c.run for c in cases]), ("label", [c.label for c in cases]))
        dup = unique([x for x in v if count(==(x), v) > 1])
        isempty(dup) || error("$path: duplicate $what(s): $(join(dup, ", "))")
    end
    any(c -> c.plot, cases) || error("$path: no case has plot = true")
    return cases
end

function init!(args::Vector{String} = String[])
    opts = parse_cli(args)
    cases = nothing
    source = "defaults in config.jl"
    if haskey(opts, "--config")
        cfgfile = abspath(opts["--config"][1])
        yopts, cases = load_settings(cfgfile)
        opts = merge(yopts, opts)                         # flags override the YAML
        source = cfgfile
    end
    c = Config()
    runs = get(opts, "--runs", nothing)
    labels = get(opts, "--labels", nothing)
    if labels !== nothing && (runs === nothing || length(labels) != length(runs))
        println(stderr, USAGE); error("--labels needs --runs, one label per run")
    end
    if runs !== nothing && cases !== nothing
        println("Note: --runs given, the cases CSV of $source is not used")
        cases = nothing
    end
    fmts = get(opts, "--formats", ["png"])[1]
    c.fig_formats = [lstrip(strip(f), '.') for f in split(fmts, ",") if !isempty(strip(f))]
    bad = setdiff(c.fig_formats, ["png", "pdf", "svg"])
    isempty(bad) || error("formats: CairoMakie writes png, pdf and svg, not $(join(bad, ", "))")
    c.fig_dpi = parse(Int, get(opts, "--dpi", ["300"])[1])
    sa = lowercase(get(opts, "--share-axes", ["true"])[1])
    sa in ("true", "false") || error("share_axes: expected true or false, got $sa")
    c.share_axes = sa == "true"

    # directories
    if haskey(opts, "--results-dir")
        c.results_dir_flag = true
        c.root_dir = abspath(opts["--results-dir"][1])
    end
    c.plot_dir = joinpath(c.root_dir, "plots_20260915")
    if haskey(opts, "--plot-dir")
        c.plot_dir_flag = true
        c.plot_dir = abspath(opts["--plot-dir"][1])
    end
    mkpath(c.plot_dir)

    # years
    if haskey(opts, "--num-years")
        c.num_years_flag = true
        c.num_years = parse(Int, opts["--num-years"][1])
    end
    c.all_years_list = [string(x) for x in 1:c.num_years]
    default_scale = c.num_years_flag ? c.num_years : 19

    # scenarios
    if cases !== nothing
        c.runs_flag = true
        c.all_scenarios_list = [k.run for k in cases]
        c.scenarios_list = [k.run for k in cases if k.plot]
        c.scenario_rename = [k.run => k.label for k in cases]
        c.years_scale = Dict(k.run => something(k.cost_years, default_scale) for k in cases)
    else
        c.all_scenarios_list = copy(DEFAULT_SCENARIOS)
        c.scenarios_list = copy(DEFAULT_SCENARIOS)
        if runs !== nothing
            c.runs_flag = true
            c.all_scenarios_list = copy(runs)
            c.scenarios_list = copy(runs)
        end
        renames = runs === nothing ? DEFAULT_SCENARIO_NAMES : (labels === nothing ? runs : labels)
        length(renames) == length(c.all_scenarios_list) ||
            error("map_name_scenario: $(length(c.all_scenarios_list)) scenarios but $(length(renames)) names")
        c.scenario_rename = [s => String(r) for (s, r) in zip(c.all_scenarios_list, renames)]
        c.years_scale = Dict(s => default_scale for s in c.all_scenarios_list)
    end
    # ORDC figures: plotted cases with a run_dir (cases CSV only), years from --ordc-years
    if cases !== nothing
        c.ordc_runs = [(k.label, k.run_dir) for k in cases if k.plot && k.run_dir !== nothing]
    end
    c.ordc_years = parse_years(get(opts, "--ordc-years", ["all"])[1], c.num_years)
    # plotting reads only post-processed output: every plotted run needs its folder in results_dir
    missing_runs = [s for s in c.scenarios_list if !isdir(joinpath(c.root_dir, s))]
    isempty(missing_runs) || error("not post-processed (no folder in results_dir $(c.root_dir)): " *
                                   join(missing_runs, ", ") * ". Run post-processing first.")
    for s in setdiff(c.all_scenarios_list, c.scenarios_list)
        isdir(joinpath(c.root_dir, s)) || println("Warning: run folder not found (not plotted): $(joinpath(c.root_dir, s))")
    end
    println("Settings: $source\n  results_dir = $(c.root_dir)\n  plot_dir    = $(c.plot_dir)\n  num_years   = $(c.num_years)",
            "\n  formats     = $(join(c.fig_formats, ",")) at $(c.fig_dpi) dpi",
            "\n  ORDC        = ", isempty(c.ordc_runs) ? "no run_dir in the cases CSV" :
                                 "$(length(c.ordc_runs)) run(s), years $(join(c.ordc_years, ","))", "\n  runs:")
    for s in c.all_scenarios_list
        println("    $s  =>  \"$(scenario_name_in(c, s))\"", s in c.scenarios_list ? "" : "  (not plotted)",
                "  cost divisor $(c.years_scale[s])")
    end
    CFG[] = c
    return c
end

"""ordc_years value: all (1..num_years), none, or a list of years and ranges ("1,5,10-13")."""
function parse_years(v::AbstractString, num_years::Int)
    v = lowercase(strip(v))
    v == "all" && return collect(1:num_years)
    v in ("none", "") && return Int[]
    ys = Int[]
    for part in split(v, ",")
        part = strip(part)
        if occursin('-', part)
            a, b = parse.(Int, split(part, '-'))
            append!(ys, a:b)
        else
            push!(ys, parse(Int, part))
        end
    end
    bad = filter(y -> !(1 <= y <= num_years), ys)
    isempty(bad) || error("ordc_years: $(join(bad, ", ")) outside 1..num_years ($num_years)")
    return sort(unique(ys))
end

scenario_name_in(c::Config, scen) = (for (s, r) in c.scenario_rename; s == scen && return r; end; throw(KeyError(scen)))
# map_name_scenario lookups
scenario_name(scen) = scenario_name_in(cfg(), scen)
scenario_map() = Dict(cfg().scenario_rename)
