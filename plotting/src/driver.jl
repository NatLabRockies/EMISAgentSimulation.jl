# Port of EMISPlotting/viz.py (input checks, .xlsx scan, switch dispatch) and the ra_viz.py entry.

function timed(f, label)
    t0 = time()
    f()
    return time() - t0
end

"""viz.py: run every plotting stage whose switch is on."""
function run_viz(args::Vector{String} = String[])
    c = init!(args)
    subset_checks = [
        (prcgen_results_list, "prcgen_results_list", all_results_list, "all_results_list"),
        (npv_by_tech_results_list, "npv_by_tech_results_list", all_results_list, "all_results_list"),
        (npv_by_investor_results_list, "npv_by_investor_results_list", all_results_list, "all_results_list"),
        (rrp_results_list, "rrp_results_list", all_results_list, "all_results_list"),
        (sc_results_list, "sc_results_list", all_results_list, "all_results_list"),
        (c.scenarios_list, "scenarios_list", c.all_scenarios_list, "all_scenarios_list"),
        (cap_results_list, "cap_results_list", all_results_list, "all_results_list"),
        (gen_results_list, "gen_results_list", all_results_list, "all_results_list"),
        (ra_results_list, "ra_results_list", all_results_list, "all_results_list"),
    ]
    println("\n>>>>> Running input validation checks <<<<<\n")
    t0 = time()
    for (sub, subn, sup, supn) in subset_checks
        check_subset(sub, subn, sup, supn)
    end
    println("Checks passed. ($(round(time() - t0; digits = 2))s)")

    # The Python converts leftover .xlsx results (from the pre-CSV post-processing) to .csv here and deletes the
    # .xlsx. This port has no Excel reader: it stops and names the files instead.
    println("\n>>>>> Checking for .xlsx files to convert to .csv <<<<<\n")
    for scen in c.all_scenarios_list
        scen_dir = joinpath(c.root_dir, scen)
        if isdir(scen_dir)
            xl = [f for f in readdir(scen_dir) if isfile(joinpath(scen_dir, f)) && endswith(f, "xlsx") &&
                  any(p -> startswith(f, p), all_xlsx2csv_list)]
            isempty(xl) || error("$(scen_dir) holds .xlsx results ($(join(xl, ", "))): convert them with the Python " *
                                 "plotting (GS_EMIS_packages_AAYAD/EMISPlotting/viz.py) or rerun the CSV post-processing")
        else
            println("$scen_dir not found !!!")
        end
    end
    println("Finished xlsx->csv conversion check.")

    stages = [
        ("Zonal Price and Generation", GSw_prcgen == 1, plot_zonal_price_and_generation),
        ("Capacity Price", GSw_cap_price == 1, plot_capacity_price),
        ("Realized Revenues by Technology", GSw_npv_tech == 1, () -> plot_npv_by_tech(false)),
        ("Realized Revenues by Technology (First Stage Only)", GSw_npv_tech_first_stage == 1, () -> plot_npv_by_tech(true)),
        ("Realized Revenues by Investor", GSw_npv_inv == 1, () -> plot_npv_by_investor(false)),
        ("Realized Revenues by Investor (First Stage Only)", GSw_npv_inv_first_stage == 1, () -> plot_npv_by_investor(true)),
        ("Realized Revenues by Product", GSw_npv_rrp == 1, () -> plot_npv_by_product(false)),
        ("Realized Revenues by Product (First Stage Only)", GSW_npv_rrp_first_stage == 1, () -> plot_npv_by_product(true)),
        ("Annualized Cashflows", GSW_annual_cashflows == 1, () -> plot_annual_cashflows(false)),
        ("Annualized Cashflows (First Stage Only)", GSW_annual_cashflows_first_stage == 1, () -> plot_annual_cashflows(true)),
        ("Annual Cashflows by Tech", GSW_annual_cashflows_tech == 1, () -> plot_annual_cashflows_by_tech(false)),
        ("Annual Cashflows by Tech (First Stage Only)", GSW_annual_cashflows_tech_first_stage == 1,
         () -> plot_annual_cashflows_by_tech(true)),
        ("Total System Cost", GSw_sc == 1, () -> plot_system_cost(false)),
        ("Total System Cost (First Stage Only)", Gsw_sc_first_stage == 1, () -> plot_system_cost(true)),
        ("Capacity", GSw_cap == 1, plot_capacity),
        ("Generation", GSw_gen == 1, plot_generation),
        ("Resource Adequacy", GSw_ra == 1, plot_resource_adequacy),
        ("ORDC Comparison", GSw_ordc == 1 && !isempty(c.ordc_runs), plot_ordc),
    ]
    for (name, enabled, f) in stages
        log_stage(name, enabled)
        if enabled
            dt = timed(f, name)
            println("[$name done in $(round(dt; digits = 1))s]")
        end
    end
    println("\n", "="^70, "\nAll stages complete.\n", "="^70)
end

"""ra_viz.py"""
function run_ra_viz(args::Vector{String} = String[])
    init!(args)
    plot_pras_shortfall()
end
