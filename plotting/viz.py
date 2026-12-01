# ---------------------------------
# ------------- Notes -------------
# ---------------------------------

# $-year: 2016


# ---------------------------------
# ----------- Packages ------------
# ---------------------------------
# import necessary packages
import matplotlib.pyplot as plt
import pandas as pd
import numpy as np
import os, math, time
import matplotlib.font_manager as fm
from viz_config import *
from viz_utils import *
# ---------------------------------
# ------------ Checks -------------
# ---------------------------------
# checks to run: (subset list, subset name, superset list, superset name)
subset_checks = [
    (prcgen_results_list, 'prcgen_results_list', all_results_list, 'all_results_list'),
    (npv_by_tech_results_list, 'npv_by_tech_results_list', all_results_list, 'all_results_list'),
    (npv_by_investor_results_list, 'npv_by_investor_results_list', all_results_list, 'all_results_list'),
    (rrp_results_list, 'rrp_results_list', all_results_list, 'all_results_list'),
    (sc_results_list, 'sc_results_list', all_results_list, 'all_results_list'),
    (scenarios_list, 'scenarios_list', all_scenarios_list, 'all_scenarios_list'),
    (cap_results_list, 'cap_results_list', all_results_list, 'all_results_list'),
    (gen_results_list, 'gen_results_list', all_results_list, 'all_results_list'),
    (ra_results_list, 'ra_results_list', all_results_list, 'all_results_list'),
]

print("\n>>>>> Running input validation checks <<<<<\n")
t0 = time.perf_counter()
for subset_list, subset_name, superset_list, superset_name in subset_checks:
    check_subset(subset_list, subset_name, superset_list, superset_name)
print(f"Checks passed. ({time.perf_counter()-t0:.2f}s)")

# change files from .xlsx to .csv's if needed
print("\n>>>>> Checking for .xlsx files to convert to .csv <<<<<\n")
t0 = time.perf_counter()
for scen in all_scenarios_list:
    t_scen = time.perf_counter()
    scen_dir = os.path.join(root_dir,scen)
    if os.path.exists(scen_dir):
        filenames = os.listdir(scen_dir)
        print(f"   -- Scanning {len(filenames)} files for .xlsx->.csv conversion: scenario={scen} ({time.perf_counter()-t_scen:.2f}s to list dir) --")
        for filename in filenames:
            file_path = os.path.join(scen_dir, filename)

            for file in all_xlsx2csv_list:
                if os.path.isfile(file_path) and filename.startswith(file) and filename.endswith('xlsx'):
                    t_conv = time.perf_counter()
                    new_filename = filename.replace('xlsx', 'csv')
                    new_file_path = os.path.join(scen_dir, new_filename)
                    df_convert = pd.read_excel(file_path, header=None, index_col=None)
                    df_convert.to_csv(new_file_path, index=False, header=False)
                    os.remove(file_path)
                    print(f" -- Converted: {file_path} -> {new_file_path} ({time.perf_counter()-t_conv:.2f}s) -- \n")
    else:
        print(f"{scen_dir} not found !!!")
print(f"Finished xlsx->csv conversion check. ({time.perf_counter()-t0:.2f}s)")
# ---------------------------------
# ------------- Code --------------
# ---------------------------------
# ------------ Zonal prices and generation  ------------
log_stage("Zonal Price and Generation", GSw_prcgen == 1)
if GSw_prcgen == 1:
    plot_zonal_price_and_generation()
log_stage("Capacity Price", GSw_cap_price == 1)
if GSw_cap_price == 1:
    plot_capacity_price()
# ------------ Realized revenues by technology ------------
#   - Technology-level net revenues, revenue sufficiency (y:net revenues of annual investment cost in $/kW-yr, x:generation technology; bars by scenario)
log_stage("Realized Revenues by Technology", GSw_npv_tech == 1)
if GSw_npv_tech == 1:
    plot_npv_by_tech(first_stage=False)
# ------------ Realized revenues by technology for the first stage only ------------
#   - Technology-level net revenues, revenue sufficiency (y:net revenues of annual investment cost in $/kW-yr, x:generation technology; bars by scenario)
log_stage("Realized Revenues by Technology (First Stage Only)", GSw_npv_tech_first_stage == 1)
if GSw_npv_tech_first_stage == 1:
    plot_npv_by_tech(first_stage=True)
# ------------ Relized revenues by investor ------------
#   - Revenues (or prices) by investor (y:...,x:scenario; color by reserve+energy+capacity)
#   - Total system costs (y:cost, c:scenario; color by cost type)
log_stage("Realized Revenues by Investor", GSw_npv_inv == 1)
if GSw_npv_inv == 1:
    plot_npv_by_investor(first_stage=False)
# ------------ Realized revenues by investor for first market stage only ------------
#   - Revenues (or prices) by investor (y:...,x:scenario; color by reserve+energy+capacity)
#   - Total system costs (y:cost, c:scenario; color by cost type)
log_stage("Realized Revenues by Investor (First Stage Only)", GSw_npv_inv_first_stage == 1)
if GSw_npv_inv_first_stage == 1:
    plot_npv_by_investor(first_stage=True)
# ------------ Realized revenues by product ------------
#   - Revenues (or prices) by market product (y:...,x:scenario; color by reserve+energy+capacity)
#   - Total system costs (y:cost, c:scenario; color by cost type)
log_stage("Realized Revenues by Product", GSw_npv_rrp == 1)
if GSw_npv_rrp == 1:
    plot_npv_by_product(first_stage=False)
# ------------ Realized revenues by product for first market stage only------------
#   - Revenues (or prices) by market product (y:...,x:scenario; color by reserve+energy+capacity)
#   - Total system costs (y:cost, c:scenario; color by cost type)
log_stage("Realized Revenues by Product (First Stage Only)", GSW_npv_rrp_first_stage == 1)
if GSW_npv_rrp_first_stage == 1:
    plot_npv_by_product(first_stage=True)
# ------------ Annualized Cashflows ------------
#   - Revenues (or prices) by year (y:...,x:year; color by reserve+energy+capacity)
#   - Total system costs (y:cost, c:year; color by cost type)
log_stage("Annualized Cashflows", GSW_annual_cashflows == 1)
if GSW_annual_cashflows == 1:
    plot_annual_cashflows(first_stage=False)
# ------------ Annualized Cashflows for first market stage only ------------
#   - Revenues (or prices) by year (y:...,x:year; color by reserve+energy+capacity)
#   - Total system costs (y:cost, c:year; color by cost type)
log_stage("Annualized Cashflows (First Stage Only)", GSW_annual_cashflows_first_stage == 1)
if GSW_annual_cashflows_first_stage == 1:
    plot_annual_cashflows(first_stage=True)
############ Annual cashflow plots by tech ############################
log_stage("Annual Cashflows by Tech", GSW_annual_cashflows_tech == 1)
if GSW_annual_cashflows_tech == 1:
    plot_annual_cashflows_by_tech(first_stage=False)
############ Annual cashflow plots by tech for first stage only ############################
log_stage("Annual Cashflows by Tech (First Stage Only)", GSW_annual_cashflows_tech_first_stage == 1)
if GSW_annual_cashflows_tech_first_stage == 1:
    plot_annual_cashflows_by_tech(first_stage=True)
# ------------ Total system cost ------------
#   - Total system costs (y:cost, c:scenario; color by cost type)
log_stage("Total System Cost", GSw_sc == 1)
if GSw_sc == 1:
    plot_system_cost(first_stage=False)
# ------------ Total system cost for first stage ------------
#   - Total system costs (y:cost, c:scenario; color by cost type)
log_stage("Total System Cost (First Stage Only)", Gsw_sc_first_stage == 1)
if Gsw_sc_first_stage == 1:
    plot_system_cost(first_stage=True)
# ------------ Capacity ------------
# Installed capacity, retirements, and annual generation (y:..., x:scenario; color by generation technology)
log_stage("Capacity", GSw_cap == 1)
if GSw_cap == 1:
    plot_capacity()
# ------------ Generation ------------
# Installed capacity, retirements, and annual generation (y:..., x:scenario; color by generation technology)
log_stage("Generation", GSw_gen == 1)
if GSw_gen == 1:
    plot_generation()
# ------------ Resource Adequacy ------------
# Resource adequacy metrics, i.e., NEUE, LOLE (y:NEUE-ppm,x:year; lines by scenario)
log_stage("Resource Adequacy", GSw_ra == 1)
if GSw_ra == 1:
    plot_resource_adequacy()

print(f"\n{'='*70}\nAll stages complete.\n{'='*70}")
# ---------------------------------
# -------------- End --------------
# ---------------------------------
