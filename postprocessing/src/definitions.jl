# Resource types
# ST: Steam Turbine
# NU_ST: Nuclear Steam Turbine
# CC: Gas Combined Cycle
# CT: Gas Combustion Turbine
# RE_CT: Renewable Energy Combustion Turbine
# HY: Hydroelectric
# WT: Wind Turbine
# PVe: PV Solar
# BA: Battery
# GT: Geothermal
# LDES: Long Duration Energy Storage
const RESOURCE_TYPES = ["ST", "NU_ST", "CC", "CT", "RE_CT", "HY", "WT", "PVe", "BA", "GT", "LDES"]

const num_hours = 8760
const num_zones = 8
const sys_discount_rate = 0.06
# num_years = 11
# capacity_forward_years: no longer a constant (it was 3 here). Read it per run with
# EIS.get_capacity_forward_years(simulation): forward_years of <case>/markets_data/Capacity.csv when the run has a
# capacity market, else 1, the value the simulation itself uses (src/investment_simulation.jl).
