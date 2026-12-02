"""
Shared configuration for viz.py / viz_utils.py: directories, user switches,
user inputs, and mapping dataframes. Split out so plotting functions living in
viz_utils.py can resolve these as module globals regardless of which script
(viz.py or something else) drives them.
"""
import pandas as pd
import os
import argparse

# ---------------------------------
# ------ Command-line flags -------
# ---------------------------------
# With no flags the settings in this file are used as before. Flags override them:
#   --results-dir DIR   post-processing output folder holding one subfolder per run (was root_dir)
#   --runs R [R ...]    run subfolders to plot (all_scenarios_list and scenarios_list)
#   --labels L [L ...]  display name per run, in --runs order (map_name_scenario); default: the run names
#   --num-years N       years to plot (all_years_list, and the divisor of the average annual system cost)
#   --plot-dir DIR      where figures go (default: <results-dir>/plots_20260915)
#   --formats F         comma-separated figure formats, e.g. png,pdf (default: png,pdf)
#   --dpi N             figure resolution (default: 300)
_parser = argparse.ArgumentParser(description="EMIS plotting (reads post-processing CSV output)")
_parser.add_argument("--results-dir")
_parser.add_argument("--runs", nargs="+")
_parser.add_argument("--labels", nargs="+")
_parser.add_argument("--num-years", type=int)
_parser.add_argument("--plot-dir")
_parser.add_argument("--formats", default="png,pdf")
_parser.add_argument("--dpi", type=int, default=300)
cli, _ = _parser.parse_known_args()   # known-only so the module also imports inside Jupyter
if cli.labels is not None and (cli.runs is None or len(cli.labels) != len(cli.runs)):
    _parser.error("--labels needs --runs, one label per run")

fig_formats = [f.strip().lstrip(".") for f in cli.formats.split(",") if f.strip()]
fig_dpi = cli.dpi

# ---------------------------------
# -------- Directories ------------
# ---------------------------------
root_dir = "/projects/gmlcmarkets/Phase2_EMIS_Analysis/GS_AAYAD/Output_processing/Results"
plot_dir = "plots_20260915"
if cli.results_dir is not None:
    root_dir = os.path.abspath(cli.results_dir)
# directory of figures/plots (output directory): Check if it exists, otherwise create it
plot_dir = os.path.join(root_dir, plot_dir)     
if cli.plot_dir is not None:
    plot_dir = os.path.abspath(cli.plot_dir)
if not os.path.exists(plot_dir):
    os.makedirs(plot_dir)

# ---------------------------------
# --------- User Switches ---------
# ---------------------------------
GSw_prcgen = 1                 # '1' plot generation and price, '0' do not plot 
GSw_prcgen_hourly = 0           # '1' plot 8760 results, '0' do not plot 8760 results
GSw_prcgen_priceduration = 1    # '1' plot national mean price, '0' do not plot: 
                                # Note: Works only with GSw_prcgen = 1 !

GSw_npv_tech = 1                # '1' plot the net present value by technology, '0' do not plot 
GSw_npv_inv = 1                 # '1' plot the net present value by investor, '0' do not plot 
GSw_npv_rrp = 1                 # '1' plot the net present value by product, '0' do not plot 
GSw_sc = 1                      # '1' plot system cost, '0' do not plot
Gsw_sc_first_stage = 1         # '1' plot system cost for the first market stage only, i.e md for with multi-day and uc for without multi-day '0' do not plot 
GSw_cap = 1                     # '1' plot capacity-related plots, '0' do not plot 
GSw_gen = 1                     # '1' plot generation-related plots, '0' do not plot 
GSw_ra = 1                      # '1' plot resource adequacy-related plots, '0' do not plot
GSw_cap_price = 0               # '1' plot capacity price, '0' do not plot

GSw_npv_tech_first_stage = 1    # '1' plot the net present value by technology for the first market stage only, i.e md for with multi-day and uc for without multi-day '0' do not plot 
GSw_npv_inv_first_stage = 1     # '1' plot the net present value by investor for the first market stage only, i.e md for with multi-day and uc for without multi-day '0' do not plot
GSW_npv_rrp_first_stage = 1     # '1' plot the net present value by product for the first market stage only, i.e md for with multi-day and uc fir without multi-day '0' do not plot
GSW_annual_cashflows = 1        # '1' plot the net present value by product by year, '0' do not plot
GSW_annual_cashflows_tech = 1   # '1' plot the net present value by product by year for each technology type, '0' do not plot
GSW_annual_cashflows_first_stage = 1 # '1' plot the net present value by product by year for each technology type for the first market stage only, i.e md for with multi-day and uc for without multi-day '0' do not plot
GSW_annual_cashflows_tech_first_stage = 1 # '1' plot the net present value by product by year for each technology type for the first market stage only, i.e md for with multi-day and uc for without multi-day '0' do not plot

GSw_year = 1                 # '1' sum all years, 'XXXX' only plot year XXXX

# price spikes switches: Work only with GSw_prcgen = 1 !
GSw_prcgen_spikes = 1                                  # '#' plot generation and price for the # highest price peaks, '0' do not plot generation+price peaks 
GSw_hours_before_spike = 15                             # for price spike plots, choose the number of years before a price spike to be plotted
GSw_hours_after_spike = 14                              # for price spike plots, choose the number of years before a price spike to be plotted
GSw_scen_spikes_base = 'LDES_only_w_Multi-Day'          # baseline scenario for the detection of price spikes
GSw_ms_spikes_base = 'Multi-Day'                        # baseline market stage for custom plot
GSw_scen_spikes_scen = 'LDES_only_wo_Multi-Day'         # alternative scenario in custom plot 
GSw_ms_spikes_scen = 'Day-Ahead'                        # alternative scenario market stage for custom plot
GSw_prcgen_spikes_tech = 'Long Duration Energy Storage' # Generation technology to use for plotting the price spikes
GSw_prcgen_spikes_cutoff_year = 2029                    # cutoff year to start looking for price spikes
GSw_stacked_dispatch = 0                                # plpt stacked generation and price plots for price spike periods for each scenario. Uses Economic dispatch as the market stage.
                     
# 
GSw_res_tag = '(res) '                                  # tag added to reserves procurement by technology to distinguish reserves them from generation

# ---------------------------------
# ---------- User Inputs ----------
# ---------------------------------
num_years = cli.num_years if cli.num_years is not None else 15
all_years_list = [str(x) for x in list(range(1,num_years+1,1))] # list of all years
all_hours_list = [str(x) for x in list(range(1,8761,1))] # list of all hours
months_list = ['Jan', 'Feb', 'March', 'April', 'May', 'June', 'July', 'Aug', 'Sept', 'Oct', 'Nov', 'Dec'] # timestamps
map_months_days = pd.DataFrame({'month': months_list,
                                  'days': [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
                                })
ts = []
for month in months_list:
    days = map_months_days.loc[map_months_days.month == month, 'days'].iloc[0]    
    for day in range(1,days+1,1):
        for hour in range(0,24,1):
            ts_hour = month + " " +str(day) + ", " + str(hour) + ":00"
            ts.append(ts_hour)

# list of all investors
all_investors_list = ['investor1','investor2','investor3','investor4']

# list of all technologies (in alphabetic order!)
all_techs_list = ['BA','CC','CT','GT','HY','LDES','NU_ST','PVe','RE_CT','ST','WT', 'IC']
all_techs_csv_list = ['ba','cc','ct','gt','hy','ldes','nust','pv','rect','st','wt', 'ic']

# list of all market stages
markets_list=['ed','md','uc']

# list of all costs
all_costs_list = ['investment','queue','O_n_M','fuel','carbon','start_up','shut_down','lost_load','insufficient_reserve']

# list of all revenues/markets
all_revs_list = ['Reg_Down','Inertia','Flex_Down','Primary', 'Flex_Up', 'Synchronous','CarbonTax','Energy','REC','Reg_Up', 'Capacity', 'Uplift']

# list of all scenarios
all_scenarios_list =[
                     "20250310_no_sdes_High_RECT_Static_ORDC_RA_Cap_wo_md_storff_High_RPS_20260705_1305",
                     "20250310_no_sdes_High_RECT_Static_ORDC_RA_Cap_wo_md_storff_High_RPS_20260709_1632",
                    #  "20260712_curved_ORDC_High_RPS_20260712_1604",
                     ]                                                 

# # list of scenarios to be plotted
scenarios_list =[
                "20250310_no_sdes_High_RECT_Static_ORDC_RA_Cap_wo_md_storff_High_RPS_20260705_1305",
                "20250310_no_sdes_High_RECT_Static_ORDC_RA_Cap_wo_md_storff_High_RPS_20260709_1632",
                # "20260712_curved_ORDC_High_RPS_20260712_1604",
                ]
if cli.runs is not None:
    all_scenarios_list = list(cli.runs)
    scenarios_list = list(cli.runs)


# list of all model results
all_results_list = ['gen_output_by_type_year','neue','lole','total_cap_by_year','investment_cap_by_year','retire_cap_by_year','derated_cap_by_year','Total_Cost',
                    'realized_revenues_by_tech','cost_by_tech','realized_revenues_by_investor','cost_by_investor','realized_revenues_by_product',
                    'price_by_hour_md','gen_output_by_type_hour_md','price_by_hour_ed','gen_output_by_type_hour_ed','price_by_hour_uc','gen_output_by_type_hour_uc',
                    'reserve_output_by_type_hour_ed','reserve_output_by_type_hour_md','reserve_output_by_type_hour_uc', 'pras_results', 'annual_cashflows'
                    ]            

# list of files that we need to change from .xlsx to .csv
all_xlsx2csv_list = ['neue','lole','gen_output_by_type_year',
                     'total_cap_by_year','investment_cap_by_year','retire_cap_by_year','derated_cap_by_year',
                    ]            

# list of model results to be plotted
prcgen_results_list = ['price_by_hour_md','gen_output_by_type_hour_md','price_by_hour_ed','gen_output_by_type_hour_ed','price_by_hour_uc','gen_output_by_type_hour_uc',
                       'reserve_output_by_type_hour_ed','reserve_output_by_type_hour_md','reserve_output_by_type_hour_uc']                                                                                                                            
npv_by_tech_results_list = ['realized_revenues_by_tech','cost_by_tech']                                                                                                                            
npv_by_investor_results_list = ['realized_revenues_by_investor','cost_by_investor']                                                                                                                            
rrp_results_list = ['realized_revenues_by_product']                                                                                                                            
sc_results_list = ['Total_Cost']                                                                                                                            
cap_results_list = ['total_cap_by_year','investment_cap_by_year','retire_cap_by_year','derated_cap_by_year']
gen_results_list = ['gen_output_by_type_year']
ra_results_list = ['neue','lole']
pras_results_list = ['pras_results']
annual_cashflows_list = ['annual_cashflows']
annual_cashflows_by_tech = ['cost_revenue_uplift_by_tech']

# mappings
map_results_out = pd.DataFrame({'result':['neue','lole','gen_output_by_type_year','total_cap_by_year','investment_cap_by_year','retire_cap_by_year','derated_cap_by_year','Total_Cost','realized_revenues_by_tech','cost_by_tech','realized_revenues_by_investor','cost_by_investor','realized_revenues_by_product',
                                          'price_by_hour_ed','gen_output_by_type_hour_ed','price_by_hour_md','gen_output_by_type_hour_md','price_by_hour_uc','gen_output_by_type_hour_uc',
                                          'reserve_output_by_type_hour_ed','reserve_output_by_type_hour_md','reserve_output_by_type_hour_uc', 'pras_results', 'annual_cashflows', 'cost_revenue_uplift_by_tech'],
                                   'out':['neue','lole','gen_output_by_type_year','total_cap_by_year','investment_cap_by_year','retire_cap_by_year','derated_cap_by_year','Total_Cost','npv_by_tech','npv_by_tech','npv_by_investor','npv_by_investor','realized_revenues_by_product',
                                          'price_and_generation_by_hour_ed','price_and_generation_by_hour_ed','price_and_generation_by_hour_md','price_and_generation_by_hour_md','price_and_generation_by_hour_uc','price_and_generation_by_hour_uc',
                                          'reserve_output_by_type_hour','reserve_output_by_type_hour','reserve_output_by_type_hour', 'shortfall', 'annual_cashflows', 'annual_cashflows_by_tech']})

map_ylabel_out = pd.DataFrame({'out':['neue','lole','gen_output_by_type_year','total_cap_by_year','investment_cap_by_year','retire_cap_by_year','derated_cap_by_year','Total_Cost','npv_by_tech','npv_by_investor','realized_revenues_by_product','price_and_generation_by_hour_ed','price_and_generation_by_hour_md','price_and_generation_by_hour_uc',
                                      'reserve_output_by_type_hour_ed','reserve_output_by_type_hour_md','reserve_output_by_type_hour_uc', 'npv_by_investor_grouped_stacked', 'pras_results', 'annual_cashflows', 'annual_cashflows_by_tech'],
                               'ylabel':['NEUE [ppm]','LOLE [h/yr]','Generation [MWh]','Capacity [MW]','Capacity [MW]','Capacity [MW]','Capacity [MW]','Cost [$]','Cash Flows [$]','Cash Flows [$]','Revenues [$]','Economic Dispatch Stage: Price and Generation','Multi-Day Stage: Price and Generation','Day-Ahead Stage: Price and Generation',
                               'Economic Dispatch: Reserves Procurement', 'Multi-Day Stage: Reserves Procurement','Day-Ahead Stage: Reserves Procurement', 'Cash Flows [$ Billions]', 'Year', 'Cash Flows [$ Billions]',  'Cash Flows [$ Billions]']})

map_title_out = pd.DataFrame({'out':['neue','lole',
                                     'gen_output_by_type_year',
                                     'total_cap_by_year','investment_cap_by_year','retire_cap_by_year','derated_cap_by_year',
                                     'Total_Cost',
                                     'npv_by_tech','npv_by_investor','realized_revenues_by_product',
                                     'price_and_generation_by_hour_ed','price_and_generation_by_hour_md','price_and_generation_by_hour_uc',
                                     'npv_by_investor_grouped_stacked',
                                     'pras_results',
                                     'annual_cashflows',
                                     'annual_cashflows_by_tech'
                                     ],
                                 'title':['Resource Adequacy: Net Expected Unserved Energy (NEUE)','Resource Adequacy: Loss of Load Expectation (LOLE)',
                                          'Generation: By Technology',
                                          'Total Capacity','Capacity Investments','Retired Capacity','Derated Capacity',
                                          'Average Annual System Cost',
                                          'Cummulative Cash Flows by Technology','Cummulative Cash Flows by Investor','Realized Revenues by Product',
                                          'Economic Dispatch: National Wholesale Price and Generation','Multi-Day Stage: National Wholesale Price and Generation','Day-Ahead Stage: National Wholesale Price and Generation',
                                          'Cummulative Cash Flows by Investor',
                                          'Shortfall (MW)',
                                          'Cummulative Cash Flows by Year',
                                          'Cummulative Cash Flows by Year'
                                          ]})

map_name_scenario = pd.DataFrame({'scenario': all_scenarios_list,
                                  'rename':[
                                            'No ORDC',
                                            'ORDC',
                                            # 'Curved ORDC'
                                    ] if cli.runs is None else list(cli.labels or cli.runs)})

map_name_tech = pd.DataFrame({'tech': all_techs_list,
                              'csv': all_techs_csv_list, 
                              'rename':['SDES','Gas-CC','Gas-CT','Gas-T','Hydro','LDES','Nuclear','PV','RE-CT','Coal','Wind', 'IC']})

sorted_name_tech = ['Coal','Nuclear','Gas-CC','Gas-CT','RE-CT', 'IC', 'Hydro','Wind','PV','LDES','SDES']
# aggregate 'Gas-T' into 'GAS-CT' when plotting

# color order needs to follow the order in sorted_name_tech
map_color_tech = pd.DataFrame({'tech':sorted_name_tech,
                               'color':['#000000','#964B00','#748cab','#7644c3','#90ee90', '#003f75', '#0000ff','#0096ff','#ffa500','#8b0000', '#ffc0cb']
                                #  drop color for 'GAS-T' '#9455f4'    
                              })

map_name_inv = pd.DataFrame({'inv': all_investors_list,
                             'rename':['Investor 1','Investor 2','Investor 3','Investor 4']})

map_name_cost = pd.DataFrame({'cost': all_costs_list,
                              'rename':['Investment','Queue','O&M','Fuel','Carbon','Start Up','Shut Down','Lost Load','Insufficient Reserve'] 
                                })

# sum start up and shut down columns in plotting
sorted_name_cost = ['Investment','Queue','O&M','Fuel','Carbon','Start Up + Shut Down','Lost Load','Insufficient Reserve'] 
# color needs to follow order in all_costs_list
map_color_cost = pd.DataFrame({'cost': sorted_name_cost,
                              'color' : ['#124559', '#a6cee3', '#1f78b4', '#7a0177', '#77bfa3', '#fec44f', '#cb181d', '#ffff33']
                              })
map_name_rev = pd.DataFrame({'rev': all_revs_list,
                              'rename':['Regulation Down','Inertia','Flexibility Down','Primary','Flexibility Up', 'Synchronous', 'Carbon Tax','Energy','REC','Regulation Up', 'Capacity', 'Uplift'] 
                            })
# color needs to follow order in all_revs_list
map_color_rev = pd.DataFrame({'rev': map_name_rev['rename'].tolist(),
                              'color': ['#e41a1c', '#377eb8', '#ffffb3', '#9a031e', '#984ea3', '#4daf4a', '#35978f', '#9c92a3', '#fb8b24', '#322a20', '#bf4342', '#ffe74c']
                              })

# npv colors are combined rev + cost
map_color_npv = pd.DataFrame({'npv': sorted_name_cost + map_name_rev['rename'].tolist(),
                              'color': map_color_cost['color'].tolist() + map_color_rev['color'].tolist()
                            }) 

map_name_market = pd.DataFrame({'market': markets_list,
                                  'rename':[
                                            'Economic Dispatch',
                                            'Multi-Day',
                                            'Day-Ahead'
                                            ]})

# number of years modeled in each scenario
years_by_scenario = pd.DataFrame({'scenario': all_scenarios_list,
                                  'scale':[19 if cli.num_years is None else num_years] * len(all_scenarios_list)})   # --num-years sets it

# ---------------------------------
# ---------- Universal ------------
# ---------------------------------
# years data frame
df_t = pd.DataFrame({'Year':all_years_list}).astype(int) 

# hours data frame
df_h = pd.DataFrame({'Year':all_hours_list}).astype(int)
