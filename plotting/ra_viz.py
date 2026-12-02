import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import os
from viz_config import *   # --results-dir/--runs/--labels/--plot-dir/--formats/--dpi, same flags as viz.py
from viz_utils import save_figure

scenario_dict = {
    # '20241219_High_RECT_Conv_ORDC_No_Cap_wo_md_4sdes_12ldes_storff_High_RPS':  'Convolution ORDC',
    # '20250310_High_RECT_SMC_ORDC_IRM_Cap_wo_md_4sdes_12ldes_storff_High_RPS': 'Static Cap. Mkt. + SMC ORDC',
    # '20241219_High_RECT_SMC_ORDC_No_Cap_w_md_4sdes_12ldes_storff_High_RPS':  'Multi-Day ORDC',
    # '20241219_High_RECT_SMC_ORDC_No_Cap_wo_md_4sdes_12ldes_storff_High_RPS': 'SMC ORDC',
    # '20250310_High_RECT_Static_ORDC_IRM_Cap_w_md_4sdes_12ldes_storff_High_RPS': 'Multi-Day Cap. Mkt.',
    # '20250310_High_RECT_Static_ORDC_IRM_Cap_wo_md_4sdes_12ldes_storff_High_RPS': 'Static Cap. Mkt.',
    # '20241219_High_RECT_Static_ORDC_No_Cap_wo_md_4sdes_12ldes_storff_High_RPS': 'Base',
    # '20250310_High_RECT_Static_ORDC_RA_Cap_wo_md_4sdes_12ldes_storff_High_RPS': 'Dynamic Cap. Mkt.',
    # '20241219_no_sdes_High_RECT_Conv_ORDC_No_Cap_wo_md_storff_High_RPS': 'Convolution ORDC + LDES only',
    # '20241219_no_sdes_High_RECT_SMC_ORDC_IRM_Cap_wo_md_storff_High_RPS': 'Static Cap. Mkt. + SMC ORDC + LDES only',
    # '20241120_no_sdes_High_RECT_SMC_ORDC_No_Cap_w_md_storff_High_RPS': 'Multi-Day ORDC + LDES only',
    # '20241219_no_sdes_High_RECT_SMC_ORDC_No_Cap_wo_md_storff_High_RPS': 'SMC ORDC + LDES only',
    # '20241219_no_sdes_High_RECT_Static_ORDC_IRM_Cap_w_md_storff_High_RPS': 'Multi-Day Cap. Mkt. + LDES only',
    # '20241219_no_sdes_High_RECT_Static_ORDC_IRM_Cap_wo_md_storff_High_RPS': 'Static Cap. Mkt. + LDES only',
    # '20241219_no_sdes_High_RECT_Static_ORDC_No_Cap_wo_md_storff_High_RPS': 'Base + LDES only',
    # '20241219_no_sdes_High_RECT_Static_ORDC_RA_Cap_wo_md_storff_High_RPS': 'Dynamic Cap. Mkt. + LDES only',
    # '20250311_High_RECT_Static_ORDC_IRM_Cap_wo_md_4sdes_12ldes_storff_start_y8_High_RPS': 'Add Cap. Mkt. Year 8',
    # '20250311_High_RECT_Static_ORDC_IRM_Cap_wo_md_4sdes_12ldes_storff_disco_y8_High_RPS': 'Remove Cap. Mkt. Year 8',
    # '20250312_High_RECT_Static_ORDC_IRM_Cap_wo_md_4sdes_12ldes_storff_start_y4_High_RPS': 'Add Cap. Mkt. Year 4',
    # '20241221_High_RECT_Static_ORDC_IRM_Cap_wo_md_4sdes_12ldes_storff_disco_y4_High_RPS': 'Remove Cap. Mkt. Year 4'
    '20250217_no_sdes_Static_ORDC_IRM_Cap_wo_md_version_update_22_yrs_High_RPS': 'Static Cap. Mkt.',
}
if cli.runs is not None:
    scenario_dict = dict(zip(scenarios_list, map_name_scenario['rename']))

for scenario, scenario_name in scenario_dict.items():

    df = pd.read_csv(os.path.join(root_dir, scenario, "pras_results.csv") if cli.results_dir is not None else f"{scenario}/pras_results.csv", parse_dates =[0], date_format="ISO8601")
    df["weather_year"] = df["timestamp"].dt.year - df["timestamp"].dt.year.min() + 1
    df["hour"] = df["timestamp"].dt.day_of_year * 24 + df["timestamp"].dt.hour - 24
    df["day"] = df["timestamp"].dt.day_of_year + 1
    df["month"] = df["timestamp"].dt.month

    prev_grp = None

    print(scenario_name)


    for name, group in df.groupby(["investment_year", "scenario"]):
        group = group.reset_index(drop=True)
        heatmap_data = group.pivot_table(columns="month", index="weather_year", values="shortfall", aggfunc="sum").fillna(0)
        # if sum(heatmap_data.sum()) > 0:
        plt.figure(figsize=(15,10))
        plt.imshow(heatmap_data, aspect="auto", cmap="hot", origin = "lower")
        plt.colorbar(label="Shortfall(MWh)")
        # plt.xticks(ticks=np.arange(len(heatmap_data.columns)), labels=heatmap_data.columns)
        plt.yticks(np.arange(len(heatmap_data.index)), labels= heatmap_data.index)
        plt.xlabel("Month", fontsize = 20)
        plt.ylabel("Weather Year", fontsize = 20)
        plt.title(f"Shortfall (MWh) for Investment Year {name[0]} and Load Scenario {name[1]}", fontsize = 20)
        # plt.suptitle(f"Scenario: {scenario_name}", fontsize = 20)
        plt.tight_layout(rect=[0, 0, 1, 0.95])
        results_dir = os.path.join(plot_dir, "ResourceAdequacy", "PRASResults", scenario_name) if cli.plot_dir is not None else f"figures_Aug31/ResourceAdequacy/PRASResults/{scenario_name}"
        if not os.path.isdir(results_dir):
            os.makedirs(results_dir)
        save_figure(f"{results_dir}/shortfall_scenario_{name[1]}_year_{name[0]}.jpg")
        plt.close()