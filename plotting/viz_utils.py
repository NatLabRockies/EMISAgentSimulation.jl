# ---------------------------------
# ----------- Functions -----------
# ---------------------------------
import matplotlib.pyplot as plt
import pandas as pd
import numpy as np
import os, math
import matplotlib.font_manager as fm
import warnings
from viz_config import *

# harmless perf-only warning from repeated per-column .assign() on wide Excel
# frames (gather_and_melt_scenario_excel); not worth restructuring for
warnings.filterwarnings('ignore', category=pd.errors.PerformanceWarning)

# ---------------------------------
# -- CSV workbooks (no Excel) -----
# ---------------------------------
# Post-processing (postprocessing/src/utils/csv_workbook.jl) writes each former "<name>.xlsx" workbook as
# "<name>.csv" (only the default sheet) or as a folder "<name>/" with one "<sheet>.csv" per sheet and
# "_sheet_order.csv". read_workbook takes the old ".xlsx" path and returns what pd.read_excel returned for it.
import csv, re, datetime
from pandas.io.parsers import TextParser
from pandas.errors import EmptyDataError

_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}(T\d{2}:\d{2}(:\d{2}(\.\d+)?)?)?$")

def _workbook_base(path):
    return path[:-5] if path.lower().endswith(".xlsx") else path

def workbook_exists(path):
    """os.path.exists for a former .xlsx path: True if its CSV file or folder exists."""
    base = _workbook_base(path)
    return os.path.isdir(base) or os.path.isfile(base + ".csv")

def _workbook_cell(text):
    """A cell as pandas' openpyxl reader returns it: '' if empty, int for integral numbers, float, bool,
    datetime for ISO dates, else the string (NaN/Inf were stored as strings by XLSX.jl)."""
    if text == "":
        return ""
    if text in ("true", "false"):
        return text == "true"
    if text.lower().lstrip("+-") not in ("nan", "inf", "infinity"):
        try:
            f = float(text)
            i = int(f)
            return i if i == f else f
        except ValueError:
            pass
    if _ISO_DATE.match(text):
        return datetime.datetime.fromisoformat(text)
    return text

def _read_workbook_sheet(csv_path, header, index_col):
    with open(csv_path, newline="") as fh:
        rows = list(csv.reader(fh))
    data, last = [], -1
    for r, row in enumerate(rows):
        row = [_workbook_cell(v) for v in row]
        while row and row[-1] == "":
            row.pop()
        if row:
            last = r
        data.append(row)
    data = data[: last + 1]
    if not data:
        return pd.DataFrame()
    width = max(len(row) for row in data)
    data = [row + [""] * (width - len(row)) for row in data]
    try:
        return TextParser(data, header=header, index_col=index_col, skip_blank_lines=False).read()
    except EmptyDataError:
        return pd.DataFrame()

def read_workbook(path, sheet_name=0, header=0, index_col=None):
    """Drop-in for read_workbook(path, sheet_name=..., header=..., index_col=...) on the CSV workbook layout."""
    base = _workbook_base(path)
    if os.path.isdir(base):
        with open(os.path.join(base, "_sheet_order.csv"), newline="") as fh:
            names = [row[0] for row in list(csv.reader(fh))[1:]]
    elif os.path.isfile(base + ".csv"):
        names = ["Sheet1"]
    else:
        raise FileNotFoundError(f"No CSV workbook for {path} ({base}.csv or {base}/)")
    def sheet_path(name):
        return os.path.join(base, name + ".csv") if os.path.isdir(base) else base + ".csv"
    if sheet_name is None:
        return {n: _read_workbook_sheet(sheet_path(n), header, index_col) for n in names}
    name = names[sheet_name] if isinstance(sheet_name, int) else sheet_name
    if name not in names:
        raise ValueError(f"Worksheet named '{name}' not found in {base}")
    return _read_workbook_sheet(sheet_path(name), header, index_col)

def save_figure(path, **kwargs):
    """plt.savefig in every format of --formats (fig_formats) at --dpi (fig_dpi); the extension in path is replaced."""
    root = os.path.splitext(path)[0]
    for fmt in fig_formats:
        plt.savefig(root + "." + fmt, dpi=fig_dpi, **kwargs)

def concat_dicts_of_dfs(dict1, dict2):
    """
    Concatenate two dictionaries of dataframes based on specified columns.

    Args:
        dict1 (dict): Dictionary of DataFrames.
        dict2 (dict): Dictionary of DataFrames.

    Returns:
        dict: Concatenated dictionary of DataFrames.
    """

    concat_dict = {}

    for key in dict1.keys():
        if key in dict2:
            concat_dict[key] = pd.concat([dict1[key], dict2[key]])

    return concat_dict


def merge_dicts_of_dfs(dict1, dict2, on):
    """
    Merge two dictionaries of dataframes based on specified columns.

    Args:
        dict1 (dict): Dictionary of DataFrames.
        dict2 (dict): Dictionary of DataFrames.
        on (list): List of column names to merge on.

    Returns:
        dict: Concatenated dictionary of DataFrames.
    """

    merged_dict = {}

    for key in dict1.keys():
        if key in dict2:
            merged_dict[key] = pd.merge(dict1[key], dict2[key], on=on)

    return merged_dict


def get_dfcols_from_dict(dict):
    """
    For a dictionary that comprises of dataframes with the same columns,
    retrieve the columns of the individual dataframes.

    Warning: This script does not check whether the dataframes have the same
    columns and will error out if this is not the case.

    Returns:
        cols: list of columns of dataframes in the dictionary.
    """

    cols = {}

    for key in dict.keys():
        cols= dict[key].columns.to_list()

    return cols


def negate_dataframe_values(df):
    """Makes all values in a dataframe negative."""
    # Select numeric columns
    numeric_cols = df.select_dtypes(include='number').columns
    # Negate numeric values
    df[numeric_cols] = df[numeric_cols] * -1    
    
    return df


def make_values_negative(dict_of_dfs):
    """Makes all values in a dictionary of dataframes negative."""
    return {key: negate_dataframe_values(df) for key, df in dict_of_dfs.items()}

def combine_startup_shutdown_columns(df: pd.DataFrame, map_name_cost: pd.DataFrame, map_color_df: pd.DataFrame, column_name: str):
    # combine start-up and shut-down costs

    start_up_renamed_column = map_name_cost[map_name_cost['cost']=='start_up']['rename'].values[0]
    shutdown_renamed_column = map_name_cost[map_name_cost['cost']=='shut_down']['rename'].values[0]
    all_columns = df.columns.to_list()
    pos = all_columns.index(start_up_renamed_column)
    df.insert(loc = pos, column= 'Start Up + Shut Down', value = df[start_up_renamed_column] + df[shutdown_renamed_column])
    df.drop([start_up_renamed_column, shutdown_renamed_column], axis=1, inplace=True)

    # keep only the non-zero values and respective colors
    df = df.loc[:, (df != 0).any(axis=0)]
    map_color_plot = map_color_df[map_color_df[column_name].isin(df.drop(columns='Case').columns)]
    map_color_ordered_list = [map_color_plot[map_color_df[column_name] == col]['color'].values.tolist()[0] for col in df.columns if col in map_color_plot[column_name].values]

    return df, map_color_ordered_list

ALL_OPERATING_RESERVES_LIST = ['Regulation Down','Flexibility Down','Primary', 'Flexibility Up', 'Synchronous','Regulation Up']
ALL_OPERATING_COSTS_LIST = ['O&M','Fuel','Carbon','Start Up + Shut Down','Lost Load','Insufficient Reserve']

def combine_operating_reserves_and_costs(df_target: pd.DataFrame, map_color_npv: pd.DataFrame, source_df: pd.DataFrame = None):
    """
    Insert combined 'Operating Reserves' and 'Operating Costs' columns into df_target
    (summing the individual reserve/cost columns found in source_df, which defaults to
    df_target itself), dropping the original columns, and return the updated NPV color
    mapping (map_color_npv plus rows for the two new combined columns).

    source_df may be passed explicitly when the summed values should come from a
    different (but column-aligned) dataframe than the one being modified.
    """
    if source_df is None:
        source_df = df_target

    existing_operating_reserves = [column for column in ALL_OPERATING_RESERVES_LIST if column in df_target.columns]
    existing_operating_costs = [column for column in ALL_OPERATING_COSTS_LIST if column in df_target.columns]

    df_target.fillna(value=0, inplace=True)

    if existing_operating_reserves:
        pos = source_df.columns.get_loc(existing_operating_reserves[0])
        value = source_df[existing_operating_reserves].sum(axis=1)
        df_target.insert(loc=pos, column="Operating Reserves", value=value)
        df_target.drop(columns=existing_operating_reserves, inplace=True)
    else:
        df_target["Operating Reserves"] = 0

    if existing_operating_costs:
        pos = source_df.columns.get_loc(existing_operating_costs[0])
        value = source_df[existing_operating_costs].sum(axis=1)
        df_target.insert(loc=pos, column="Operating Costs", value=value)
        df_target.drop(columns=existing_operating_costs, inplace=True)
    else:
        df_target["Operating Costs"] = 0

    colors = map_color_npv.copy()
    colors = pd.concat([
        colors,
        pd.DataFrame({'npv': ["Operating Costs", "Operating Reserves"], 'color': ['#77bfa3', '#9a031e']})
    ])

    return df_target, colors


def get_first_stage(scenario: str):
    """
    Get the first market stage based on the scenario name
    """
    if "w_md" in scenario:
        first_stage = "md"
    else:
        first_stage = "uc"
    return first_stage

def get_filename_for_npv_first_stage_results(dir: str, base_filename: str, first_stage: str):
    """
    Returns the appropriate filename by appending the first_stage to the revenue filename string
    """
    return os.path.join(dir, base_filename + "_" + first_stage + ".xlsx")


def gather_and_melt_scenario_excel(path, scen, ms, df_t, value_name):
    """
    Read a per-scenario/market-stage Excel workbook of hourly data (one sheet per key,
    e.g. per zone or per technology), tag each sheet with 'Case'/'market_stage', replace
    the enumerated 'Year' column with df_t, and melt to long form. Returns None if the
    file doesn't exist.
    """
    if not workbook_exists(path):
        return None
    dfin = read_workbook(path, sheet_name=None, header=None, index_col=None)
    if 'Sheet1' in dfin: del dfin['Sheet1']
    for key in dfin.keys():
        dfin[key] = dfin[key].assign(Case=scen, market_stage=ms)  # add 'Case' and 'market_stage' columns
        dfin[key] = dfin[key].iloc[: , 1:]  # drop the first (enumerated 'Year' column)
        dfin[key] = df_t.join(dfin[key])    # add proper 'Year' column
        dfin[key] = dfin[key].melt(id_vars=['Year','Case','market_stage'],var_name='hour', value_name=value_name).reset_index(drop=True)    # melt the individual dataframes for easier manipulation
    return dfin


def ensure_dir(path):
    """Create path if it doesn't already exist, and return it."""
    if not os.path.exists(path):
        os.makedirs(path)
    return path


def resolve_result_path(scen_dir, result, ext='.xlsx', first_stage=None):
    """
    Build the path to a per-scenario result file, optionally suffixed with a
    first-market-stage tag (see get_first_stage / get_filename_for_npv_first_stage_results).
    Returns None if the file does not exist.
    """
    if first_stage is not None:
        res_dir = get_filename_for_npv_first_stage_results(scen_dir, result, first_stage)
    else:
        res_dir = os.path.join(scen_dir, result + ext)
    return res_dir if workbook_exists(res_dir) else None


def get_category_sheet(dfin: dict):
    """
    Return the one data sheet from a {sheet_name: DataFrame} dict produced by
    reading a per-category EMISPostProcessing workbook (e.g. annual_cashflows.xlsx),
    skipping placeholder sheets ('Sheet1', 'Description'). The data sheet is named
    after whichever categoryvector entry matched the scenario on the Julia side
    (e.g. 'High_RPS', 'curved_ORDC'), so it can't be hardcoded here.
    """
    data_sheets = [name for name in dfin if name not in ('Sheet1', 'Description')]
    return dfin[data_sheets[0]]


def save_twin_axis_plot(ax1_series, ax2_series, ax1_ylabel, ax2_ylabel, xlabel,
                         suptitle, save_path, title=None,
                         ax1_kind='line', ax2_kind='line',
                         ax1_ylim=None, ax2_ylim=None, ax1_color='b', ax2_color='brown',
                         ax1_labelpad=0, ax2_labelpad=10,
                         show_legend=False, suptitle_fontsize=12, title_fontsize=10):
    """
    Create and save a twin y-axis plot (e.g. generation/reserves/price vs. hour).

    ax1_series / ax2_series: list of dicts with keys 'x', 'y', 'label', and
    optionally 'color' and 'linestyle'. Multiple entries overlay multiple
    series on the same axis (e.g. a base-case and a scenario line).
    ax1_kind / ax2_kind: 'line', 'bar' (ax1 only), or 'scatter' (ax2 only).
    """
    fig, ax1 = plt.subplots()
    for s in ax1_series:
        if ax1_kind == 'bar':
            ax1.bar(s['x'], s['y'], label=s.get('label'))
        else:
            ax1.plot(s['x'], s['y'], color=s.get('color'), linestyle=s.get('linestyle', '-'), label=s.get('label'))
    ax1.set_ylabel(ax1_ylabel, color=ax1_color, labelpad=ax1_labelpad)
    if ax1_ylim is not None:
        ax1.set_ylim(*ax1_ylim)
    ax1.tick_params('y', colors=ax1_color)

    ax2 = ax1.twinx()
    for s in ax2_series:
        if ax2_kind == 'scatter':
            ax2.scatter(s['x'], s['y'], color=s.get('color', 'k'), s=2.0, label=s.get('label'))
        else:
            ax2.plot(s['x'], s['y'], color=s.get('color'), linestyle=s.get('linestyle', '-'), label=s.get('label'))
    ax2.set_ylabel(ax2_ylabel, color=ax2_color, labelpad=ax2_labelpad, rotation=270)
    if ax2_ylim is not None:
        ax2.set_ylim(*ax2_ylim)
    ax2.tick_params('y', colors=ax2_color)

    ax1.set_xlabel(xlabel, fontsize=10)
    plt.suptitle(suptitle, fontsize=suptitle_fontsize)
    if title:
        plt.title(title, fontsize=title_fontsize)

    plt.xticks(fontsize=8, rotation=80)
    plt.yticks(fontsize=8)

    if show_legend:
        lines, labels = ax1.get_legend_handles_labels()
        lines2, labels2 = ax2.get_legend_handles_labels()
        ax1.legend(lines + lines2, labels + labels2,
                   bbox_to_anchor=[0.5, -0.15], loc='upper center', ncol=2,
                   borderaxespad=0.25, fontsize=8)
        plt.subplots_adjust(bottom=0.20)

    ensure_dir(os.path.dirname(save_path))
    save_figure(save_path)
    plt.close(fig)


def sort_tech_columns(columns, sorted_techs):
    """
    Reorder an iterable of column names so that the ones in sorted_techs come last,
    in sorted_techs order, keeping only columns actually present (plus any leftover
    columns that aren't in sorted_techs at all, preserved at the front).
    """
    columns = list(columns)
    sort_order = list(columns[:-len(sorted_techs)]) + list(sorted_techs)
    sort_order = [x for x in sort_order if x in columns] + [x for x in columns if x not in sort_order]
    return sort_order


def resolve_tech_colors(techs, map_color_tech, tech_col='tech', color_col='color'):
    """Look up a color for each tech name individually from map_color_tech."""
    return [map_color_tech.loc[map_color_tech[tech_col] == tech, color_col].iloc[0] for tech in techs]


def save_stacked_bar_by_tech(df, index_col, value_col, colors, sorted_techs, sort_techs,
                              xlabel, ylabel, suptitle, title, save_path,
                              legend_bbox_to_anchor=(0.5, -0.35), legend_ncol=3, legend_fontsize=8,
                              legend_borderaxespad=0.25, subplots_bottom=0.35, color_lookup_df=None):
    """
    Pivot a long-form dataframe (with a 'tech' column and value_col) into a stacked
    bar chart indexed by index_col, decorate with titles/legend, and save to save_path.

    By default `colors` is used directly as the ordered color list. Pass
    `color_lookup_df` (a tech->color mapping dataframe) to instead resolve a color
    per column actually present after sorting -- more robust when not all techs in
    sorted_techs are guaranteed to be present.
    """
    df_plot = df.drop(columns='Case', errors='ignore')
    df_plot = df_plot.pivot(index=index_col, columns='tech', values=value_col).reset_index()

    if sort_techs:
        sort_order = sort_tech_columns(df_plot.columns, sorted_techs)
        df_plot = df_plot[sort_order]

    df_plot.set_index(index_col, inplace=True)

    plot_colors = resolve_tech_colors(df_plot.columns, color_lookup_df) if color_lookup_df is not None else colors
    df_plot.plot(kind='bar', stacked=True, color=plot_colors)

    plt.xlabel(xlabel, fontsize=10)
    plt.ylabel(ylabel, fontsize=10)
    plt.suptitle(suptitle, fontsize=12)
    plt.title(title, fontsize=10)

    plt.xticks(fontsize=8, rotation=80)
    plt.yticks(fontsize=8)

    plt.legend(df_plot.columns,
               bbox_to_anchor=legend_bbox_to_anchor,
               loc='upper center', ncol=legend_ncol, borderaxespad=legend_borderaxespad,
               fontsize=legend_fontsize)
    plt.subplots_adjust(bottom=subplots_bottom)

    ensure_dir(os.path.dirname(save_path))
    save_figure(save_path)
    plt.close()


def save_horizontal_stacked_bar_by_tech(df, sorted_techs, colors, ylabel, suptitle, save_path,
                                         legend_bbox_to_anchor=(0.5, -0.2), legend_ncol=6, legend_fontsize=8,
                                         subplots_adjust_kwargs=None):
    """
    Transpose a wide dataframe (first row holding tech names, one column per
    scenario/case) into a horizontal stacked bar chart sorted into sorted_techs
    order, decorate, and save.
    """
    df_plot = df.T
    df_plot.columns = df_plot.iloc[0]
    df_plot = df_plot[1:]

    sort_order = sort_tech_columns(df_plot.columns, sorted_techs)
    df_plot = df_plot[sort_order]

    df_plot.plot(kind='barh', stacked=True, color=colors)

    plt.ylabel("Scenario", fontsize=10, rotation=90)
    plt.xlabel(ylabel, fontsize=10)
    plt.suptitle(suptitle, fontsize=12)

    plt.xticks(fontsize=8, rotation=30)
    plt.yticks(fontsize=8)

    plt.legend(bbox_to_anchor=legend_bbox_to_anchor, loc='upper center', ncol=legend_ncol,
               borderaxespad=0.0, fontsize=legend_fontsize)
    if subplots_adjust_kwargs:
        plt.subplots_adjust(**subplots_adjust_kwargs)
    plt.tight_layout()

    ensure_dir(os.path.dirname(save_path))
    save_figure(save_path, bbox_inches="tight")
    plt.close()


def check_subset(subset_list, subset_name, superset_list, superset_name):
    """
    Check that subset_list is a subset of superset_list. If not, print a flag
    message identifying the offending list names and exit the script.
    """
    if not set(subset_list).issubset(set(superset_list)):
        print(f'\n !!! FLAG: There are entries in \'{subset_name}\' that are not in \'{superset_name}\'. Script exits without running !!!')
        exit()


def log_stage(stage_name, enabled):
    """
    Print a stage-boundary banner announcing whether a top-level pipeline stage
    is about to run or is being skipped (GSw switch off). Distinct from the
    finer-grained per-result/per-scenario prints inside each plot_* function.
    """
    status = "RUNNING" if enabled else "SKIPPED"
    print(f"\n{'='*70}\n[{status}] {stage_name}\n{'='*70}")


# generate gen_output_by_type_year_<ms>.csv files
def write_gen_output_by_type_year(scen_dir, ms):
    """
    Generate gen_output_by_type_year_<ms>.csv files for each market stage.
    """
    gen_output_by_type_year = pd.DataFrame()
    
    # loop over all technologies
    df_all_gen_by_hour = read_workbook(os.path.join(scen_dir, 'gen_output_by_type_hour_' + ms + '.xlsx'), sheet_name=None, header=None, index_col=None)
    if 'Sheet1' in df_all_gen_by_hour: del df_all_gen_by_hour['Sheet1']
    for key in df_all_gen_by_hour.keys():
        # sum all columns in each row
        df_gen_by_year = df_all_gen_by_hour[key].iloc[:, 1:].sum(axis=1)  # sum all columns except the first one (enumerated 'Year' column)
        df_gen_by_year = pd.DataFrame(df_gen_by_year).reset_index()  # reset index to get 'Year' as a column
        df_gen_by_year.rename(columns={'index': 'Year', 0: key}, inplace=True)  # rename the first column to 'Year'
        df_gen_by_year['Year'] = df_gen_by_year['Year'].astype(int)  # convert 'Year' column to integer type
        # add 1 to the 'Year' column to match the scenario years
        df_gen_by_year['Year'] += 1  # increment year by 1 to match the scenario years
        # merge with the main dataframe
        if gen_output_by_type_year.empty:
            gen_output_by_type_year = df_gen_by_year
        else:
            gen_output_by_type_year = pd.merge(gen_output_by_type_year, df_gen_by_year, on='Year', how='outer')
    gen_output_by_type_year.drop(columns=['Year'], inplace=True)  # drop the first column (enumerated 'Year' column)
    gen_output_by_type_year.to_csv(os.path.join(scen_dir, 'gen_output_by_type_year_' + ms + '.csv'), index=False)  # save to csv file


def plot_capacity_price_by_year(scen_dir, scenario):
    """
    Plot capacity market prices by year for a given scenario directory.
    """

    # read the capacity market prices by year
    cap_price_by_year = read_workbook(os.path.join(scen_dir, 'capacity_price.xlsx'), sheet_name="capacity_price", header=None, index_col=None)
    cap_price_by_year.columns = ['Year', 'Price']  # rename columns
    cap_price_by_year['Year'] = cap_price_by_year['Year'].astype(int)  # convert 'Year' column to integer type
    cap_price_by_year['Price'] = cap_price_by_year['Price'].astype(float)  # convert 'Price' column to float type
    # plot the capacity market prices by year
    plt.figure(figsize=(10, 6))
    plt.plot(cap_price_by_year['Year'], cap_price_by_year['Price'], marker='o', linestyle='-', color='b')
    plt.title('Capacity Market Prices by Year')
    plt.suptitle(f"Scenario: {map_name_scenario[map_name_scenario['scenario'] == scenario]['rename'].values[0]}", fontsize=14)
    plt.xlabel('Year')
    plt.ylabel('Price ($/MW)')
    plt.tight_layout()
    save_figure(os.path.join(plot_dir, f"capacity_price_by_year_{scenario}.png"), bbox_inches='tight')  # save the plot as a PNG file
    plt.close()


def plot_zonal_price_and_generation():
    """
    Plot zonal/national price, generation, and reserves procurement by hour, including
    hourly (8760) plots, price-duration curves, price-spike plots, and stacked dispatch
    plots for price-spike periods, gated by the GSw_prcgen_* sub-switches.
    """
    # gather price and generation data
    df_out_price={}
    df_out_gen={}
    df_out_res={}

    print('\n>>>>> Gathering price, generation, and reserves data for all scenarios <<<<<\n')
    
    # loop over market stages
    for ms in markets_list:
        out = map_results_out.loc[map_results_out.result == 'price_by_hour_'+ms, 'out'].iloc[0]
    
        # loop over scenarios
        for scen in scenarios_list:
            print(f'   -- Gathering price/generation/reserves data: scenario={scen}, market_stage={ms} --')
            scen_dir = os.path.join(root_dir,scen)

            # check price if .xlsx exists
            price_dir = os.path.join(scen_dir,'price_by_hour_'+ms+".xlsx")
            dfin_price = gather_and_melt_scenario_excel(price_dir, scen, ms, df_t, value_name='price')
            if dfin_price is None: continue

            # merge scenarios
            if not df_out_price: df_out_price = dfin_price
            else:
                df_out_price = concat_dicts_of_dfs(df_out_price,dfin_price)


            # check generation if .xlsx exists
            gen_dir = os.path.join(scen_dir,'gen_output_by_type_hour_'+ms+".xlsx")
            dfin_gen = gather_and_melt_scenario_excel(gen_dir, scen, ms, df_t, value_name='gen')
            if dfin_gen is None: continue

            # merge scenarios
            if not df_out_gen: df_out_gen = dfin_gen
            else:
                df_out_gen = concat_dicts_of_dfs(df_out_gen,dfin_gen)


            # check reserves if .xlsx exists
            res_dir = os.path.join(scen_dir,'reserve_output_by_type_hour_'+ms+".xlsx")
            dfin_res = gather_and_melt_scenario_excel(res_dir, scen, ms, df_t, value_name='gen')
            if dfin_res is None: continue
            
            # merge scenarios
            if not df_out_res: df_out_res = dfin_res
            else: 
                df_out_res = concat_dicts_of_dfs(df_out_res,dfin_res)

    
    # single dataframes
    df_all_price=pd.DataFrame({})
    for reg in dfin_price.keys():
        df_reg = df_out_price[reg]
        df_reg['region'] = reg
        df_all_price = pd.concat([df_all_price,df_reg])

    df_all_gen=pd.DataFrame({})
    for tech in dfin_gen.keys():
        df_tech = df_out_gen[tech].reset_index(drop=True)
        df_tech['tech'] = tech
        df_all_gen = pd.concat([df_all_gen,df_tech]).reset_index(drop=True)

    df_all_res=pd.DataFrame({})
    for tech in dfin_res.keys():
        df_tech = df_out_res[tech].reset_index(drop=True)
        df_tech['tech'] = tech
        df_all_res = pd.concat([df_all_res,df_tech]).reset_index(drop=True)

    
    # rename technologies w/ custom names
    df_all_gen['tech'] = df_all_gen['tech'].map(map_name_tech.set_index('tech')['rename'])
    df_all_res['tech'] = df_all_res['tech'].map(map_name_tech.set_index('tech')['rename'])
    df_all_res['tech'] = GSw_res_tag+df_all_res['tech']    # add prefix to distinguish reserves procurement from generation
    
    # sum gas-ct and gas-t into gas-ct
    new_row = df_all_gen.loc[(df_all_gen['tech']=='Gas-CT') | (df_all_gen['tech']=='Gas-T')]
    new_row = new_row.groupby('Case').sum().reset_index()
    new_row['tech'] = 'Gas-CT'
    df_all_gen = df_all_gen[~df_all_gen['tech'].isin(['Gas-CT','Gas-T'])]
    df_all_gen = pd.concat([df_all_gen,new_row]).reset_index()

    # sum gas-ct and gas-t into gas-ct
    new_row = df_all_res.loc[(df_all_res['tech']==GSw_res_tag+'Gas-CT') | (df_all_res['tech']==GSw_res_tag+'Gas-T')]
    new_row = new_row.groupby('Case').sum().reset_index()
    new_row['tech'] = GSw_res_tag+'Gas-CT'
    df_all_res = df_all_res[~df_all_res['tech'].isin([GSw_res_tag+'Gas-CT',GSw_res_tag+'Gas-T'])]
    df_all_res = pd.concat([df_all_res,new_row]).reset_index()
    
    # rename scenarios w/ custom names
    df_all_price['Case'] = df_all_price['Case'].map(map_name_scenario.set_index('scenario')['rename'])
    df_all_gen['Case'] = df_all_gen['Case'].map(map_name_scenario.set_index('scenario')['rename'])
    df_all_res['Case'] = df_all_res['Case'].map(map_name_scenario.set_index('scenario')['rename'])
    
    # rename market stage w/ custom names
    df_all_price['market_stage'] = df_all_price['market_stage'].map(map_name_market.set_index('market')['rename'])
    df_all_gen['market_stage'] = df_all_gen['market_stage'].map(map_name_market.set_index('market')['rename'])
    df_all_res['market_stage'] = df_all_res['market_stage'].map(map_name_market.set_index('market')['rename'])
    
    # combine generation and reserves procurement
    df_all_genres = pd.concat([df_all_res,df_all_gen]).reset_index(drop=True)

    # save dataframes with all data
    df_all_price.to_csv(os.path.join(plot_dir,"df_all_price.csv"))    
    df_all_gen.to_csv(os.path.join(plot_dir,"df_all_gen.csv"))    
    df_all_res.to_csv(os.path.join(plot_dir,"df_all_res.csv"))    
    df_all_genres.to_csv(os.path.join(plot_dir,"df_all_genres.csv"))    
    
    # national values
    df_all_price_nat = df_all_price.groupby(by=['Case','Year','hour','market_stage'], as_index=False).mean(numeric_only =True).reset_index(drop=True)
    df_all_gen_nat = df_all_gen.groupby(by=['Case','Year','hour','tech','market_stage'], as_index=False).sum(numeric_only =True).reset_index(drop=True)
    df_all_res_nat = df_all_res.groupby(by=['Case','Year','hour','tech','market_stage'], as_index=False).sum(numeric_only =True).reset_index(drop=True)
    df_all_genres_nat = df_all_genres.groupby(by=['Case','Year','hour','tech','market_stage'], as_index=False).sum(numeric_only =True).reset_index(drop=True)

    df_all_price_nat.to_csv(os.path.join(plot_dir,"df_all_price_nat_dispatch.csv"))    
    df_all_gen_nat.to_csv(os.path.join(plot_dir,"df_all_gen_nat_dispatch.csv"))    
    df_all_res_nat.to_csv(os.path.join(plot_dir,"df_all_res_nat_dispatch.csv"))    
    df_all_genres_nat.to_csv(os.path.join(plot_dir,"df_all_genres_nat_dispatch.csv")) 
    
    # -- plot 1: create hourly, price spike-specific plots --
    if GSw_prcgen_spikes>0:
        print('\n   -- Plotting generation/reserves and prices 72 hours around the', GSw_prcgen_spikes, 'highest price spikes --   \n')
        
        # aggregate generation and reserves
        df_gen_plot = df_all_gen_nat.groupby(by=['Case','Year','hour','market_stage'], as_index=False).sum(numeric_only =True).reset_index(drop=True)
        df_res_plot = df_all_res_nat.groupby(by=['Case','Year','hour','market_stage'], as_index=False).sum(numeric_only =True).reset_index(drop=True)
        df_genres_plot = df_all_genres_nat.groupby(by=['Case','Year','hour','market_stage'], as_index=False).sum(numeric_only =True).reset_index(drop=True)

        # define the baseline scenario for the detection of price spikes
        df_price_spikes = df_all_price_nat[(df_all_price_nat['price']>=1000) & (df_all_price_nat['Case']==GSw_scen_spikes_base) & (df_all_price_nat['market_stage']=='Economic Dispatch') & (df_all_price_nat['Year']>=GSw_prcgen_spikes_cutoff_year)]

        # sort by 'price' in descending order
        df_price_sorted = df_price_spikes.sort_values(by=['price'], ascending=False).reset_index(drop=True)
        
        # drop the scenario and market stage columns: We will want to plot the same hours across scenarios and markets
        df_price_spikes = df_price_spikes.drop(columns=['Case','market_stage']) 

        # grab the top 'GSw_prcgen_spikes' hours
        df_price_spikes = df_price_spikes.head(GSw_prcgen_spikes)
        df_price_spikes['spike'] = 1
        
        # save dataframe
        df_price_spikes.to_csv(os.path.join(plot_dir,"df_price_spikes.csv"))    
        
        # drop the price column to avoid conflicts in upcoming merge
        df_price_spikes = df_price_spikes.drop(columns='price')
        
        # update the price, generation, and reserves dataframes to label spike periods
        df_price_plot = pd.merge(df_all_price_nat, df_price_spikes, on=['Year','hour'], how="left").fillna(0).reset_index(drop=True)
        df_gen_plot = pd.merge(df_gen_plot, df_price_spikes, on=['Year','hour'], how="left").fillna(0).reset_index(drop=True)
        df_res_plot = pd.merge(df_res_plot, df_price_spikes, on=['Year','hour'], how="left").fillna(0).reset_index(drop=True)
        df_genres_plot = pd.merge(df_genres_plot, df_price_spikes, on=['Year','hour'], how="left").fillna(0).reset_index(drop=True)

        # sort the price, generation, and reserves dataframes by year and hour (to be able to plot ~72 hours around a spike)
        df_price_plot = df_price_plot.sort_values(by=['market_stage','Case','Year','hour'], ascending=True).reset_index(drop=True)
        df_gen_plot = df_gen_plot.sort_values(by=['market_stage','Case','Year','hour'], ascending=True).reset_index(drop=True)
        df_res_plot = df_res_plot.sort_values(by=['market_stage','Case','Year','hour'], ascending=True).reset_index(drop=True)
        df_genres_plot = df_genres_plot.sort_values(by=['market_stage','Case','Year','hour'], ascending=True).reset_index(drop=True)

        # for each market stage
        for ms in markets_list:
            ms_name = map_name_market.loc[map_name_market.market == ms, 'rename'].iloc[0]
            df_price_ms = df_price_plot[df_price_plot['market_stage']==ms_name].reset_index(drop=True)
            df_gen_ms = df_gen_plot[df_gen_plot['market_stage']==ms_name].reset_index(drop=True)
            df_res_ms = df_res_plot[df_res_plot['market_stage']==ms_name].reset_index(drop=True)
            
            # merge into a single dataframe for ease
            df_res_ms = df_res_ms.rename(columns={"gen": "res"})    # rename column, since we will merge w/ the generation dataframe
            df_plot_ms = pd.merge(df_gen_ms, df_res_ms, on=['Case','Year','hour','market_stage','spike'], how="left").fillna(0)  
            df_plot_ms = pd.merge(df_plot_ms, df_price_ms, on=['Case','Year','hour','market_stage','spike'], how="left").fillna(0)  


            # iterate over all years
            for year in all_years_list:
                df_plot_ms_year = df_plot_ms[df_plot_ms['Year']==int(year)].reset_index(drop=True)

                # iterate over all scenarios
                for scen in scenarios_list:
                    scen_name = map_name_scenario.loc[map_name_scenario.scenario == scen, 'rename'].iloc[0]
                    print(f'   -- Checking for price spikes: scenario={scen_name}, market_stage={ms_name}, year={year} --')
                    df_plot_ms_year_scen = df_plot_ms_year[df_plot_ms_year['Case']==scen_name].reset_index(drop=True)

                    # find price spike periods: df_plot_ms_year_scen has ~8760 rows but only
                    # GSw_prcgen_spikes of them are ever flagged, so filter first instead of
                    # boxing every row into a Series via .iterrows()
                    spike_positions = df_plot_ms_year_scen.index[df_plot_ms_year_scen['spike'] == 1]
                    for i in spike_positions:
                        df_plot_row = df_plot_ms_year_scen
                        hour = df_plot_row.loc[i, 'hour']

                        # make 'spike' column equal to '1' (redundant, added for completeness)
                        df_plot_row.loc[max(0, i-GSw_hours_before_spike):min(len(df_plot_row)-1, i+GSw_hours_after_spike), 'spike'] = 1

                        # drop redundant rows
                        df_plot_row = df_plot_row.iloc[max(0, i-GSw_hours_before_spike):min(len(df_plot_row)-1, i+GSw_hours_after_spike)].reset_index(drop=True)

                        # drop redundant columns
                        df_plot_row = df_plot_row.drop(columns=['Case', 'market_stage'])

                        # check if the dataframe is empty
                        if df_plot_row.empty:
                            continue


                        # spike plot filename suffix shared by plots 1.1-1.4
                        spike_suffix = "_"+ms_name+"_"+str(year)+'_h'+str(hour)+'_'+scen_name+".jpg"
                        plot_dir_year = os.path.join(plot_dir,str(year))

                        # -- plot 1.1: y1-generation; y2-reserves --
                        save_twin_axis_plot(
                            ax1_series=[{'x': df_plot_row['hour'], 'y': df_plot_row['gen'], 'label': 'Generation [MWh]'}],
                            ax2_series=[{'x': df_plot_row['hour'], 'y': df_plot_row['res'], 'color': 'brown', 'label': 'Reserves Procurement [MWh]'}],
                            ax1_ylabel='Generation [MWh]', ax2_ylabel='Reserves Procurement [MWh]', xlabel='Hours',
                            ax1_ylim=(0, max(df_plot_row['gen'])), ax2_ylim=(0, max(df_plot_row['gen'])),
                            suptitle='Generation and Reserves Procurement', title='Market Stage: '+ms_name,
                            save_path=os.path.join(plot_dir_year,'spikes_generation_reserves'+spike_suffix))

                        # -- plot 1.2: y1-generation; y2-price --
                        save_twin_axis_plot(
                            ax1_series=[{'x': df_plot_row['hour'], 'y': df_plot_row['gen'], 'label': 'Generation [MWh]'}],
                            ax2_series=[{'x': df_plot_row['hour'], 'y': df_plot_row['price'], 'color': 'brown', 'label': 'Mean Wholesale Price [$/MWh]'}],
                            ax1_ylabel='Generation [MWh]', ax2_ylabel='Mean Wholesale Price [$/MWh]', xlabel='Hours',
                            suptitle='Generation and Mean Wholesale Price', title='Market Stage: '+ms_name,
                            save_path=os.path.join(plot_dir_year,'spikes_generation_price'+spike_suffix))

                        # -- plot 1.3: y1-reserves; y2-price --
                        save_twin_axis_plot(
                            ax1_series=[{'x': df_plot_row['hour'], 'y': df_plot_row['res'], 'label': 'Reserves Procurement [MWh]'}],
                            ax2_series=[{'x': df_plot_row['hour'], 'y': df_plot_row['price'], 'color': 'brown', 'label': 'Mean Wholesale Price [$/MWh]'}],
                            ax1_ylabel='Reserves Procurement [MWh]', ax2_ylabel='Mean Wholesale Price [$/MWh]', xlabel='Hours',
                            suptitle='Reserves Procurement and Mean Wholesale Price', title='Market Stage: '+ms_name,
                            save_path=os.path.join(plot_dir_year,'spikes_reserves_price'+spike_suffix))

                        # -- plot 1.4: y1-generation/reserves; y2-price --
                        save_twin_axis_plot(
                            ax1_series=[{'x': df_plot_row['hour'], 'y': df_plot_row['gen'], 'label': 'Generation [MWh]'},
                                        {'x': df_plot_row['hour'], 'y': df_plot_row['res'], 'label': 'Reserves Procurement [MWh]'}],
                            ax2_series=[{'x': df_plot_row['hour'], 'y': df_plot_row['price'], 'color': 'brown', 'label': 'Mean Wholesale Price [$/MWh]'}],
                            ax1_ylabel='Generation/Reserves [MWh]', ax2_ylabel='Mean Wholesale Price [$/MWh]', xlabel='Hours',
                            suptitle='Generation and Mean Wholesale Price', title='Market Stage: '+ms_name,
                            # NOTE: previously collided with plot 1.2's filename and silently overwrote it; disambiguated here
                            save_path=os.path.join(plot_dir_year,'spikes_generation_reserves_price'+spike_suffix))


        # -- plot 1.4: y1-battery gen; y2-price --
        
        # recreate the generation data to keep only the technology specified by the GSw_prcgen_spikes_tech switch
        df_gen_tech = df_all_gen_nat[df_all_gen_nat['tech']==GSw_prcgen_spikes_tech].reset_index(drop=True)
        df_gen_tech = df_gen_tech.drop(columns='tech')
        df_gen_custom = pd.merge(df_gen_tech, df_price_spikes, on=['Year','hour'], how="left").fillna(0).reset_index(drop=True)
        df_gen_custom = df_gen_custom.sort_values(by=['market_stage','Case','Year','hour'], ascending=True).reset_index(drop=True)
        
        # keep only the data for custom scenarios and market stages for the 'base' and 'scen' scenarios
        df_gen_custom_base = df_gen_custom[(df_gen_custom['Case']==GSw_scen_spikes_base) & (df_gen_custom['market_stage']==GSw_ms_spikes_base)].reset_index(drop=True) 
        df_price_custom_base = df_price_plot[(df_price_plot['Case']==GSw_scen_spikes_base) & (df_price_plot['market_stage']==GSw_ms_spikes_base)].reset_index(drop=True) 
        df_custom_base = pd.merge(df_gen_custom_base, df_price_custom_base, on=['Case','Year','hour','market_stage','spike'], how="left").fillna(0)

        df_gen_custom_scen = df_gen_custom[(df_gen_custom['Case']==GSw_scen_spikes_scen) & (df_gen_custom['market_stage']==GSw_ms_spikes_scen)].reset_index(drop=True) 
        df_price_custom_scen = df_price_plot[(df_price_plot['Case']==GSw_scen_spikes_scen) & (df_price_plot['market_stage']==GSw_ms_spikes_scen)].reset_index(drop=True) 
        df_custom_scen = pd.merge(df_gen_custom_scen, df_price_custom_scen, on=['Case','Year','hour','market_stage','spike'], how="left").fillna(0)

        # iterate over years
        for year in all_years_list:
            print(f'   -- Checking for battery generation price spikes: year={year} --')
            df_custom_base_year = df_custom_base[df_custom_base['Year']==int(year)].reset_index(drop=True)
            df_custom_scen_year = df_custom_scen[df_custom_scen['Year']==int(year)].reset_index(drop=True)

            # find price spike periods (vectorized, see note above)
            spike_positions = df_custom_scen_year.index[df_custom_scen_year['spike'] == 1]
            for i in spike_positions:
                df_cb_row = df_custom_base_year
                df_cs_row = df_custom_scen_year
                hour = df_custom_scen_year.loc[i, 'hour']

                # make 'spike' column equal to '1' (redundant, added for completeness)
                df_cb_row.loc[max(0, i-GSw_hours_before_spike):min(len(df_cb_row)-1, i+GSw_hours_after_spike), 'spike'] = 1
                df_cs_row.loc[max(0, i-GSw_hours_before_spike):min(len(df_cs_row)-1, i+GSw_hours_after_spike), 'spike'] = 1

                # drop redundant rows
                df_cb_row = df_cb_row.iloc[max(0, i-GSw_hours_before_spike):min(len(df_cb_row)-1, i+GSw_hours_after_spike)].reset_index(drop=True)
                df_cs_row = df_cs_row.iloc[max(0, i-GSw_hours_before_spike):min(len(df_cs_row)-1, i+GSw_hours_after_spike)].reset_index(drop=True)

                # drop redundant columns
                df_cb_row = df_cb_row.drop(columns=['Case', 'market_stage'])
                df_cs_row = df_cs_row.drop(columns=['Case', 'market_stage'])

                # check if both dataframes are empty
                if (df_cb_row.empty) and (df_cs_row.empty):
                    continue

                # y1: battery generation (base vs scenario); y2: price (base vs scenario)
                save_twin_axis_plot(
                    ax1_series=[{'x': df_cb_row['hour'], 'y': df_cb_row['gen'], 'color': 'black', 'label': 'Gen: LDES_only_wo_Multi-Day - UC'},
                                {'x': df_cs_row['hour'], 'y': df_cs_row['gen'], 'color': 'brown', 'label': 'Gen: LDES_only_w_Multi-Day - MD'}],
                    ax2_series=[{'x': df_cb_row['hour'], 'y': df_cb_row['price'], 'color': 'black', 'linestyle': '--', 'label': 'Price: LDES_only_wo_Multi-Day - UC'},
                                {'x': df_cs_row['hour'], 'y': df_cs_row['price'], 'color': 'brown', 'linestyle': '--', 'label': 'Price: LDES_only_w_Multi-Day - MD'}],
                    ax1_ylabel='Generation [MWh]', ax2_ylabel='Mean Wholesale Price [$/MWh]', xlabel='Hours',
                    ax1_color='black', ax2_color='black', show_legend=True,
                    suptitle='Battery Generation and Mean Wholesale Price',
                    save_path=os.path.join(plot_dir,str(year),'spikes_batterygen_price'+"_"+"_"+str(year)+'_h'+str(hour)+".jpg"))

        # -- plot 1.5: y1-battery reserves; y2-price --
        # recreate the reserves data to keep only the technology specified by the GSw_res_tag+GSw_prcgen_spikes_tech switches: 
        # need to account for the reserves tag added to technologies in the name when filtering!
        df_res_tech = df_all_res_nat[df_all_res_nat['tech']==GSw_res_tag+GSw_prcgen_spikes_tech].reset_index(drop=True)
        df_res_tech = df_res_tech.drop(columns='tech')
        df_res_custom = pd.merge(df_res_tech, df_price_spikes, on=['Year','hour'], how="left").fillna(0).reset_index(drop=True)
        df_res_custom = df_res_custom.sort_values(by=['market_stage','Case','Year','hour'], ascending=True).reset_index(drop=True)
        
        # keep only the data for custom scenarios and market stages for the 'base' and 'scen' scenarios
        df_res_custom_base = df_res_custom[(df_res_custom['Case']==GSw_scen_spikes_base) & (df_res_custom['market_stage']==GSw_ms_spikes_base)].reset_index(drop=True) 
        df_price_custom_base = df_price_plot[(df_price_plot['Case']==GSw_scen_spikes_base) & (df_price_plot['market_stage']==GSw_ms_spikes_base)].reset_index(drop=True) 
        df_custom_base = pd.merge(df_res_custom_base, df_price_custom_base, on=['Case','Year','hour','market_stage','spike'], how="left").fillna(0)

        df_res_custom_scen = df_res_custom[(df_res_custom['Case']==GSw_scen_spikes_scen) & (df_res_custom['market_stage']==GSw_ms_spikes_scen)].reset_index(drop=True) 
        df_price_custom_scen = df_price_plot[(df_price_plot['Case']==GSw_scen_spikes_scen) & (df_price_plot['market_stage']==GSw_ms_spikes_scen)].reset_index(drop=True) 
        df_custom_scen = pd.merge(df_res_custom_scen, df_price_custom_scen, on=['Case','Year','hour','market_stage','spike'], how="left").fillna(0)

        # iterate over years
        for year in all_years_list:
            print(f'   -- Checking for battery reserves price spikes: year={year} --')
            df_custom_base_year = df_custom_base[df_custom_base['Year']==int(year)].reset_index(drop=True)
            df_custom_scen_year = df_custom_scen[df_custom_scen['Year']==int(year)].reset_index(drop=True)

            # find price spike periods (vectorized, see note above)
            spike_positions = df_custom_scen_year.index[df_custom_scen_year['spike'] == 1]
            for i in spike_positions:
                df_cb_row = df_custom_base_year
                df_cs_row = df_custom_scen_year
                hour = df_custom_scen_year.loc[i, 'hour']

                # make 'spike' column equal to '1' (redundant, added for completeness)
                df_cb_row.loc[max(0, i-GSw_hours_before_spike):min(len(df_cb_row)-1, i+GSw_hours_after_spike), 'spike'] = 1
                df_cs_row.loc[max(0, i-GSw_hours_before_spike):min(len(df_cs_row)-1, i+GSw_hours_after_spike), 'spike'] = 1

                # drop redundant rows
                df_cb_row = df_cb_row.iloc[max(0, i-GSw_hours_before_spike):min(len(df_cb_row)-1, i+GSw_hours_after_spike)].reset_index(drop=True)
                df_cs_row = df_cs_row.iloc[max(0, i-GSw_hours_before_spike):min(len(df_cs_row)-1, i+GSw_hours_after_spike)].reset_index(drop=True)

                # drop redundant columns
                df_cb_row = df_cb_row.drop(columns=['Case', 'market_stage'])
                df_cs_row = df_cs_row.drop(columns=['Case', 'market_stage'])

                # check if both dataframes are empty
                if (df_cb_row.empty) and (df_cs_row.empty):
                    continue

                # y1: battery reserves (base vs scenario); y2: price (base vs scenario)
                save_twin_axis_plot(
                    ax1_series=[{'x': df_cb_row['hour'], 'y': df_cb_row['gen'], 'color': 'blue', 'label': 'Gen: LDES_only_wo_Multi-Day - UC'},
                                {'x': df_cs_row['hour'], 'y': df_cs_row['gen'], 'color': 'brown', 'label': 'Gen: LDES_only_w_Multi-Day - MD'}],
                    ax2_series=[{'x': df_cb_row['hour'], 'y': df_cb_row['price'], 'color': 'blue', 'linestyle': '--', 'label': 'Price: LDES_only_wo_Multi-Day - UC'},
                                {'x': df_cs_row['hour'], 'y': df_cs_row['price'], 'color': 'brown', 'linestyle': '--', 'label': 'Price: LDES_only_w_Multi-Day - MD'}],
                    ax1_ylabel='Generation [MWh]', ax2_ylabel='Mean Wholesale Price [$/MWh]', xlabel='Hours',
                    ax1_color='black', ax2_color='black', show_legend=True,
                    suptitle='Battery Generation and Mean Wholesale Price',
                    save_path=os.path.join(plot_dir,str(year),'spikes_batteryres_price'+"_"+"_"+str(year)+'_h'+str(hour)+".jpg"))



    # -- plot 2.1: create stacked generation plot for all years --
    print('\n   -- Plotting stacked generation/reserves for each scenario and market stage through', max(all_years_list), '--   \n')

    # (source df, ylabel, suptitle suffix, sort techs into sorted_name_tech order, filename prefix)
    stacked_year_variants = [
        (df_all_gen, 'Generation [MWh]', 'Annual Generation', True, 'generation_stacked', (0.5, -0.35), 8),
        (df_all_res, 'Reserves Procurement [MWh]', 'Annual Reserves Procurement through '+max(all_years_list), False, 'reserves_stacked', (0.5, -0.35), 8),
        (df_all_genres, 'Generation+Reserves [MWh]', 'Combined Annual Generation and Reserves Procurement through '+max(all_years_list), True, 'generation_reserves_stacked', (0.5, -0.25), 5),
    ]
    for df_source, ylabel, suptitle_suffix, sort_techs, filename_prefix, legend_bbox, legend_fontsize in stacked_year_variants:
        df_stacked = df_source.groupby(by=['Year','Case','tech','market_stage'], as_index=False).sum(numeric_only=True).reset_index(drop=True)

        for ms in markets_list:
            ms_name = map_name_market.loc[map_name_market.market == ms, 'rename'].iloc[0]
            df_ms = df_stacked[df_stacked['market_stage']==ms_name]

            for scen in scenarios_list:
                scen_name = map_name_scenario.loc[map_name_scenario.scenario == scen, 'rename'].iloc[0]
                print(f'   -- Plotting stacked generation/reserves: scenario={scen_name}, market_stage={ms_name} --')
                df_plot = df_ms[df_ms['Case']==scen_name]

                # check if the dataframe is empty
                if df_plot.empty:
                    continue

                save_stacked_bar_by_tech(
                    df_plot, index_col='Year', value_col='gen', colors=map_color_tech['color'],
                    sorted_techs=sorted_name_tech, sort_techs=sort_techs,
                    xlabel='Year', ylabel=ylabel, suptitle=ms_name+': '+suptitle_suffix, title='Scenario: '+scen_name,
                    save_path=os.path.join(plot_dir, filename_prefix+'_'+ms+'_'+scen_name+".jpg"),
                    legend_bbox_to_anchor=legend_bbox, legend_fontsize=legend_fontsize)



    # -- enable plots #3 and #4 below, which are 8760 and can take a while to run --
    if GSw_prcgen_hourly ==1:

        # -- plot 3.1-3.3: create comparative (for all scenarios) generation/reserves/generation+reserves stacked bars for a given year --
        # NOTE: sort_techs=True now also applies the "keep only techs present" filter used by the yearly stacked
        # plots above; the previous unfiltered version here would KeyError if a tech in sorted_name_tech was absent.
        hourly_stacked_variants = [
            (df_all_gen, 'generation', 'Generation [MWh]', 'Hourly Generation', True, 'hourly_generation_stacked', (0.5, -0.35), 8),
            (df_all_res, 'reserves', 'Reserves Procurement [MWh]', 'Hourly Reserves Procurement', False, 'hourly_reserves_stacked', (0.5, -0.35), 8),
            (df_all_genres, 'generation+reserves', 'Generation+Reserves [MWh]', 'Hourly Generation and Reserves Procurement', False, 'hourly_generation_reserves_stacked', (0.5, -0.25), 5),
        ]
        for df_source, print_label, ylabel, suptitle_prefix, sort_techs, filename_prefix, legend_bbox, legend_fontsize in hourly_stacked_variants:
            print('\n   -- Plotting stacked '+print_label+' in '+str(GSw_year)+' --   \n')

            # switch to sum all years or plot individual year
            if GSw_year==1:
                df_stacked = df_source.groupby(by=['Case','hour','tech','market_stage'], as_index=False).sum(numeric_only=True).reset_index(drop=True)
                df_stacked.Year = 'All'
                title_year = " (2021-2035)"
            else:
                df_stacked = df_source[df_source.Year==GSw_year].reset_index(drop=True)
                title_year = " in "+str(GSw_year)

            df_stacked = df_stacked.drop(columns='Year')
            for ms in markets_list:
                ms_name = map_name_market.loc[map_name_market.market == ms, 'rename'].iloc[0]
                df_ms = df_stacked[df_stacked['market_stage']==ms_name]

                for scen in scenarios_list:
                    scen_name = map_name_scenario.loc[map_name_scenario.scenario == scen, 'rename'].iloc[0]
                    print(f'   -- Plotting stacked hourly {print_label}: scenario={scen_name}, market_stage={ms_name} --')
                    df_plot = df_ms[df_ms['Case']==scen_name]

                    # check if the dataframe is empty
                    if df_plot.empty:
                        continue

                    save_stacked_bar_by_tech(
                        df_plot, index_col='hour', value_col='gen', colors=map_color_tech['color'],
                        sorted_techs=sorted_name_tech, sort_techs=sort_techs,
                        xlabel='Hour', ylabel=ylabel, suptitle=suptitle_prefix+title_year, title='Scenario: '+scen_name,
                        save_path=os.path.join(plot_dir, str(GSw_year), filename_prefix+'_'+ms+'_'+scen_name+'_'+str(GSw_year)+".jpg"),
                        legend_bbox_to_anchor=legend_bbox, legend_fontsize=legend_fontsize)


        # -- plot 4.1-4.3: create hourly, year-specific generation/reserves/generation+reserves and price plots --
        bar_scatter_variants = [
            (df_all_gen_nat, 'generation and price', 'Generation [MWh]', 'Generation [MWh]\n\n', 'price_and_generation_by_hour'),
            (df_all_res_nat, 'reserves and price', 'Reserves [MWh]', 'Reserves Procurement [MWh]\n\n', 'price_and_reserves_by_hour'),
            (df_all_genres_nat, 'generation+reserves and price', 'Reserves [MWh]', 'Reserves Procurement [MWh]\n\n', 'price_and_generation_reserves_by_hour'),
        ]
        for df_source, print_label, ax1_ylabel, ax1_bar_label, filename_prefix in bar_scatter_variants:
            print('\n   -- Plotting combined hourly '+print_label+' results for each scenario for year', GSw_year, '--   \n')

            # switch to sum all years or plot individual year
            if GSw_year==1:
                df_value_plot = df_source.groupby(by=['Case','hour','market_stage'], as_index=False).sum(numeric_only=True).reset_index(drop=True)
                df_value_plot.Year = 'All'
                df_all_price_plot = df_all_price_nat.groupby(by=['Case','hour','market_stage'], as_index=False).mean(numeric_only=True).reset_index(drop=True)
                df_all_price_plot.Year = 'All'
            else:
                df_value_plot = df_source[df_source.Year==GSw_year].reset_index(drop=True)
                df_all_price_plot = df_all_price_nat[df_all_price_nat.Year==GSw_year].reset_index(drop=True)

            # plot
            for ms in markets_list:
                ms_name = map_name_market.loc[map_name_market.market == ms, 'rename'].iloc[0]
                df_value_ms = df_value_plot[df_value_plot['market_stage']==ms_name]
                df_price_ms = df_all_price_plot[df_all_price_plot['market_stage']==ms_name]

                for scen in scenarios_list:
                    # keep only the data related to the plotted scenario
                    scen_name = map_name_scenario.loc[map_name_scenario.scenario == scen, 'rename'].iloc[0]
                    print(f'   -- Plotting combined hourly {print_label}: scenario={scen_name}, market_stage={ms_name} --')
                    df_value_scen = df_value_ms[df_value_ms['Case']==scen_name].reset_index(drop=True)
                    df_price_scen = df_price_ms[df_price_ms['Case']==scen_name].reset_index(drop=True)

                    # aggregate value
                    df_value_scen = df_value_scen.groupby(by=['Year','Case','hour','market_stage'], as_index=False).sum(numeric_only=True).reset_index(drop=True)

                    # merge price and value plots
                    df_plot = pd.merge(df_value_scen, df_price_scen, on=['Year','Case','hour','market_stage'], how="left")

                    save_twin_axis_plot(
                        ax1_series=[{'x': df_plot['hour'], 'y': df_plot['gen'], 'label': ax1_bar_label}],
                        ax2_series=[{'x': df_plot['hour'], 'y': df_plot['price'], 'color': 'k', 'label': 'Mean Wholesale Price [$/MWh]'}],
                        ax1_ylabel=ax1_ylabel, ax2_ylabel='Mean Wholesale Price [$/MWh]', xlabel='Hours',
                        ax1_kind='bar', ax2_kind='scatter', ax1_color='b', ax2_color='k',
                        ax1_labelpad=20, ax2_labelpad=20, title_fontsize=12,
                        # fixed: previously used a stale 'out' left over from the initial per-scenario data-gather
                        # loop above, so every plot here showed the same (last market stage's) title regardless
                        # of which market stage was actually being plotted
                        suptitle=map_title_out.loc[map_title_out.out == 'price_and_generation_by_hour_'+ms, 'title'].iloc[0]+" in "+str(GSw_year),
                        title='Scenario: '+scen_name,
                        save_path=os.path.join(plot_dir, str(GSw_year), filename_prefix+'_'+ms+'_'+scen_name+"_"+str(GSw_year)+".jpg"))


    # -- plot 5: plot and output national price duration for given year -- 
    if GSw_prcgen_priceduration == 1: 
        print('\n   ----- Formatting the price duration curve for year '+str(GSw_year)+' -----\n')
        # switch to sum all years or plot individual year
        if GSw_year==1:
            # prices
            df_price_duration_plot = df_all_price_nat.groupby(by=['Case','hour','market_stage'], as_index=False).mean(numeric_only =True).reset_index(drop=True)
            df_price_duration_plot.Year = 'All'
            title_year = f" Years (1-{max([int(x) for x in all_years_list])})"

        else:
            # price
            df_price_duration_plot = df_all_price_nat[df_all_price_nat.Year==GSw_year].reset_index(drop=True)
            title_year = " in "+str(GSw_year)
        
        df_price_duration_plot = df_price_duration_plot.drop(columns=['Year']).reset_index(drop=True)
        
        # loop over market stages
        for ms in markets_list:
            ms_name = map_name_market.loc[map_name_market.market == ms, 'rename'].iloc[0]
            print(f'   -- Plotting price duration curve: market_stage={ms_name} --')
            df_plot = df_price_duration_plot[df_price_duration_plot['market_stage']==ms_name]

            # unmelt the dataframe
            df_plot = df_plot.pivot(index='hour', columns='Case',values='price').reset_index()

            # sort each column
            for col in df_plot.columns:
                df_plot[col] = df_plot[col].sort_values(ascending=False).reset_index(drop=True)
        
            # ... except for 'hour'
            df_plot['hour'] = df_plot['hour'].sort_values(ascending=True).reset_index(drop=True)

            # plot
            df_plot.set_index('hour').plot(figsize=(10,5), grid=True)
                
            # axes names and fonts
            plt.xlabel("Hour", fontsize=10)
            plt.ylabel('Mean Wholesale Price [$/MWh]', fontsize=10)
            plt.suptitle('Price duration curve '+title_year, fontsize=12)
                
            # axes numbers
            plt.xticks(fontsize=8, rotation=80)
            plt.yticks(fontsize=8)

            # legend position: lower center
            plt.legend(df_plot.iloc[:,0:df_plot.shape[1]].columns,
                        bbox_to_anchor=[0.5, -0.3],  # move the legend -0.3 below the y-axis reference point
                        loc='upper center', ncol=2, borderaxespad=0.25,
                        fontsize=8)
            plt.subplots_adjust(bottom=0.3)     # leave space at the bottom of the plot for the legend

            # save figure
            plot_dir_year = os.path.join(plot_dir,str(GSw_year))
            if not os.path.exists(plot_dir_year):
                os.makedirs(plot_dir_year)
            save_figure(os.path.join(plot_dir_year,"price_duration_nat_"+ ms +str(GSw_year)+".jpg"))
            plt.close()

            # save dataframe
            df_plot.to_csv(os.path.join(plot_dir_year,"price_duration_nat_" + ms +str(GSw_year)+".csv"))


def plot_capacity_price():
    """
    Plot capacity market prices by year for each scenario.
    """
    for scenario in scenarios_list:
        print('\n   -- Plotting capacity price for scenario:', scenario, '--   \n')
        # get scenario directory
        scen_dir = os.path.join(root_dir,scenario)
        plot_capacity_price_by_year(scen_dir=scen_dir, scenario=scenario)


def plot_npv_by_tech(first_stage: bool):
    """
    Plot cumulative cash flows (NPV) by technology, per-tech and grouped, plus a stacked
    cumulative-cashflows summary. If first_stage=True, restrict each scenario's data to
    its first market stage (using get_first_stage / get_filename_for_npv_first_stage_results).
    """
    stage_label = " first stage" if first_stage else ""
    title_suffix = " First Stage" if first_stage else ""
    filename_infix = "_first_stage_" if first_stage else "_"

    # loop over results
    df={}
    for result in npv_by_tech_results_list:
        out = map_results_out.loc[map_results_out.result == result, 'out'].iloc[0]
        print(f'\n>>>>> Gathering data for net present value results for: {result}{stage_label} <<<<<\n')
        df_out={}

        # loop over scenarios
        for scenario in scenarios_list:
            print(f'   -- Gathering {result}: scenario={scenario} --')
            scen_dir = os.path.join(root_dir,scenario)
            dfin={}

            fs = get_first_stage(scenario=scenario) if first_stage else None
            res_dir = resolve_result_path(scen_dir, result, first_stage=fs)
            if res_dir is None:
                continue

            dfin=read_workbook(res_dir, sheet_name=None)
            if 'Description' in dfin: del dfin['Description']

            # if this reads in the costs, then assign negative values
            if result == 'cost_by_tech':
                dfin = make_values_negative(dfin)

                # assign scenario within the dataframes
                for key in dfin.keys():
                    dfin[key]['Case'] = scenario    # add 'Case' (scenario) column

            # merge scenarios
            if not df_out: df_out = dfin
            else:
                df_out = concat_dicts_of_dfs(df_out,dfin)

        # merge results
        if not df: df = df_out
        else:
            df = merge_dicts_of_dfs(df,df_out, on='Case')


    # collect data for all technologies in a single dataframe
    df_all=pd.DataFrame({})
    for tech in all_techs_list:
        if tech not in df:
            continue

        # rename technologies w/ custom names
        tech_name = map_name_tech.loc[map_name_tech.tech == tech, 'rename'].iloc[0]
        df_tech = df[tech]
        # create aggregate dataframe
        df_tech['tech'] = tech_name
        df_all = pd.concat([df_all,df_tech])

        # rename scenarios w/ custom names
        df_all.replace({'Case':map_name_scenario.set_index('scenario')['rename']}, inplace=True)


    # sum gas-ct and gas-t into gas-ct
    new_row = df_all.loc[(df_all['tech']=='Gas-CT') | (df_all['tech']=='Gas-T')]
    new_row = new_row.groupby('Case').sum().reset_index()
    new_row['tech'] = 'Gas-CT'
    df_all = df_all[~df_all['tech'].isin(['Gas-CT','Gas-T'])]
    df_all = pd.concat([df_all,new_row]).reset_index()

    # -- plot one technology at a time --
    for tech in all_techs_list:

        print(f'\n   -- Plotting results for technology{stage_label}:', tech, '--   \n')
        tech_name = map_name_tech.loc[map_name_tech.tech == tech, 'rename'].iloc[0]
        # skip the loop and continue for aggregated technology
        if tech_name == 'Gas-T': continue

        df_plot = df_all[df_all['tech']==tech_name].drop(columns=['tech'])

        # check if the dataframe is empty (e.g. tech present in all_techs_list but never
        # gathered because its sheet was missing from every scenario's workbook) -- must
        # check before combine_startup_shutdown_columns, since its "keep only non-zero
        # columns" step drops every column (including 'Case') on a 0-row frame and crashes
        if df_plot.empty:
            print(f"No data available for {tech_name}{stage_label}.")
            continue

        # rename columns w/ custom names
        df_plot = df_plot.rename(columns=map_name_cost.set_index('cost')['rename'].to_dict())
        df_plot = df_plot.rename(columns=map_name_rev.set_index('rev')['rename'].to_dict())

        # calculate dots
        df_sum = df_plot.copy(deep=True)
        df_sum['NPV'] = df_sum.drop(['Case'], axis=1).sum(axis=1)

        # keep only the non-zero values and respective colors

        df_plot, map_color_ordered_list = combine_startup_shutdown_columns(
            df = df_plot,
            map_name_cost=map_name_cost,
            map_color_df=map_color_npv,
            column_name='npv'
        )

        if not first_stage:
            # Reorder columns to have costs first then revenues
            sorted_npv_columns = [column for column in map_color_npv["npv"] if column in df_plot]
            df_plot = df_plot[["Case"] + sorted_npv_columns]
            plot_colors = [map_color_npv[map_color_npv['npv'] == column]['color'].values[0] for column in sorted_npv_columns]
        else:
            plot_colors = map_color_ordered_list

        # plot stack
        df_plot.set_index('Case', inplace=True)
        if df_plot.empty:
            print(f"No data available for {tech_name}{stage_label}.")
            continue
        df_plot.plot(kind='barh', stacked=True, color=plot_colors)

        # axes names and fonts
        plt.ylabel(map_ylabel_out.loc[map_ylabel_out.out == out, 'ylabel'].iloc[0], fontsize=10)
        plt.title(map_title_out.loc[map_title_out.out == out, 'title'].iloc[0]+title_suffix+": "+tech_name, fontsize=12)

        # axes numbers
        plt.xticks(fontsize=8, rotation=30)
        plt.yticks(fontsize=8)

        # legend position: lower center
        plt.legend(bbox_to_anchor=[+0.2, -0.25],  # move the legend -0.3 below the y-axis reference point
                    loc='upper center', ncol=5, borderaxespad=0.0,
                    fontsize=8)

        plt.tight_layout()

        # plot dots on top of each stack
        for i, row in df_sum.iterrows():
            x = row['NPV']
            y = row["Case"]
            plt.plot(x, y, 'ko')

        # save
        save_figure(os.path.join(plot_dir,out+filename_infix+tech+".jpg"), bbox_inches='tight')
        plt.close()


    # save dataframes with all data
    df_all.to_csv(os.path.join(plot_dir,"df_npv_by_tech.csv"))

    # -- plot grouped results --
    print(f'\n   -- Plotting grouped results for all technologies{stage_label} --   \n')

    # df_all: stacked
    df_all['NPV'] = df_all.drop(['Case','tech'], axis=1).sum(axis=1)
    df_all = df_all[['Case','tech','NPV']]
    df_all = df_all.groupby(by=['Case','tech'], as_index=False).sum().reset_index(drop=True)

    # plot grouped bar chart for NPV
    df_pivot = df_all.pivot(index='tech', columns='Case', values='NPV')
    df_pivot.plot(kind='bar', rot=0)

    # axes names and fonts
    plt.xlabel("Technology", fontsize=10)
    plt.ylabel(map_ylabel_out.loc[map_ylabel_out.out == out, 'ylabel'].iloc[0], fontsize=10)
    plt.suptitle(map_title_out.loc[map_title_out.out == out, 'title'].iloc[0]+title_suffix, fontsize=12)

    # axes numbers
    plt.xticks(fontsize=8, rotation=30)
    plt.yticks(fontsize=8)

    # legend position: lower center
    plt.legend(title='Scenario',bbox_to_anchor=[+1.0, 0.5], # move the legend -0.3 below the y-axis reference point
                loc='center left', ncol=1, borderaxespad=0.25,
                fontsize=8)
    plt.subplots_adjust(bottom=0.15, right=0.55)         # leave space at the bottom of the plot for the legend

    # save
    save_figure(os.path.join(plot_dir,out+filename_infix+'grouped'+".jpg"))
    plt.close()

     # Plot Stacked Cumulative Cashflows

    df_all = pd.read_csv(os.path.join(plot_dir,"df_npv_by_tech.csv"), index_col = 0)
    df_all.drop(columns="index", inplace=True)

    print('\n   -- Plotting cumulative cashflows --   \n')

    df_plot = df_all.groupby(["Case"], sort=False).sum().reset_index()
    df_plot.drop(columns=["tech"], inplace=True)

    # rename columns w/ custom names
    df_plot = df_plot.rename(columns=map_name_cost.set_index('cost')['rename'].to_dict())
    df_plot = df_plot.rename(columns=map_name_rev.set_index('rev')['rename'].to_dict())

    # convert to $ Billions

    df_plot[df_plot.select_dtypes(include='number').columns] *= 1/1e9

    # calculate dots
    df_sum = df_plot.copy(deep=True)
    df_sum['NPV'] = df_sum.drop(['Case'], axis=1).sum(axis=1)

    # keep only the non-zero values and respective colors

    df_plot, map_color_ordered_list = combine_startup_shutdown_columns(
        df = df_plot,
        map_name_cost=map_name_cost,
        map_color_df=map_color_npv,
        column_name='npv'
    )

    # combine operating reserve/cost columns and update the NPV color mapping
    df_plot, colors = combine_operating_reserves_and_costs(df_plot, map_color_npv)

    # Reorder columns to have costs first then revenues
    sorted_npv_columns = [column for column in map_color_cost["cost"] if column in df_plot] + ["Operating Costs", "Operating Reserves"] + [column for column in map_color_rev["rev"] if column in df_plot]
    df_plot = df_plot[["Case"] + sorted_npv_columns]

    sorted_colors = [colors[colors['npv'] == column]['color'].values[0] for column in sorted_npv_columns]

    df_plot = df_plot.iloc[::-1].reset_index(drop=True)
    df_sum = df_sum.iloc[::-1].reset_index(drop=True)

    # plot stack
    df_plot.set_index('Case', inplace=True)
    df_plot.plot(kind='barh', stacked=True, color=sorted_colors)

    # axes names and fonts
    plt.ylabel("Scenario", fontsize=10, rotation=90)
    plt.xlabel("Cashflows [$ Billions]", fontsize=10)
    plt.title("Cumulative Cashflows", fontsize=12)

    # axes numbers
    plt.xticks(fontsize=8, rotation=30)
    plt.yticks(fontsize=8)

    # legend position: lower center
    plt.legend(bbox_to_anchor=[+0.2, -0.25],  # move the legend -0.3 below the y-axis reference point
                loc='upper center', ncol=5, borderaxespad=0.0,
                fontsize=8)

    plt.tight_layout()

    # plot dots on top of each stack
    for i, row in df_sum.iterrows():
        x = row['NPV']
        y = row["Case"]
        plt.plot(x, y, 'ko')

    # save
    save_figure(os.path.join(plot_dir,"npv_cumulative.jpg"), bbox_inches='tight')
    plt.close()


def plot_npv_by_investor(first_stage: bool):
    """
    Plot cumulative cash flows (NPV) by investor, per-investor and grouped, plus a
    grouped-stacked summary. If first_stage=True, restrict each scenario's data to its
    first market stage (using get_first_stage / get_filename_for_npv_first_stage_results).

    Note: the first_stage=True path preserves a pre-existing bug from the original
    "first stage" block: the operating-reserves/operating-costs combination step below
    reads from `df_plot` (a leftover from the per-investor loop, indexed by Case for a
    single investor) instead of `df_all_original` (indexed 0..N across all investors),
    same as the non-first-stage path does. Because the indexes don't align, inserting
    into df_all_original there silently produces misaligned/NaN "Operating Reserves"/
    "Operating Costs" values in the first-stage grouped-stacked plot. Kept as-is per the
    "no behavior change" refactor; flagged here for a follow-up fix if desired.
    """
    stage_label = " first stage" if first_stage else ""
    title_suffix = " First Stage" if first_stage else ""
    filename_infix = "_first_stage_" if first_stage else "_"

    # loop over results
    df={}

    for result in npv_by_investor_results_list:
        out = map_results_out.loc[map_results_out.result == result, 'out'].iloc[0]
        print('\n>>>>> Gathering net present value results for:', result, '<<<<<\n')
        df_out={}

        # loop over scenarios
        for scenario in scenarios_list:
            print(f'   -- Gathering {result}: scenario={scenario} --')
            scen_dir = os.path.join(root_dir,scenario)
            dfin={}

            fs = get_first_stage(scenario=scenario) if first_stage else None
            res_dir = resolve_result_path(scen_dir, result, first_stage=fs)
            if res_dir is None:
                continue

            dfin=read_workbook(res_dir, sheet_name=None)
            if 'Description' in dfin: del dfin['Description']

            # if this reads in the costs, then assign negative values
            if result == 'cost_by_investor':
                dfin = make_values_negative(dfin)

                # assign scenario within the dataframes
                for key in dfin.keys():
                    dfin[key]['Case'] = scenario    # add 'Case' (scenario) column

            # merge scenarios
            if not df_out: df_out = dfin
            else:
                df_out = concat_dicts_of_dfs(df_out,dfin)

        # merge results
        if not df: df = df_out
        else:
            df = merge_dicts_of_dfs(df,df_out, on='Case')


    # plot one investor at a time
    df_all=pd.DataFrame({})
    for inv in all_investors_list:
        if inv not in df:
            continue

        print(f'\n   -- Plotting results for investor{stage_label}:', inv, '--   \n')
        inv_name = map_name_inv.loc[map_name_inv.inv == inv, 'rename'].iloc[0]
        df_plot = df[inv]

        # check if the dataframe is empty -- must check before combine_startup_shutdown_columns,
        # since its "keep only non-zero columns" step drops every column (including 'Case')
        # on a 0-row frame and crashes
        if df_plot.empty:
            print(f"No data available for {inv_name}{stage_label}.")
            continue

        # rename scenarios w/ custom names
        df_plot.replace({'Case':map_name_scenario.set_index('scenario')['rename']}, inplace=True)

        # rename columns w/ custom names
        df_plot = df_plot.rename(columns=map_name_cost.set_index('cost')['rename'].to_dict())
        df_plot = df_plot.rename(columns=map_name_rev.set_index('rev')['rename'].to_dict())

        # calculate dots
        df_sum = df_plot.copy()
        df_sum['NPV'] = df_sum.drop(['Case'], axis=1).sum(axis=1)

        # keep only the non-zero values and respective colors

        df_plot, map_color_ordered_list = combine_startup_shutdown_columns(
            df = df_plot,
            map_name_cost=map_name_cost,
            map_color_df=map_color_npv,
            column_name='npv'
        )

        # plot
        df_plot.set_index('Case', inplace=True)
        df_plot.plot(kind='barh', stacked=True, color=map_color_ordered_list)

        # axes names ant fonts
        plt.xlabel(map_ylabel_out.loc[map_ylabel_out.out == out, 'ylabel'].iloc[0], fontsize=10)
        plt.suptitle(map_title_out.loc[map_title_out.out == out, 'title'].iloc[0]+title_suffix+": "+inv_name, fontsize=12)

        # axes numbers
        plt.xticks(fontsize=8, rotation=30)
        plt.yticks(fontsize=8)

        # legend position: lower center
        plt.legend(bbox_to_anchor=[+0.4, -0.18],  # move the legend -0.3 below the y-axis reference point
                loc='upper center', ncol=4, borderaxespad=0.0,
                fontsize=8)
        plt.subplots_adjust(left=0.3, bottom=0.25)     # leave space at the bottom of the plot for the legend

        # plot dots on top of each stack
        for i, row in df_sum.iterrows():
            x = row['NPV']
            y = i
            plt.plot(x, y, 'ko')

        # save
        save_figure(os.path.join(plot_dir,out+filename_infix+inv+".jpg"))
        plt.close()

        # create aggregate dataframe
        df_plot['inv'] = inv_name
        df_all = pd.concat([df_all,df_plot])

    # save dataframes with all data
    df_all.to_csv(os.path.join(plot_dir,"df_npv_by_investor.csv"))

    # calculate NPV
    print(f'\n   -- Plotting grouped results for all investors{stage_label} --   \n')

    df_all = df_all.reset_index()
    # keep a copy of the original to generate stacked plot
    df_all_original = df_all.copy(deep=True)
    df_all['NPV'] = df_all.drop(['Case','inv'], axis=1).sum(axis=1)
    df_all = df_all[['Case','inv','NPV']]
    df_all = df_all.groupby(by=['Case','inv'], as_index=False).sum().reset_index(drop=True)

    # plot grouped bar chart for NPV
    df_pivot = df_all.pivot(index='inv', columns='Case', values='NPV')
    df_pivot.plot(kind='bar', rot=0)

    # axes names and fonts
    plt.xlabel("Investor", fontsize=10)
    plt.ylabel(map_ylabel_out.loc[map_ylabel_out.out == out, 'ylabel'].iloc[0], fontsize=10)
    plt.suptitle(map_title_out.loc[map_title_out.out == out, 'title'].iloc[0]+title_suffix, fontsize=12)

    # axes numbers
    plt.xticks(fontsize=8, rotation=60)
    plt.yticks(fontsize=8)

    # legend position: lower center
    plt.legend(title='Scenario',bbox_to_anchor=[+1.0, 0.5], # move the legend -0.3 below the y-axis reference point
                loc='center left', ncol=1, borderaxespad=0.25,
                fontsize=8)
    plt.subplots_adjust(bottom=0.20, right=0.55)         # leave space at the bottom of the plot for the legend

    # save
    save_figure(os.path.join(plot_dir,out+filename_infix+'grouped'+".jpg"))
    plt.close()

    ## ----------- plot stacked grouped plot for all investors--------##
    ##----------------------------------------------------------------##

    # Overwrite out value to get proper labe;ls and titles
    out = 'npv_by_investor_grouped_stacked'


    all_costs_and_rev_columns = sorted_name_cost + map_name_rev['rename'].to_list()

    all_cashflow_columns_combined = [column for column in all_costs_and_rev_columns if (column in df_all_original.columns and column not in ['inv', 'Case'])]

    df_all_original = df_all_original[['Case', 'inv'] + all_cashflow_columns_combined]

    df_all_original[all_cashflow_columns_combined] = df_all_original[all_cashflow_columns_combined] / 1e9 # convert to Billion $

    # combine operating reserve/cost columns and update the NPV color mapping
    # NOTE: first_stage path intentionally sums from df_plot here (leftover from the loop
    # above), reproducing a pre-existing bug from the original "first stage" block -- see
    # the function docstring.
    reserves_costs_source = df_plot if first_stage else df_all_original
    df_all_original, colors = combine_operating_reserves_and_costs(df_all_original, map_color_npv, source_df=reserves_costs_source)

    # update all_cashflow columns with new columns
    all_cashflow_columns = [column for column in df_all_original.columns if column not in ['inv', 'Case']]

    # plot grouped bar chart for NPV
    df_pivot = df_all_original.pivot(index='inv', columns='Case', values=all_cashflow_columns)

    fig, ax = plt.subplots()
    # Grouped bar by investors, width of each bar
    bar_width = 0.3
    bar_spacing = 0.2
    group_spacing = 0.8

    cases = df_all_original["Case"].unique()
    investors = df_all_original["inv"].unique()

    # position of each investor
    x_pos = [i * (len(cases) * (bar_width + bar_spacing) + group_spacing) for i in range(len(investors))]

    max_sum = df_all_original[all_cashflow_columns].sum(axis=1).max()
    min_sum = df_all_original[all_cashflow_columns].min(axis=1).min()

    p_labels = []
    n_labels = []

    for i, case in enumerate(cases):
        # Data for this case
        df_case = df_pivot[[(cashflow_type, case) for cashflow_type in all_cashflow_columns]]

        # position stacked bars
        p_bottoms = [0] * len(investors)
        n_bottoms = [0] * len(investors)

        for j, case_tup in enumerate(df_case.columns):
            cashflow_type, case = case_tup
            heights = df_case[case_tup].values
            p_heights = [h if h > 0 else 0 for h in heights]
            n_heights = [h if h < 0 else 0 for h in heights]

            position = [pos + i * (bar_width + bar_spacing) for pos in x_pos]

            # keep track of positive and negative labels to add to legend in poroper order
            if i == 0:
                if sum(heights) >= 0:
                    p_labels.append(cashflow_type)
                else:
                    n_labels.append(cashflow_type)

            # add positive bars
            ax.bar(
                position,
                p_heights,
                bottom=p_bottoms,
                color = colors[colors['npv'] == cashflow_type]['color'].values[0],
                width = bar_width,
                label = cashflow_type if i == 0 else None,
            )
            p_bottoms = [p + h for p,h in zip(p_bottoms, p_heights)]

            # add negative bars

            ax.bar(
                position,
                n_heights,
                bottom=n_bottoms,
                color = colors[colors['npv'] == cashflow_type]['color'].values[0],
                width = bar_width,
                label = None
            )
            n_bottoms = [n + h for n,h in zip(n_bottoms, n_heights)]

    # use a condensed font for the labels to fit
    condensed_font = fm.FontProperties(family="Arial Narrow", size=7)

    df_all_grouped = df_all_original.groupby(["Case", "inv"]).sum()


    for j, case in enumerate(cases):
        for i, investor in enumerate(investors):
            leftmost_pos = x_pos[i] + (j * (bar_width + bar_spacing))
            ax.text(
                leftmost_pos,
                -0.2,
                case,
                ha='right',
                va='top',
                color='black',
                rotation = 45,
                transform = ax.get_xaxis_transform(),
                fontproperties=condensed_font
            )

            bar_sum = df_all_grouped.loc[(case, investor)].sum()

            # Add black circle for sum

            ax.scatter(
                leftmost_pos,
                bar_sum,
                color="black",
                s=40,
                zorder=3,
                label=None
            )


            # Add horizontal line at x=0
            ax.axhline(
                y=0,
                color='black',
                linestyle='-',
                linewidth = 0.5
            )

    # axes names and fonts
    ax.set_xlabel("Investor", fontsize=10)
    ax.set_ylabel(map_ylabel_out.loc[map_ylabel_out.out == out, 'ylabel'].iloc[0], fontsize=10)
    ax.set_title(map_title_out.loc[map_title_out.out == out, 'title'].iloc[0], fontsize=12)

    # axes numbers
    ax.set_xticks([pos + i * (bar_width + bar_spacing) for pos in x_pos])
    ax.set_xticklabels(df_pivot.index, fontsize=8)
    ax.set_ylim(bottom=min(n_bottoms) * 1.2, top = max_sum * 1.2)

    #  get legend handles to show them in reverse order handles[::-1], labels[::-1],
    handles, labels = ax.get_legend_handles_labels()
    legend_map = {label: handle for label,handle in zip(labels, handles)}

    sorted_labels = [label for label in list(reversed(n_labels)) + p_labels]
    print(p_labels)
    sorted_handles = [legend_map[label] for label in sorted_labels]

    # legend position: lower center
    ax.legend(sorted_handles[::-1], sorted_labels[::-1], title='Cashflow Type',bbox_to_anchor=[+1.05, 0.5], # move the legend -0.3 below the y-axis reference point
                loc='center left', ncol=1, borderaxespad=0.25,
                fontsize=8)
    plt.subplots_adjust(bottom=0.20)         # leave space at the bottom of the plot for the legend
    plt.tight_layout()

    # save
    save_figure(os.path.join(plot_dir,out+".jpg"), bbox_inches = "tight")
    plt.close(fig)


def plot_npv_by_product(first_stage: bool):
    """
    Plot realized revenues by market product. If first_stage=True, restrict each
    scenario's data to its first market stage (using get_first_stage /
    get_filename_for_npv_first_stage_results), reading the scenario's category
    data sheet (see get_category_sheet).

    Note: the rename/sort/plot code below runs once after the `for result` loop rather
    than nested inside it (a pre-existing indentation quirk from the original blocks),
    so it only reflects the last entry of rrp_results_list. Harmless today since that
    list has a single entry; kept as-is per the "no behavior change" refactor.
    """
    stage_label = " first stage" if first_stage else ""
    filename_suffix = "_first_stage" if first_stage else ""

    # loop over results
    for result in rrp_results_list:
        print(f'\n>>>>> Plotting Realized Revenues{stage_label} results for:', result, '<<<<<\n')
        df=pd.DataFrame({})

        # loop over scenarios
        for scenario in scenarios_list:
            print(f'   -- Gathering {result}: scenario={scenario} --')
            scen_dir = os.path.join(root_dir,scenario)
            dfin=pd.DataFrame({})

            if first_stage:
                fs = get_first_stage(scenario=scenario)
                res_dir = resolve_result_path(scen_dir, result, first_stage=fs)
                if res_dir is None:
                    continue
                dfin=read_workbook(res_dir, sheet_name=None, header=None, index_col=None)
                dfin = get_category_sheet(dfin)
                dfin.columns = dfin.iloc[0]
                dfin = dfin[1:]
            else:
                res_dir = resolve_result_path(scen_dir, result)
                if res_dir is None:
                    print("File not found:", os.path.join(scen_dir, result+".xlsx"))
                    continue
                dfin=read_workbook(res_dir, sheet_name=None, header=None, index_col=None)
                dfin = get_category_sheet(dfin)
                dfin.columns = dfin.iloc[0]
                dfin = dfin[1:]

            # merge scenarios
            if df.empty: df = dfin
            else:
                df = pd.concat([df,dfin]).reset_index(drop=True)

    # check if the dataframe is empty (e.g. no scenario had a file for this result) -- must
    # check before the "keep only non-zero columns" step below, since it drops every column
    # (including 'Case') on a 0-row frame and crashes
    if df.empty:
        print(f"No data available for {result}{stage_label}.")
        return

    # rename scenarios w/ custom names
    df.replace({'Case':map_name_scenario.set_index('scenario')['rename']}, inplace=True)

    # rename columns w/ custom names
    df = df.rename(columns=map_name_rev.set_index('rev')['rename'].to_dict())

    # sort revenue columns
    sort_revs = [column for column in df.columns if column not in all_revs_list] + [column for column in all_revs_list if column in df.columns]    # sorted columns
    df = df[sort_revs]

    # save dataframes with all data
    df.to_csv(os.path.join(plot_dir,"df_realized_revenues_by_product.csv"))

    # keep only the non-zero values and respective colors
    df = df.loc[:, (df != 0).any(axis=0)]
    map_color_plot = [map_color_rev[map_color_rev['rev'] == column]['color'].values[0] for column in df.columns if column in map_color_rev['rev'].values]

    # plot
    df.set_index('Case', inplace=True)
    df.plot(kind='barh', stacked=True, color=map_color_plot)

    # axes names ant fonts
    plt.ylabel("Scenario", fontsize=10, rotation=90)
    plt.xlabel(map_ylabel_out.loc[map_ylabel_out.out == result, 'ylabel'].iloc[0], fontsize=10)
    plt.suptitle(map_title_out.loc[map_title_out.out == result, 'title'].iloc[0], fontsize=12)

    # axes numbers
    plt.xticks(fontsize=8, rotation=80)
    plt.yticks(fontsize=8)

    # legend position: lower center
    plt.legend(bbox_to_anchor=[+0.4, -0.15], # move the legend -0.3 below the y-axis reference point
                loc='upper center', ncol=5, borderaxespad=0.0,
                fontsize=8)
    plt.tight_layout()
    # save
    save_figure(os.path.join(plot_dir,result+filename_suffix+".jpg"), bbox_inches = "tight")
    plt.close()


def plot_annual_cashflows(first_stage: bool):
    """
    Plot annual cashflows per scenario plus a stacked cumulative-cashflows summary.
    If first_stage=True, restrict each scenario's data to its first market stage file
    (result_<first_stage>.xlsx, using get_first_stage).
    """
    # loop over results
    df_all=pd.DataFrame()

    for result in annual_cashflows_list:
        out = map_results_out.loc[map_results_out.result == result, 'out'].iloc[0]
        print('\n>>>>> Gathering annual cashflow results for:', result, '<<<<<\n')

        # loop over scenarios
        for scenario in scenarios_list:
            scen_dir = os.path.join(root_dir,scenario)

            if first_stage:
                fs = get_first_stage(scenario=scenario)
                res_dir = resolve_result_path(scen_dir, result, first_stage=fs)
                if res_dir is None:
                    continue
            else:
                res_dir = resolve_result_path(scen_dir, result)
                if res_dir is None:
                    print("\n File not found: \n", os.path.join(scen_dir, result+".xlsx"))
                    continue

            dfin=read_workbook(res_dir, sheet_name=None)
            if 'Description' in dfin: del dfin['Description']
            dfin = get_category_sheet(dfin)

            print(f'   -- Plotting annual cashflows: scenario={scenario} --')
            df_plot = dfin

            # rename columns w/ custom names
            sorted_columns = ['Case', 'Year'] + all_costs_list + all_revs_list
            df_plot =df_plot[sorted_columns]
            df_plot = df_plot.rename(columns=map_name_cost.set_index('cost')['rename'].to_dict())
            df_plot = df_plot.rename(columns=map_name_rev.set_index('rev')['rename'].to_dict())

            # keep only the non-zero values and respective colors

            df_plot, map_color_ordered_list = combine_startup_shutdown_columns(
                df = df_plot,
                map_name_cost=map_name_cost,
                map_color_df=map_color_npv,
                column_name='npv'
            )

            # combine operating reserve/cost columns and update the NPV color mapping
            # fixed: this path previously omitted the empty-column guard the other combine
            # sites have, so it would raise IndexError if a result had no operating-reserve
            # or operating-cost columns present
            df_plot, colors = combine_operating_reserves_and_costs(df_plot, map_color_npv)

            cashflow_columns = [col for col in df_plot.columns if col not in ["Year", "Case"]]
            df_plot[cashflow_columns] *= 1/1e9

            # rename scenarios w/ custom names
            df_all = pd.concat([df_all, df_plot])
            df_plot.drop(['Case'], axis=1, inplace=True)

            # calculate dots
            df_sum = df_plot.copy()
            df_sum.drop("Year", axis=1, inplace=True)
            df_sum['NPV'] = df_sum.sum(axis=1)

            # Reorder columns to have costs first then revenues
            sorted_npv_columns = [column for column in map_color_cost["cost"] if column in df_plot] + ["Operating Costs", "Operating Reserves"] + [column for column in map_color_rev["rev"] if column in df_plot]
            df_plot = df_plot[["Year"] + sorted_npv_columns]

            sorted_colors = [colors[colors['npv'] == column]['color'].values[0] for column in sorted_npv_columns]



            # plot
            df_plot.set_index('Year', inplace=True)
            df_plot.plot(kind='bar', stacked=True, rot=0, color=sorted_colors)

            # axes names ant fonts
            plt.xlabel("Year", fontsize=10)
            plt.ylabel(map_ylabel_out.loc[map_ylabel_out.out == out, 'ylabel'].iloc[0], fontsize=10)
            plt.suptitle(map_title_out.loc[map_title_out.out == out, 'title'].iloc[0], fontsize=12, x = 0.6)
            plt.title(f"Scenario: {map_name_scenario.loc[map_name_scenario['scenario'] == scenario]['rename'].values[0]}")

            # axes numbers
            plt.xticks(df_plot.index.values)
            plt.yticks(fontsize=8)

            # legend position: lower center
            plt.legend(bbox_to_anchor=[+0.4, -0.18],  # move the legend -0.3 below the y-axis reference point
                    loc='upper center', ncol=4, borderaxespad=0.0,
                    fontsize=8)
            plt.subplots_adjust(left=0.3, bottom=0.25)     # leave space at the bottom of the plot for the legend

            # plot dots on top of each stack
            for i, row in df_sum.iterrows():
                x = i
                y = row["NPV"]
                plt.plot(x, y, 'ko')

            # Add horizontal line at x=0
            plt.axhline(
                y=0,
                color='black',
                linestyle='-',
                linewidth = 0.5
            )

            # save
            save_figure(os.path.join(plot_dir,out+"_"+scenario+".jpg"))
            plt.close()

    if first_stage:
        print("\n ------- Plotting Annual Cashflows by Tech ------ \n")

    # Plot Stacked Cumulative Cashflows

    print('\n   -- Plotting cumulative cashflows --   \n')

    # Replace scenario names
    df_all['Case'] = df_all['Case'].map(map_name_scenario.set_index('scenario')['rename'])

    df_plot = df_all.groupby(["Case"], sort=False).sum().reset_index()
    df_plot.drop(columns=["Year"], inplace=True)
    df_plot = df_plot[["Case"] + sorted_npv_columns]

    # calculate dots
    df_sum = df_plot.copy(deep=True)
    df_sum['NPV'] = df_sum.drop(['Case'], axis=1).sum(axis=1)

    df_plot = df_plot.iloc[::-1].reset_index(drop=True)
    df_sum = df_sum.iloc[::-1].reset_index(drop=True)

    # plot stack
    df_plot.set_index('Case', inplace=True)
    df_plot.plot(kind='barh', stacked=True, color=sorted_colors)

    # axes names and fonts
    plt.ylabel("Scenario", fontsize=10, rotation=90)
    plt.xlabel("Cashflows [$ Billions]", fontsize=10)
    plt.title("Cumulative Cashflows", fontsize=12)

    # axes numbers
    plt.xticks(fontsize=8, rotation=30)
    plt.yticks(fontsize=8)

    # legend position: lower center
    plt.legend(bbox_to_anchor=[+0.2, -0.25],  # move the legend -0.3 below the y-axis reference point
            loc='upper center', ncol=5, borderaxespad=0.0,
            fontsize=8)

    plt.tight_layout()

    # plot dots on top of each stack
    for i, row in df_sum.iterrows():
        x = row['NPV']
        y = row["Case"]
        plt.plot(x, y, 'ko')

    # save
    save_figure(os.path.join(plot_dir,"npv_cumulative.jpg"), bbox_inches='tight')
    plt.close()


def plot_annual_cashflows_by_tech(first_stage: bool):
    """
    Plot annual cashflows per scenario, broken out by technology. If first_stage=True,
    restrict each scenario's data to its first market stage file
    (result_<first_stage>.xlsx, using get_first_stage).
    """
    stage_label = " first stage only" if first_stage else ""
    print(f"\n ------- Plotting Annual Cashflows by Tech{stage_label}------ \n")
    for result in annual_cashflows_by_tech:
        out = map_results_out.loc[map_results_out.result == result, 'out'].iloc[0]
        # loop over scenarios
        for scenario in scenarios_list:
            print(f'   -- Gathering {result}: scenario={scenario} --')
            scen_dir = os.path.join(root_dir,scenario)

            fs = get_first_stage(scenario=scenario) if first_stage else None
            res_dir = resolve_result_path(scen_dir, result, first_stage=fs)
            if res_dir is None:
                continue
            dfin=read_workbook(res_dir, sheet_name=None)

             # collect data for all technologies in a single dataframe
            df_all=pd.DataFrame()
            for tech in all_techs_list:
                if tech in dfin.keys():
                    # rename technologies w/ custom names
                    tech_name = map_name_tech.loc[map_name_tech.tech == tech, 'rename'].iloc[0]
                    df_tech = dfin[tech]
                    # create aggregate dataframe
                    df_tech['tech'] = tech_name
                    df_all = pd.concat([df_all,df_tech])

            # rename scenarios w/ custom names
            scenario_name = map_name_scenario.loc[map_name_scenario["scenario"] == scenario, "rename"].values[0]
            df_all["Case"] = scenario_name

            # sum gas-ct and gas-t into gas-ct
            new_row = df_all.loc[(df_all['tech']=='Gas-CT') | (df_all['tech']=='Gas-T')]
            new_row = new_row.groupby(['Case', 'year']).sum().reset_index()
            new_row['tech'] = 'Gas-CT'
            df_all = df_all[~df_all['tech'].isin(['Gas-CT','Gas-T'])]
            df_all = pd.concat([df_all,new_row])

            for tech in df_all["tech"].unique():
                print(f'   -- Plotting annual cashflows by tech: scenario={scenario}, tech={tech} --')
                df_plot = df_all.loc[df_all["tech"] == tech, :].copy()
                df_plot = df_plot.groupby(["Case", "year"]).sum(numeric_only=True).reset_index()
                df_plot.drop(columns=["period"], inplace=True)

                # rename columns w/ custom names
                df_plot.rename(columns={"reg_down": "Reg_Down", "reg_up": "Reg_Up", "sync": "Synchronous", "primary": "Primary", "gen": "Energy", "uplift": "Uplift"}, inplace=True)
                sorted_columns = ['year', 'Case'] + all_costs_list + [rev for rev in all_revs_list if rev in df_plot.columns]
                df_plot =df_plot[sorted_columns]
                df_plot = df_plot.rename(columns=map_name_cost.set_index('cost')['rename'].to_dict())
                df_plot = df_plot.rename(columns=map_name_rev.set_index('rev')['rename'].to_dict())
                df_plot = df_plot.rename(columns={"year": "Year"})

                # keep only the non-zero values and respective colors

                df_plot, map_color_ordered_list = combine_startup_shutdown_columns(
                    df = df_plot,
                    map_name_cost=map_name_cost,
                    map_color_df=map_color_npv,
                    column_name='npv'
                )

                # combine operating reserve/cost columns and update the NPV color mapping
                df_plot, colors = combine_operating_reserves_and_costs(df_plot, map_color_npv)

                cashflow_columns = [col for col in df_plot.columns if col not in ["Year", "Case"]]
                df_plot[cashflow_columns] *= 1/1e9

                # rename scenarios w/ custom names
                df_plot.drop(['Case'], axis=1, inplace=True)

                # calculate dots
                df_sum = df_plot.copy()
                df_sum.drop("Year", axis=1, inplace=True)
                df_sum['NPV'] = df_sum.sum(axis=1)

                # Reorder columns to have costs first then revenues
                sorted_npv_columns = [column for column in map_color_cost["cost"] if column in df_plot] + ["Operating Costs", "Operating Reserves"] + [column for column in map_color_rev["rev"] if column in df_plot]
                df_plot = df_plot[["Year"] + sorted_npv_columns]

                sorted_colors = [colors[colors['npv'] == column]['color'].values[0] for column in sorted_npv_columns]



                # plot
                df_plot.set_index('Year', inplace=True)
                df_plot.plot(kind='bar', stacked=True, rot=0, color=sorted_colors)

                # axes names ant fonts
                plt.xlabel("Year", fontsize=10)
                plt.ylabel(map_ylabel_out.loc[map_ylabel_out.out == out, 'ylabel'].iloc[0], fontsize=10)
                plt.suptitle(f"{map_title_out.loc[map_title_out.out == out, 'title'].iloc[0]}: {tech}", fontsize=12, x = 0.6)
                plt.title(f"Scenario: {map_name_scenario.loc[map_name_scenario['scenario'] == scenario]['rename'].values[0]}")

                # axes numbers
                plt.xticks(df_plot.index.values)
                plt.yticks(fontsize=8)

                # legend position: lower center
                plt.legend(bbox_to_anchor=[+0.4, -0.18],  # move the legend -0.3 below the y-axis reference point
                        loc='upper center', ncol=4, borderaxespad=0.0,
                        fontsize=8)
                plt.subplots_adjust(left=0.3, bottom=0.25)     # leave space at the bottom of the plot for the legend

                # plot dots on top of each stack
                for i, row in df_sum.iterrows():
                    x = i
                    y = row["NPV"]
                    plt.plot(x, y, 'ko')

                # Add horizontal line at x=0
                plt.axhline(
                    y=0,
                    color='black',
                    linestyle='-',
                    linewidth = 0.5
                )

                # save
                save_dir = os.path.join(plot_dir, "AnnualCashflowsbyTech", scenario_name)
                os.makedirs(save_dir, exist_ok=True)
                save_figure(os.path.join(save_dir,out+"_"+tech+".jpg"))
                plt.close()


def plot_system_cost(first_stage: bool):
    """
    Plot total system cost per scenario, scaled by years modeled. If first_stage=True,
    read each scenario's first-market-stage file (result_<first_stage>.xlsx) and patch
    in the "fuel"/"carbon" columns from the full-run file (result.xlsx), since those two
    costs aren't tracked per-stage.
    """
    # loop over results
    for result in sc_results_list:
        print('\n>>>>> Plotting Total System Cost results for:', result, '<<<<<\n')
        df=pd.DataFrame({})

        # loop over scenarios
        for scenario in reversed(scenarios_list):
            print(f'   -- Gathering {result}: scenario={scenario} --')
            scen_dir = os.path.join(root_dir,scenario)
            dfin=pd.DataFrame({})

            if first_stage:
                fs = get_first_stage(scenario)
                res_dir = resolve_result_path(scen_dir, result, first_stage=fs)
                print(f"Checking {os.path.join(scen_dir, f'{result}_{fs}.xlsx')}")
                if res_dir is not None:
                    dfin=read_workbook(res_dir, sheet_name=None, header=None, index_col=None)
                    dfin = dfin['Total_Cost']
                    dfin.columns = dfin.iloc[0] # rename columns
                    dfin = dfin[1:]             # drop columns line from the dataframe
                    res_master_dir = os.path.join(scen_dir,f"{result}.xlsx")
                    df_master = read_workbook(res_master_dir, sheet_name=None, header=None, index_col=None)
                    df_master = df_master['Total_Cost']
                    df_master.columns = df_master.iloc[0]
                    df_master = df_master[1:]             # drop columns line from the dataframe
                    for col in df_master.columns:
                        if col not in ["fuel", "carbon"]:
                            dfin[col] = df_master[col]
                else: print(f"{os.path.join(scen_dir, f'{result}_{fs}.xlsx')} not found!!!!!")
            else:
                res_dir = resolve_result_path(scen_dir, result)
                if res_dir is not None:
                    dfin=read_workbook(res_dir, sheet_name=None, header=None, index_col=None)
                    dfin = dfin['Total_Cost']
                    dfin.columns = dfin.iloc[0] # rename columns
                    dfin = dfin[1:]             # drop columns line from the dataframe
                else: print(f"{os.path.join(scen_dir, result+'.xlsx')} not found!!!!!")

            # merge scenarios
            if df.empty: df = dfin
            else: df = pd.concat([df, dfin], ignore_index=True)

        # merge scaling by year parameter
        years_by_scenario.rename(columns={'scenario': 'Case'}, inplace=True)
        df=pd.merge(df, years_by_scenario, on=['Case'], sort=False)

        # scale all costs by the number of years in a new column
        cost_cols = [col for col in df.columns if col not in ('Case', 'scale')]
        df[cost_cols] = df[cost_cols].div(df['scale'].astype(float), axis=0)
        df = df.drop(columns=['scale'])

        # rename scenarios w/ custom names
        df.replace({'Case':map_name_scenario.set_index('scenario')['rename']}, inplace=True)

        # rename columns w/ custom names
        df = df.rename(columns=map_name_cost.set_index('cost')['rename'].to_dict())

        # save dataframes with all data
        df.to_csv(os.path.join(plot_dir,"df_total_cost.csv"))

        # combine start-up and shut-down costs

        df, map_color_ordered_list = combine_startup_shutdown_columns(
            df=df, map_name_cost=map_name_cost, map_color_df=map_color_cost, column_name='cost')
        df = df.iloc[::-1].reset_index(drop=True)
        # plot
        df.set_index('Case', inplace=True)
        df.plot(kind='barh', stacked=True, color = map_color_ordered_list)

        # axes names ant fonts
        plt.ylabel("Scenario", fontsize=10, rotation=90)
        plt.xlabel(map_ylabel_out.loc[map_ylabel_out.out == result, 'ylabel'].iloc[0], fontsize=10)
        plt.suptitle(map_title_out.loc[map_title_out.out == result, 'title'].iloc[0], fontsize=12)

        # axes numbers
        plt.xticks(fontsize=8, rotation=30)
        plt.yticks(fontsize=8)

        # legend position: lower center
        plt.legend(bbox_to_anchor=[+0.4, -0.2],  # move the legend -0.3 below the y-axis reference point
                    loc='upper center', ncol=5, borderaxespad=0.0,
                    fontsize=8)

        plt.tight_layout()
        # save
        save_figure(os.path.join(plot_dir,result+".jpg"), bbox_inches='tight')
        plt.close()


def plot_capacity():
    """
    Plot installed/retired/derated capacity by year, per scenario and grouped, plus a
    difference-from-base-scenario comparison for total capacity.
    """
    # loop over results
    for result in cap_results_list:
        print('\n>>>>> Plotting capacity results for:', result, '<<<<<\n')
        df=pd.DataFrame({})
        
        # loop over scenarios
        for scenario in scenarios_list:
            print(f'   -- Gathering {result}: scenario={scenario} --')
            scen_dir = os.path.join(root_dir,scenario)
            dfin=pd.DataFrame({})

            # collect all technologies
            for tech in all_techs_csv_list:
                tech_dir = tech_dir = os.path.join(scen_dir,result+"_"+tech+".csv") if os.path.exists(os.path.join(scen_dir,result+"_"+tech+".csv")) else os.path.join(scen_dir,result+"_"+tech.upper()+".csv")
                df_tech = pd.DataFrame({})

                if os.path.exists(tech_dir)==True:
                    df_tech=pd.read_csv(tech_dir)
                    df_tech.columns = [map_name_tech.loc[map_name_tech.csv == tech, 'tech'].iloc[0]]
                    if dfin.empty: dfin = df_tech
                    else: 
                        dfin=dfin.join(df_tech)
                else: continue

            # melt columns into 'tech' column
            dfin = df_t.join(dfin)
            dfin=dfin.melt(id_vars=['Year'],var_name='tech', value_name=scenario)    

            # merge scenarios
            if df.empty: df = dfin
            else:
                df=pd.merge(df, dfin, on=['Year','tech'])

        # rename technologies w/ custom names
        df.replace({'tech':map_name_tech.set_index('tech')['rename']}, inplace=True)

        # sum gas-ct and gas-t into gas-ct
        df.loc[df['tech']=='Gas-CT'] = df.loc[(df['tech']=='Gas-CT') | (df['tech']=='Gas-T')]
        df = df[~(df['tech']=='Gas-T')]
        
        # rename columns w/ custom names
        df = df.rename(columns=map_name_scenario.set_index('scenario')['rename'].to_dict())
        
        # save dataframes with all data
        df.to_csv(os.path.join(plot_dir,f"df_cap_{result}.csv"))

        # zero out NaN values 
        df.fillna(0, inplace=True)

        # -- create yearly stacked plots through 2035 --
        df_all=df
        print('\n   -- Plotting stacked capacity results for each scenario through ', max([int(x) for x in all_years_list]), '--   \n')

        # melt dataframe to prepare for stacked plot
        df_all=df_all.melt(id_vars=['Year','tech'],var_name='Case', value_name='cap_mwh')    
        
        
        # plot
        for scen in scenarios_list:
            scen_name = map_name_scenario.loc[map_name_scenario.scenario == scen, 'rename'].iloc[0]
            print(f'   -- Plotting stacked capacity: scenario={scen_name} --')
            df_plot = df_all[df_all['Case']==scen_name]

            # check if the dataframe is empty
            if df_plot.empty:
                continue

            save_stacked_bar_by_tech(
                df_plot, index_col='Year', value_col='cap_mwh', colors=None, color_lookup_df=map_color_tech,
                sorted_techs=sorted_name_tech, sort_techs=True,
                xlabel='Year', ylabel=map_ylabel_out.loc[map_ylabel_out.out == result, 'ylabel'].iloc[0],
                suptitle=map_title_out.loc[map_title_out.out == result, 'title'].iloc[0], title='Scenario: '+scen_name,
                save_path=os.path.join(plot_dir, result+"_stacked_"+scen_name+".jpg"),
                legend_bbox_to_anchor=(0.5, -0.20), legend_ncol=6, legend_borderaxespad=0.00, subplots_bottom=0.22)


        # -- create plots for individual years --
        # switch to sum all years or plot individual year
        df_plot=df
        if GSw_year==1:
            df_plot = df_plot.groupby(by=['tech'], as_index=False).sum().reset_index(drop=True)
            df_plot.Year = 'All'
            title_year = f"Years (1-{max([int(x) for x in all_years_list])})"
        else:
            df_plot = df_plot[df_plot.Year==GSw_year].reset_index(drop=True)
            title_year = " in Year "+str(GSw_year)
                
        print('\n   -- Plotting stacked capacity results for all scenarios and year: ', GSw_year, ' --   \n')

        # check if the dataframe exists
        if df_plot.empty:
            continue

        # drop year column
        df_plot = df_plot.drop('Year', axis=1)    # drop 'Year' column: either 'All' or GSw_year
        
        # plot
        plot_dir_year = os.path.join(plot_dir, str(GSw_year))
        save_horizontal_stacked_bar_by_tech(
            df_plot, sorted_techs=sorted_name_tech, colors=map_color_tech['color'],
            ylabel=map_ylabel_out.loc[map_ylabel_out.out == result, 'ylabel'].iloc[0],
            suptitle=map_title_out.loc[map_title_out.out == result, 'title'].iloc[0] + " " + title_year,
            save_path=os.path.join(plot_dir_year, result+"_"+str(GSw_year)+".jpg"),
            subplots_adjust_kwargs={'left': 0.3, 'bottom': 0.22})

        # create derated capacity difference plot

        if result == "total_cap_by_year":
            base_scenario = 'Base'
            if GSw_year == 1:
                df_diff = pd.DataFrame()
                base_df = df_all[df_all["Case"] == base_scenario]
                case_num = len(scenarios_list) - 1
                if case_num == 0:
                    print("No scenarios to compare with the base scenario.")
                    continue
                fig, ax = plt.subplots(math.ceil(case_num/2), 2, figsize=[16,9])
                ax = ax.ravel()
                i = 0
                j = 0
                for case in df_all["Case"].unique():
                    if case == base_scenario:
                        continue
                    case_df = df_all[df_all["Case"] == case]
                    merged_df = pd.merge(base_df, case_df, on=["Year", "tech"], suffixes=["_base", None])
                    df_diff = pd.concat(
                        [
                            df_diff,
                            pd.DataFrame(
                                {
                                    "Year": merged_df["Year"],
                                    "Case": case,
                                    "tech": merged_df["tech"],
                                    "cap_diff": merged_df["cap_mwh"] - merged_df['cap_mwh_base']
                                }
                            )
                        ]
                    )

                    df_plot = df_diff[df_diff['Case']==case]

                    # check if the dataframe is empty
                    if df_plot.empty:
                        continue

                    df_plot = df_plot.drop(columns='Case')     
                    df_plot = df_plot.pivot(index='Year', columns='tech', values='cap_diff').reset_index()
                    sort_techs = [column for column in df_plot.columns if column not in sorted_name_tech] + [tech for tech in sorted_name_tech if tech in df_plot.columns]    # sorted columns
                    sorted_colors = [map_color_tech[map_color_tech["tech"] == tech]['color'].values[0] for tech in sort_techs if tech in map_color_tech["tech"].unique()]
                    # sorted_colors.insert(pos, "#9455f4")
                    df_plot = df_plot[sort_techs]                                                           # sorted columns in the dataframe
                    df_plot.set_index('Year', inplace=True)
                    df_plot.plot(kind='bar', stacked=True, color=sorted_colors, ax=ax[j], legend=False)

                    # add horizontal line

                    # Add horizontal line at x=0
                    ax[j].axhline(
                        y=0,
                        color='black',
                        linestyle='-',
                        linewidth = 0.5
                    )
                            
                    # axes names and fonts
                    
                    ax[j].set_xlabel("Year", fontsize=14)
                    ax[j].set_ylabel(map_ylabel_out.loc[map_ylabel_out.out == result, 'ylabel'].iloc[0], fontsize=14)
                    ax[j].set_ylim([-10000, 2000])
                    fig.suptitle(f"{map_title_out.loc[map_title_out.out == result, 'title'].iloc[0]} Difference (relative to {base_scenario})", fontsize=16)
                    ax[j].set_title('Scenario: '+case, fontsize=10)
                    # axes numbers
                    ax[j].tick_params(axis='x', size=8, rotation=50)
                    ax[j].tick_params(axis='y', size=8)
                    j += 1
                    if j == case_num:
                        j = 0
                        i += 1

                # legend position: lower center
                lines, labels = ax[0].get_legend_handles_labels()
                fig.legend(lines, labels,    # move the legend -0.3 below the y-axis reference point
                            bbox_to_anchor=[0.5, -0.10],                    # move the legend -0.3 below the y-axis reference point
                            loc='upper center', ncol=6, borderaxespad=0.00,
                            fontsize=14)
                # plt.subplots_adjust(bottom=0.22)                            # leave space at the bottom of the plot for the legend
                            
                # save
                plt.tight_layout()
                save_figure(os.path.join(plot_dir,result+"_stacked_difference"+case+".jpg"), bbox_inches="tight")
                plt.close(fig)

            if GSw_year > 1:
                df_diff = pd.DataFrame()
                df_all = df_all.rename(columns=map_name_scenario.set_index('scenario')['rename'].to_dict())
                base_df = df_all[(df_all["Case"] == base_scenario) & (df_all["Year"] == GSw_year)]
                case_num = len(scenarios_list) - 1
                fig, ax = plt.subplots(figsize=[16,9])
                for case in df_all["Case"].unique():
                    if case == base_scenario:
                        continue
                    case_df = df_all[(df_all["Case"] == case) & (df_all["Year"] == GSw_year)]
                    merged_df = pd.merge(base_df, case_df, on=["Year", "tech"], suffixes=["_base", None])
                    df_diff = pd.concat(
                        [
                            df_diff,
                            pd.DataFrame(
                                {
                                    "Year": merged_df["Year"],
                                    "Case": case,
                                    "tech": merged_df["tech"],
                                    "cap_diff": merged_df["cap_mwh"] - merged_df['cap_mwh_base']
                                }
                            )
                        ]
                    )

                df_plot = df_diff

                df_plot = df_plot.drop(columns='Year')     
                df_plot = df_plot.pivot_table(index='Case', columns='tech', values='cap_diff', sort=False).reset_index()
                sort_techs = [column for column in df_plot.columns if column not in sorted_name_tech] + [tech for tech in sorted_name_tech if tech in df_plot.columns]    # sorted columns
                sorted_colors = [map_color_tech[map_color_tech["tech"] == tech]['color'].values[0] for tech in sort_techs if tech in map_color_tech["tech"].unique()]
                # sorted_colors.insert(pos, "#9455f4")
                df_plot = df_plot[sort_techs]                                                           # sorted columns in the dataframe
                df_plot.set_index('Case', inplace=True)
                if df_plot.empty:
                    print(f"No data for {result} in year {GSw_year}. Skipping plot.")
                    continue
                df_plot.plot(kind='bar', stacked=True, color=sorted_colors, ax=ax, legend=False)

                # Add horizontal line at x=0
                ax.axhline(
                    y=0,
                    color='black',
                    linestyle='-',
                    linewidth = 0.5
                )
                        
                # axes names and fonts
                
                ax.set_xlabel("Scenario", fontsize=18)
                ax.set_ylabel(map_ylabel_out.loc[map_ylabel_out.out == result, 'ylabel'].iloc[0], fontsize=18)
                # ax[i,j].set_ylim([-10000, 2000])
                fig.suptitle(f"{map_title_out.loc[map_title_out.out == result, 'title'].iloc[0]} Difference For Year {GSw_year} (relative to {base_scenario})", fontsize=20)
                # ax.set_title('Scenario: '+case, fontsize=14)
                # axes numbers
                ax.tick_params(axis='x', size=8, labelsize=16, rotation=0)
                ax.tick_params(axis='y', size=8, labelsize = 16)

                # legend position: lower center
                lines, labels = ax.get_legend_handles_labels()
                lines = [line for line, label in zip(lines, labels) if label in df_plot.columns]
                labels = [label for label in labels if label in df_plot.columns]
                fig.legend(lines, labels,    # move the legend -0.3 below the y-axis reference point
                            bbox_to_anchor=[0.5, -0.10],                    # move the legend -0.3 below the y-axis reference point
                            loc='upper center', ncol=6, borderaxespad=0.00,
                            fontsize=16)
                # plt.subplots_adjust(bottom=0.22)                            # leave space at the bottom of the plot for the legend
                            
                # save
                plt.tight_layout()
                save_figure(os.path.join(plot_dir,result+"_"+str(GSw_year)+"_stacked_difference"+".jpg"), bbox_inches="tight")
                plt.close(fig)


def plot_generation():
    """
    Plot annual generation by technology, per scenario and grouped.
    """
    # loop over results
    for result in gen_results_list:
        print('\n>>>>> Plotting generation results for:', result, '<<<<<\n')
        df=pd.DataFrame({})
        
        # loop over scenarios
        for scenario in scenarios_list:
            print(f'   -- Gathering {result}: scenario={scenario} --')
            first_stage = get_first_stage(scenario)
            write_gen_output_by_type_year(scen_dir=os.path.join(root_dir, scenario), ms=first_stage)
            scen_dir = os.path.join(root_dir,scenario)
            dfin=pd.DataFrame({})

            # check if .csv exists
            res_dir = os.path.join(scen_dir,f"{result}_{first_stage}"+".csv")
            if os.path.exists(res_dir)==True:
                dfin=pd.read_csv(res_dir)
                dfin=df_t.join(dfin)
                dfin=dfin.melt(id_vars=['Year'],var_name='tech', value_name=scenario)    # melt columns into 'tech' column
            else: continue

            # merge scenarios
            if df.empty: df = dfin
            else: df=pd.merge(df, dfin, on=['Year','tech'])

        # rename technologies w/ custom names
        df.replace({'tech':map_name_tech.set_index('tech')['rename']}, inplace=True)
        
        # sum gas-ct and gas-t into gas-ct
        df.loc[df['tech']=='Gas-CT'] = df.loc[(df['tech']=='Gas-CT') | (df['tech']=='Gas-T')]
        df = df[~(df['tech']=='Gas-T')]
        
        # rename columns w/ custom names
        new_columns = df.columns[:2].tolist() + df.iloc[:, 2:].rename(columns=map_name_scenario.set_index('scenario')['rename'].to_dict()).columns.tolist()
        df.columns = new_columns


        # -- create yearly stacked plots through 2035 --
        print('\n   -- Plotting stacked generation results for each scenario through ', max(all_years_list), '--   \n')
        
        # plot
        for scen in scenarios_list:
            scen_name = map_name_scenario.loc[map_name_scenario.scenario == scen, 'rename'].iloc[0]
            print(f'   -- Plotting stacked generation: scenario={scen_name} --')
            df_plot = df[['Year','tech',scen_name]]

            # check if the dataframe is empty
            if df_plot.empty:
                continue

            save_stacked_bar_by_tech(
                df_plot, index_col='Year', value_col=scen_name, colors=map_color_tech['color'],
                sorted_techs=sorted_name_tech, sort_techs=True,
                xlabel='Year', ylabel=map_ylabel_out.loc[map_ylabel_out.out == result, 'ylabel'].iloc[0],
                suptitle=map_title_out.loc[map_title_out.out == result, 'title'].iloc[0], title='Scenario: '+scen_name,
                save_path=os.path.join(plot_dir, result+"_stacked_"+scen_name+".jpg"),
                legend_bbox_to_anchor=(0.5, -0.20), legend_ncol=6, legend_borderaxespad=0.00, subplots_bottom=0.22)


        # -- create plots for individual years --
        print('\n   -- Plotting stacked generation results for all scenarios and year: ', GSw_year, ' --   \n')
        # switch to sum all years or plot individual year
        if GSw_year==1:
            df = df.groupby(by=['tech'], as_index=False).sum().reset_index(drop=True)
            df.Year = 'All'
            title_year = f" Years (1-{max([int(x) for x in all_years_list])})"
        else:
            df = df[df.Year==GSw_year].reset_index(drop=True)
            title_year = " in "+str(GSw_year)
            
        # save dataframes with all data
        df.to_csv(os.path.join(plot_dir,"df_total_gen.csv"))
        
        # drop the year column
        df = df.drop('Year', axis=1)    # drop 'Year' column: either 'All' or GSw_year

        # plot
        plot_dir_year = os.path.join(plot_dir, str(GSw_year))
        save_horizontal_stacked_bar_by_tech(
            df, sorted_techs=sorted_name_tech, colors=map_color_tech['color'],
            ylabel=map_ylabel_out.loc[map_ylabel_out.out == result, 'ylabel'].iloc[0],
            suptitle=map_title_out.loc[map_title_out.out == result, 'title'].iloc[0] + title_year,
            save_path=os.path.join(plot_dir_year, result+"_"+str(GSw_year)+".jpg"))


def plot_resource_adequacy():
    """
    Plot resource adequacy metrics (NEUE, LOLE) by year, one line per scenario.
    """
    # loop over results
    for result in ra_results_list:
        print('\n>>>>> Plotting RA results for:', result, '<<<<<\n')
        df=pd.DataFrame({})

        # loop over scenarios
        for scenario in scenarios_list:
            print(f'   -- Gathering {result}: scenario={scenario} --')
            scen_dir = os.path.join(root_dir,scenario)
            dfin=pd.DataFrame({})

            # check if .csv exists
            res_dir = os.path.join(scen_dir,result+".csv")
            if os.path.exists(res_dir)==True:
                dfin=pd.read_csv(res_dir)
                dfin=df_t.join(dfin)
                dfin = dfin.replace(np.nan, 0)
            else: continue

            # merge scenarios
            if df.empty: df = dfin
            else: df=pd.merge(df, dfin, on='Year')

        # rename columns w/ custom names
        new_columns = df.columns[:1].tolist() + df.iloc[:, 1:].rename(columns=map_name_scenario.set_index('scenario')['rename'].to_dict()).columns.tolist()
        df.columns = new_columns

        # save dataframes with all data
        df.to_csv(os.path.join(plot_dir,"df_ra_"+result+".csv"))

        # plot
        df.set_index('Year').plot(figsize=(10,5), grid=True)

        # axes names and fonts
        plt.xlabel("Year", fontsize=10)
        plt.ylabel(map_ylabel_out.loc[map_ylabel_out.out == result, 'ylabel'].iloc[0], fontsize=10)
        plt.suptitle(map_title_out.loc[map_title_out.out == result, 'title'].iloc[0], fontsize=12)

        # axes numbers
        plt.xticks(fontsize=12)
        plt.yticks(fontsize=12)

        # legend position: lower center
        plt.legend(df.iloc[:,1:df.shape[1]].columns,bbox_to_anchor=[0.5, -0.15],  # move the legend -0.15 below the y-axis reference point
                    loc='upper center', ncol=3, borderaxespad=0.25,
                    fontsize=8)
        plt.subplots_adjust(bottom=0.3)     # leave space at the bottom of the plot for the legend
        plt.tight_layout()

        # save
        save_figure(os.path.join(plot_dir,result+".jpg"), bbox_inches="tight")
        plt.close()
