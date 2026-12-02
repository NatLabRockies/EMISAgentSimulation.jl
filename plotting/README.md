# EMIS plotting

Ported from `GS_EMIS_packages_AAYAD/EMISPlotting` (Dec 2026). Reads the CSV output of `../postprocessing` (no Excel)
and saves figures as PNG and/or PDF.

```
python viz.py    --results-dir OUT --runs RUN [RUN ...] --labels LABEL [LABEL ...] --num-years N \
                 --plot-dir OUT/plots --formats png,pdf --dpi 300
python ra_viz.py (same flags)
```
Without flags the settings in `viz_config.py` are used as before. `--num-years` also sets the divisor of the average
annual system cost (19 without the flag). Python on Kestrel: `/nopt/nlr/apps/kestrel-cpu/anaconda3/2025.12-2/bin/python`.
Tests: `../test/postprocessing_plotting/`.

## Files Description

### Python Scripts

#### `viz.py`
The main comprehensive visualization engine for EMIS results.

#### `ra_viz.py`  
Specialized resource adequacy visualization script focused on shortfall analysis.

#### `Gen_Cap_Difference.ipynb`
Interactive analysis notebook providing detailed comparative studies between electricity market scenarios, such as

 - Generation Difference Analysis

 - Capacity Difference Analysis

 - Stacked Dispatch Visualization During Lost Load Events

 - Energy vs. Reserve Price Analysis

 - Hourly Energy and Reserve Revenue Integration

## Usage

1. **Configure Scenarios**: Update scenario lists and mappings in the respective scripts
2. **Set Switches**: Enable/disable specific plot types using the global switches in `viz.py`
3. **Run Analysis**: Execute scripts to generate comprehensive plot suites
4. **Interactive Analysis**: Use the Jupyter notebook for custom comparative studies

## Output

The tools generate publication-ready plots including:
- Stacked bar charts for generation, capacity, and financial metrics
- Time series plots for prices, dispatch, and system operations
- Heatmaps for resource adequacy and reliability metrics
- Comparative analysis charts across scenarios and sensitivities
- Financial performance dashboards by technology and investor

All plots are saved in organized directory structures with consistent naming conventions and high-resolution formats suitable for reports and presentations.
