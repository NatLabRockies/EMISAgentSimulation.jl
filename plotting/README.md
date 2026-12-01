# EMISPlotting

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
