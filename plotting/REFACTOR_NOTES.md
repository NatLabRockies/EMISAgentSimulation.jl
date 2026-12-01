# viz.py refactor — complete, now split into 3 files

All planned refactor work is done. The codebase is now three files instead of
two:

- **`viz_config.py`** (237 lines, new) — pure data: directories, `GSw_*`
  switches, user-input lists, and all the `map_*`/`sorted_*` mapping
  dataframes, plus the universal `df_t`/`df_h` dataframes. No functions, no
  side effects beyond the pre-existing (idempotent) `os.makedirs(plot_dir)`.
- **`viz_utils.py`** (2420 lines, was 367) — all reusable helpers *and* now
  all 13 of the former top-level plotting/data functions from `viz.py`:
  `write_gen_output_by_type_year`, `plot_capacity_price_by_year`,
  `plot_zonal_price_and_generation`, `plot_capacity_price`, `plot_npv_by_tech`,
  `plot_npv_by_investor`, `plot_npv_by_product`, `plot_annual_cashflows`,
  `plot_annual_cashflows_by_tech`, `plot_system_cost`, `plot_capacity`,
  `plot_generation`, `plot_resource_adequacy`. Starts with `from viz_config
  import *` so all these functions can resolve config names as module
  globals.
- **`viz.py`** (130 lines, was 2437) — now just the orchestration script:
  imports (`from viz_config import *` then `from viz_utils import *`), the
  subset-checks + xlsx→csv conversion loop, and the `if GSw_x == 1:
  plot_x()` trigger calls in original order, with their section-header
  comments preserved (relocated to sit next to the trigger instead of the
  function def, since the def moved out).

**Note:** `viz_config.py` and `viz_utils.py` are both still untracked in git
(`git status` shows `??`) — `git add` all three files (`viz.py`,
`viz_utils.py`, `viz_config.py`) whenever ready to commit.

## Why the config split was necessary

The 13 functions reference ~90 module-level names (`root_dir`, `scenarios_list`,
every `map_*` dataframe, every `GSw_*` switch, `df_t`, etc.) as free variables.
Python resolves a function's globals against its *defining* module, not the
caller's — so a naive cut-paste into `viz_utils.py` would have raised
`NameError` at call time for all of them. Splitting the config into its own
module that both files import fixes this without changing any function
bodies.

## How this was verified (no real scenario data was touched)

1. `ast.parse` on all three files.
2. Actual `import viz_config` / `import viz_utils` (under `matplotlib.use('Agg')`)
   in the real repo directory — confirms no `NameError` at module-load time
   and that config values (`root_dir`, `GSw_year`, etc.) resolve identically
   through both modules.
3. **Static free-variable analysis**: for each of the 13 moved functions, used
   `ast` to compute the set of names each function loads but never assigns or
   receives as a parameter, then confirmed every one of those names is
   actually defined in `viz_config.py`. All 13 came back clean.
4. **Content-preservation diff**: built a line-multiset diff between the
   original `viz.py` and the concatenation of the three new files (minus what
   was already in the pre-existing `viz_utils.py`) to confirm no code line was
   lost or duplicated during the split. Caught one real bug this way: the
   original `viz.py`'s last line (`# ---------------------------------`, the
   closing border of the "End" banner) has **no trailing newline**, so
   `wc -l` undercounts the file by 1 and an initial line-range extraction
   clipped that last line off. Fixed; the diff is now clean except for
   intentionally-added lines (the two `from ... import *` lines and the new
   `viz_config.py` module docstring) and one cosmetic trailing-space
   difference.

No end-to-end run against real scenario data (`root_dir =
/projects/gmlcmarkets/Phase2_EMIS_Analysis/GS_AAYAD/Output_processing/Results`)
has been done — that's the one thing left before calling this fully
production-verified. Do that before treating this as done-done.

## Prior session's work (still valid, unchanged by the file split)

- **`plot_capacity`** — both stacked-bar blocks now use the shared
  `save_stacked_bar_by_tech` / `save_horizontal_stacked_bar_by_tech` helpers.
- **`plot_generation`** — same two helpers wired in; fixed the
  `GAS-CT`/`Gas-CT` case-typo bug (was silently dropping Gas-T generation) and
  the magic-number-11 column-slice bug (fixed for free by the helper's
  `len(sorted_techs)` logic).
- **`resolve_result_path`** wired into all 6 planned call sites
  (`plot_npv_by_tech`, `plot_npv_by_investor`, `plot_npv_by_product`,
  `plot_annual_cashflows`, `plot_annual_cashflows_by_tech`,
  `plot_system_cost`), preserving `plot_system_cost`'s unique non-`continue`
  fallthrough behavior on a missing file.
- Dead code removed: `merge_dicts` in `viz_utils.py`, unused `df_cols` line in
  `plot_npv_by_investor`.
- **One cosmetic behavior change worth knowing about**: reusing the
  stacked-bar helpers changed some bar charts' x-tick label rotation from
  50/30 to the helpers' hardcoded 80/30 in a couple of spots (`plot_capacity`
  and `plot_generation`'s per-scenario yearly blocks). No data/output-file
  impact, just a slightly different label angle — mention to the user if
  they notice.

## Deliberately left alone (still valid, not revisited)

- `plot_npv_by_tech` vs `plot_npv_by_investor` — not merged further; genuinely
  divergent grouped-bar logic. See the docstring on `plot_npv_by_investor` in
  `viz_utils.py` for the specific pre-existing bug intentionally preserved
  there (operating-reserves/costs combination reads from the wrong dataframe
  in the first-stage path).
- `plot_npv_by_product`'s indentation quirk (plotting code runs once after the
  `result` loop instead of nested inside it) — flagged, not fixed, lower
  confidence it's actually a bug given `rrp_results_list` currently has one
  entry.
