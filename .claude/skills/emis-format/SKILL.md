---
name: emis-format
description: Run the EMISAgentSimulation.jl JuliaFormatter script (scripts/formatter/formatter_code.jl) on the Julia files you changed. Use after making any edit to .jl files under src/ in this repo (or one of its worktrees), before reporting the change as done, committing, or pushing, so the Format Check CI job passes.
---

# Format changed Julia files

The `Format Check` workflow (`.github/workflows/FormatCheck.yml`) runs
`julia --project=scripts/formatter scripts/formatter/formatter_code.jl ./src` and fails if any file changes.
Run the same formatter on your edits before you finish.

## Steps

1. **Go to the repo root** of the checkout you edited. Worktrees such as `../EMISAgentSimulation_cap_markets`
   have their own root:
   ```bash
   cd "$(git rev-parse --show-toplevel)"
   ```

2. **List the changed Julia files under `src/`**, staged, unstaged and new, leaving out deleted ones:
   ```bash
   files=$( { git diff --name-only --diff-filter=d HEAD -- 'src/*.jl'
              git ls-files --others --exclude-standard -- 'src/*.jl'; } | sort -u )
   echo "$files"
   ```
   If the list is empty, stop: there is nothing to format.

3. **Run the formatter on those files only:**
   ```bash
   julia --project=scripts/formatter scripts/formatter/formatter_code.jl $files
   ```
   - Give the command a long timeout, up to 10 min. Each run calls `Pkg.instantiate()` and `Pkg.update()`, and the
     first run in a session precompiles JuliaFormatter.
   - `Pkg.update()` rewrites `scripts/formatter/Manifest.toml`. That file is gitignored, so it never shows in a diff.
   - With no arguments the script formats all of `./src` and also `.md` files. Always pass explicit `.jl` paths.

4. **Check the result:**
   ```bash
   git diff --stat -- $files
   ```
   - Formatting must only change layout: line breaks, spacing, `;` before keyword arguments, `for x in`.
     Read the diff. If anything else changed, report it to the user instead of keeping it.
   - `src/` is already formatted on master, so the diff should be limited to lines you edited. A file that
     reformats far beyond your edits was not formatted on this branch. Tell the user rather than silently adding a
     large unrelated diff.

## Scope

- Only `src/` is checked by CI. Format `.jl` files elsewhere (`test/`, `plotting/`, `postprocessing/`, `scripts/`)
  only when the user asks.
- Don't commit unless the user asks. If they do and the code change is already committed, put the formatting in its
  own `run formatter` commit, as earlier commits on this repo do.
- To reproduce the CI check exactly before a push, run the formatter on `./src` and then
  `git diff --quiet || git diff --stat`. That formats every file in `src/`, so do it only on a clean working tree.
