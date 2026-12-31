#! /bin/bash
# EMIS plotting (figures + data tables) of runs that are post-processed already. Copy this file, plot_settings.yaml
# and plot_cases.csv from EMISAgentSimulation.jl/plotting/templates/ into your analysis folder, edit them, and from
# that folder run
#   sbatch run_plotting.sh                                  # uses ./plot_settings.yaml
#   sbatch run_plotting.sh other_settings.yaml              # another settings file
#   sbatch run_plotting.sh plot_settings.yaml --num-years 10   # extra flags override the YAML (plotting README)
# or without sbatch: bash run_plotting.sh (torc jobs call it so). One 14-year, 8-zone run: ~3.5 min, ~4.6 GB.

#SBATCH --account=gmlcmarkets
#SBATCH --job-name=emis_plotting
#SBATCH --partition=short
#SBATCH --nodes=1
#SBATCH --time=04:00:00
#SBATCH --output=%x-%j.out

# EMISAgentSimulation.jl checkout whose plotting/ is used (the environment variable EMIS_REPO overrides it)
EMIS_REPO=${EMIS_REPO:-/projects/gmlcmarkets/GS_EMIS_packages_AAYAD/EMISAgentSimulation.jl}

# Same Julia as the EMIS runs (1.12.7, juliaup)
export PATH=$HOME/.juliaup/bin:$PATH

cd "${SLURM_SUBMIT_DIR:-$(pwd)}"
CONFIG=plot_settings.yaml
if [[ $# -gt 0 && $1 != --* ]]; then CONFIG=$1; shift; fi
[[ -f $CONFIG ]] || { echo "settings file not found: $(pwd)/$CONFIG"; exit 1; }
CONFIG=$(realpath "$CONFIG")

P=$EMIS_REPO/plotting
# Package caches on node-local disk before Julia starts (scripts/julia_local_depot.sh; EMIS_LOCAL_DEPOT=0 turns it
# off; skipped for checkouts without the script)
[[ -f $EMIS_REPO/scripts/julia_local_depot.sh ]] && source "$EMIS_REPO/scripts/julia_local_depot.sh" "$P"
julia +1.12 --project="$P" "$P/viz.jl" --config "$CONFIG" "$@" &&
julia +1.12 --project="$P" "$P/ra_viz.jl" --config "$CONFIG" "$@" || exit 1

# Slide deck (plotting/slides/make_slides.py): SLIDES=<yaml>, else slides.yaml next to the settings file or this script
HERE=$(dirname "$(realpath "${BASH_SOURCE[0]}")")
# The settings the plotting ran with go along, so the deck uses the same runs and plot folder; a failing slide build
# fails the job.
for s in "${SLIDES:-}" "$(dirname "$CONFIG")/slides.yaml" "$HERE/slides.yaml"; do
    if [[ -n $s && -f $s ]]; then
        python3 "$P/slides/make_slides.py" "$s" --plot-settings "$CONFIG" || { echo "slide deck failed: $s" >&2; exit 1; }
        break
    fi
done
