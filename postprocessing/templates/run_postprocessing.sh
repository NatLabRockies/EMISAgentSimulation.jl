#! /bin/bash
# EMIS post-processing (simulation results -> CSV outputs) of one or more runs. Callable from any folder; the flags go
# to postprocessing/src/emis_post_processing.jl:
#   sbatch run_postprocessing.sh --run RUN_DIR [--run RUN_DIR2 ...] --num-years N --num-zones Z --category C \
#          --output-dir OUT [--case-data DIR ...] [--scenario NAME]
# torc jobs written by submit_workflow.py call it with bash (one run per job). A run whose OUT/<run name> folder
# exists is skipped. One 12-14 year ERCOT run: 0.5-5 h, ~155 GB memory (one full node).

#SBATCH --account=gmlcmarkets
#SBATCH --job-name=emis_postprocessing
#SBATCH --partition=standard
#SBATCH --nodes=1
#SBATCH --time=12:00:00
#SBATCH --output=%x-%j.out

# EMISAgentSimulation.jl checkout whose postprocessing/ is used (the environment variable EMIS_REPO overrides it)
EMIS_REPO=${EMIS_REPO:-/projects/gmlcmarkets/GS_EMIS_packages_AAYAD/EMISAgentSimulation.jl}

# Same Julia as the EMIS runs and the postprocessing Manifest (1.12.7, juliaup)
export PATH=$HOME/.juliaup/bin:$PATH
export JULIA_NUM_THREADS=${JULIA_NUM_THREADS:-32}

P=$EMIS_REPO/postprocessing
# Package caches on node-local disk before Julia starts (scripts/julia_local_depot.sh; EMIS_LOCAL_DEPOT=0 turns it
# off; skipped for checkouts without the script)
[[ -f $EMIS_REPO/scripts/julia_local_depot.sh ]] && source "$EMIS_REPO/scripts/julia_local_depot.sh" "$P"
echo "post-processing with $P ($(git -C "$EMIS_REPO" log -1 --format='%h %ad' --date=short 2>/dev/null)) on $(hostname): $*"
# Spread memory over all NUMA nodes: without it Julia's ~150 GB filled single NUMA nodes and the job stalled on
# page faults (re-reading code from Lustre) for hours (Dec 2026, step/curved ERCOT convex runs)
NUMA=$(command -v numactl >/dev/null && echo "numactl --interleave=all")
$NUMA julia +1.12 --project="$P" "$P/src/emis_post_processing.jl" "$@"
