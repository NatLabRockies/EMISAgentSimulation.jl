#! /bin/bash

#SBATCH --account=gmlcmarkets
#SBATCH --output=logs/%j-%x.out
#SBATCH --time=04:00:00
#SBATCH --mail-user=abdelrahman.ayad@nlr.gov
#SBATCH --mail-type=BEGIN,END,FAIL

# Same Julia as the EMIS runs and this Manifest (1.12.7, juliaup); `module load julia` gives 1.12.6 (changed Nov 11)
# module load julia
export PATH=$HOME/.juliaup/bin:$PATH

export JULIA_NUM_THREADS=32

# Flags (all optional) are passed through, e.g.:
#   sbatch run_post_processing.sh --num-years 6 --num-zones 3 --output-dir DIR --run RUN_DIR [--run RUN_DIR ...]
julia --project=. /projects/gmlcmarkets/GS_EMIS_packages_AAYAD/EMISPostProcessing.jl/src/emis_post_processing.jl "$@"
