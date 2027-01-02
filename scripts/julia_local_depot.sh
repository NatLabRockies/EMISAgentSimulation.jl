# Source this from a job script before starting Julia:
#     source "$EMIS_REPO/scripts/julia_local_depot.sh" "<project folder with Manifest.toml>"
#
# Copies, for every package in the project's Manifest, its compiled caches (.ji/.so) and its source folder
# (packages/<name>/<slug>) from the shared depot (the first entry of JULIA_DEPOT_PATH) to node-local disk, keeping
# timestamps, and puts that copy first in JULIA_DEPOT_PATH. To accept a cache, Julia 1.12 reads the whole .so and every
# source file of the package (CRC checks, base/loading.jl stale_cachefile / isvalid_pkgimage_crc) and then maps the
# .so; from Lustre these are many small reads, which took tens of minutes on slow days (Dec 2026). Julia takes the
# sources from the first depot that has them (resolve_depot), so the local copy is used. Artifacts, scratch spaces
# and packages tracked by path (dev) are still read where they are.
#
# Julia loads any valid cache variant of a package, whatever environment wrote it, so all variants are copied. If
# Julia has to compile (no valid cache), it writes into the local copy; those new caches are copied back to the shared
# depot when the job script exits, so the next job finds them. (Julia also touches every cache it loads; a touched,
# unchanged cache is not copied back.)
#
# Off with EMIS_LOCAL_DEPOT=0. Node-local folder: $TMPDIR (Slurm's per-job folder), else /tmp. On Kestrel both are
# tmpfs, so the copy uses memory (5-7 GB for the postprocessing and plotting environments).

_emis_local_depot() {
    local project=$1
    [[ ${EMIS_LOCAL_DEPOT:-1} == 0 ]] && { echo "local depot: off (EMIS_LOCAL_DEPOT=0)"; return 0; }
    local manifest=$project/Manifest.toml
    [[ -f $manifest ]] || { echo "local depot: no $manifest, using the shared depot"; return 0; }
    local shared=${JULIA_DEPOT_PATH%%:*}
    [[ -n $shared ]] || shared=$HOME/.julia
    local ver
    ver=$(julia +1.12 --startup-file=no -e 'print("v", VERSION.major, ".", VERSION.minor)' 2>/dev/null) ||
        { echo "local depot: could not run julia, using the shared depot"; return 0; }
    local src=$shared/compiled/$ver
    local root=${TMPDIR:-/tmp}/julia_depot_${USER}_${SLURM_JOB_ID:-$$}
    local dst=$root/compiled/$ver
    mkdir -p "$dst" || { echo "local depot: cannot create $dst, using the shared depot"; return 0; }

    local t0=$SECONDS
    local names
    names=$(grep -oP '^\[\[deps\.\K[^\]]+' "$manifest")
    # one cp per package, 8 at a time; -p keeps the timestamps Julia orders the variants by
    printf '%s\n' $names | xargs -P 8 -I{} sh -c '[ -d "$1/$3" ] && cp -rp "$1/$3" "$2/" || true' _ "$src" "$dst" {}
    # source folders of registered packages: packages/<name>/<version slug from uuid and git-tree-sha1>
    local slugs
    slugs=$(julia +1.12 --startup-file=no -e 'using TOML: TOML
        for (n, v) in TOML.parsefile(ARGS[1])["deps"], e in v
            haskey(e, "git-tree-sha1") && println(n, "/", Base.version_slug(Base.UUID(e["uuid"]), Base.SHA1(e["git-tree-sha1"])))
        end' "$manifest" 2>/dev/null)
    printf '%s\n' $slugs | xargs -P 16 -I{} sh -c '[ -d "$1/packages/$3" ] && mkdir -p "$2/packages/$3" &&
        cp -rp "$1/packages/$3/." "$2/packages/$3/" || true' _ "$shared" "$root" {}
    local copied
    copied=$(du -sh "$root" 2>/dev/null | cut -f1)
    # stamp after the copy: files newer than this were compiled during the job
    touch "$root/.copied"

    export JULIA_DEPOT_PATH="$root:$JULIA_DEPOT_PATH"
    [[ $JULIA_DEPOT_PATH == *: ]] || JULIA_DEPOT_PATH="$JULIA_DEPOT_PATH:"      # keep the bundled stdlib depots
    export EMIS_LOCAL_DEPOT_ROOT=$root EMIS_LOCAL_DEPOT_SHARED=$shared
    echo "local depot: $copied (caches of $(wc -w <<< "$names") packages, sources of $(wc -w <<< "$slugs") packages) copied to $root in $((SECONDS - t0)) s"
    trap _emis_local_depot_sync_back EXIT
}

# Copy caches compiled during the job back to the shared depot (atomically: temporary name, then rename), then delete
# the local copy. Compiled = a new .so (with its .ji), or a .ji the shared depot does not have.
_emis_local_depot_sync_back() {
    local root=$EMIS_LOCAL_DEPOT_ROOT shared=$EMIS_LOCAL_DEPOT_SHARED
    [[ -n $root && -d $root/compiled ]] || return 0
    local n=0 f rel
    while IFS= read -r f; do
        rel=${f#"$root"/}
        case $f in
            *.so) ;;
            *.ji) [[ -e $shared/$rel && ! ( ${f%.ji}.so -nt $root/.copied ) ]] && continue ;;
            *) continue ;;
        esac
        mkdir -p "$shared/$(dirname "$rel")" &&
            cp -p "$f" "$shared/$rel.tmp.$$" && mv -f "$shared/$rel.tmp.$$" "$shared/$rel" && n=$((n + 1))
    done < <(find "$root/compiled" -type f -newer "$root/.copied")
    [[ $n -gt 0 ]] && echo "local depot: copied $n newly compiled cache files back to $shared"
    rm -rf "$root"
}

_emis_local_depot "$1"
