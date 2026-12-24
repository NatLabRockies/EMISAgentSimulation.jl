# ORDC comparison: data loading (port of the load()/load_emis() parts of
# GS_EMIS_packages_AAYAD/working_space/test_runs/no_ordc_rts_2yr/analysis/ordc_vs_base.py).
#
# Unlike the rest of plotting/, these figures read the raw run outputs, not the post-processing folder:
#   <run_dir> = <case dir>/Results/<run>                       (the `run_dir` column of the cases CSV)
#   PSI UC store of sim year N: <case dir>/emis_<case>[-N]/data_store/simulation_store.h5   (year 1 has no suffix)
#   <run_dir>/realized_market_data/year_N.h5, simulation_data_year_N.h5 (checkpoint), investorK/expected_market_data/,
#   shortfall_data_scenario_1_yearN.h5 (PRAS), clean_energy_percentage_yearN.h5, timeseries_data_files/ (Reg inputs).
# HDF5 arrays are converted to the axis order h5py shows (`py`), so the indexing below follows the Python 1:1.

const ORDC_PRODUCTS = ("Synchronous", "Primary")
const ORDC_RES_PRODUCTS = ("Reg_Up", "Reg_Down", "Synchronous", "Primary")
const ORDC_PROFIT_PRODUCTS = ("Energy", "Reg_Up", "Reg_Down", "Synchronous", "Primary", "Capacity", "REC")
const ORDC_BASE = 100.0          # system base (MW): store MW = pu x 100, $/MWh = dual / 100
const ORDC_PRICE_CAP = 9999.0    # an energy zone-hour counts as "at the cap" from here (cap is $10,000/MWh in RTS and ERCOT),
                                 # before the resolution scaling of ED prices (see ordc_cap_threshold)
# technology from the RTS unit name (2nd token), else from the EMIS type
const ORDC_TECH = Dict("CT" => "CT", "CC" => "CC", "STEAM" => "Steam", "NUCLEAR" => "Nuclear", "HYDRO" => "Hydro",
                       "STORAGE" => "Storage", "PV" => "PV", "RTPV" => "RTPV", "WIND" => "Wind", "CSP" => "CSP")
const ORDC_TYPE = Dict("CC" => "CC", "CT" => "CT", "RE_CT" => "CT", "ST" => "Steam", "NU_ST" => "Nuclear", "HY" => "Hydro",
                       "PVe" => "PV", "WT" => "Wind", "BA" => "Storage", "LDES" => "Storage")

"""One run of the ORDC comparison: display label and its Results/<run> folder."""
struct OrdcRun
    label::String
    run_dir::String
end

"""PSI UC store of sim year `year` of a run (nothing if absent)."""
function ordc_store_path(run::OrdcRun, year::Int)
    case_dir = dirname(dirname(run.run_dir))
    p = joinpath(case_dir, "emis_" * basename(case_dir) * (year == 1 ? "" : "-$year"), "data_store", "simulation_store.h5")
    return isfile(p) ? p : nothing
end

"""An HDF5 dataset in h5py axis order (Julia's HDF5 reverses the axes); scalars and strings as read."""
function py(ds)
    a = read(ds)
    return a isa AbstractArray && ndims(a) > 1 ? permutedims(a, ndims(a):-1:1) : a
end
pystr(x) = x isa AbstractVector{UInt8} ? String(x) : string(x)

"""(365, ..., 25) store array (h5py order) -> (8760, ...): first 24 h of each daily step (ordc_vs_base.daily)."""
function daily(a::AbstractArray)
    N = ndims(a)
    b = selectdim(a, N, 1:24)
    p = permutedims(b, (N, 1, (2:N-1)...))            # (24, 365, ...): hour fastest, as numpy's C-order reshape
    return reshape(p, 24 * size(a, 1), size(a)[2:N-1]...)
end

"""tech_of(name, EMIS type): the RTS name token when it is a known technology, else the EMIS type."""
function ordc_tech_of(name::AbstractString, type::AbstractString)
    parts = split(name, "_")
    return length(parts) > 1 && haskey(ORDC_TECH, parts[2]) ? ORDC_TECH[parts[2]] : get(ORDC_TYPE, type, type)
end

"""Reserve data of one run and year from the PSI UC store and realized market data (ordc_vs_base.load).
Products without ORDC in the run (no ReserveDemandCurve variable) are `nothing`; nothing if the store is missing."""
function ordc_load_psi(run::OrdcRun, year::Int)
    sp = ordc_store_path(run, year)
    sp === nothing && return nothing
    out = Dict{String, Any}()
    h5open(sp, "r") do f
        s = f["simulation/decision_models/UC"]
        vars, duals, pars = s["variables"], s["duals"], s["parameters"]
        for p in ORDC_PRODUCTS
            k = "ActivePowerReserveVariable__ReserveDemandCurve__ReserveUp__$p"
            if !haskey(vars, k)
                out[p] = nothing
                continue
            end
            prov = daily(py(vars[k])) .* ORDC_BASE                                   # (8760, units) MW
            units = pystr.(read(vars[k * "__columns"]))
            out[p] = Dict{String, Any}(
                "mw" => vec(sum(prov; dims = 2)), "prov" => prov, "units" => units,
                "price" => abs.(daily(py(duals["RequirementConstraint__ReserveDemandCurve__ReserveUp__$p"]))[:, 1]) ./ ORDC_BASE,
                "bp" => daily(py(pars["DecrementalPiecewiseLinearBreakpointParameter__ReserveDemandCurve__ReserveUp__$p"]))[:, :, 1],
                "slope" => daily(py(pars["DecrementalPiecewiseLinearSlopeParameter__ReserveDemandCurve__ReserveUp__$p"]))[:, :, 1])
        end
        for (p, d) in (("Reg_Up", "ReserveUp"), ("Reg_Down", "ReserveDown"))
            inp = read_csv(joinpath(run.run_dir, "timeseries_data_files", "scenario_1", "sim_year_$year", "Reserves", "$p.csv"))
            out[p] = Dict{String, Any}(
                "req" => daily(py(pars["RequirementTimeSeriesParameter__VariableReserve__$(d)__$p"]))[:, 1] .* ORDC_BASE,
                "short" => daily(py(vars["ReserveRequirementSlack__VariableReserve__$(d)__$p"]))[:, 1] .* ORDC_BASE,
                "price" => abs.(daily(py(duals["RequirementConstraint__VariableReserve__$(d)__$p"]))[:, 1]) ./ ORDC_BASE,
                "input" => Float64.(coalesce.(inp[!, p], NaN)))
        end
    end
    h5open(joinpath(run.run_dir, "realized_market_data", "year_$year.h5"), "r") do r
        rp = r["reserve_perc_uc"]
        for p in ORDC_PRODUCTS            # EMIS's recorded provision (fraction of unit size), same unit order as the store
            out[p] === nothing && continue
            out[p]["emis_perc"] = hcat([haskey(rp, u) && haskey(rp[u], p) ? py(rp[u][p])[:, 1] : fill(NaN, 8760)
                                        for u in out[p]["units"]]...)
        end
        for st in ("uc", "ed")
            z = py(r["energy_price_$st"]["data"])[:, 1, :]
            out["energy_$st"] = vec(mean(z; dims = 2))                              # zone mean $/MWh
        end
    end
    return out
end

"""(da_resolution, rt_resolution) in minutes from the case's simulation_settings.csv (<case dir>/, the folder above
Results/); 60 min with a warning if the file or a setting is missing."""
function ordc_resolutions(run::OrdcRun)
    f = joinpath(dirname(dirname(run.run_dir)), "simulation_settings.csv")
    res = Dict("da_resolution" => 60, "rt_resolution" => 60)
    if isfile(f)
        df = read_csv(f)
        for k in keys(res)
            row = findfirst(==(k), string.(df[!, "SETTING"]))
            row === nothing ? @warn("$k not in $f: assuming 60 min") : (res[k] = parse(Int, string(df[row, "VALUE"])))
        end
    else
        @warn "no $f: assuming 60-minute UC and ED resolution for $(run.label)"
    end
    return res["da_resolution"], res["rt_resolution"]
end

"""Price from which an energy price counts as "at the cap" in a stage ("uc" or "ed"). EMIS stores realized ED prices
>= 990 multiplied by rt_resolution/60 (`scale_voll`, src/markets_simulation/siip_simulation_definition.jl) and UC
energy prices unscaled, so a \$10,000 cap is stored as \$833.33 in a 5-minute ED."""
ordc_cap_threshold(stage::AbstractString, rt_resolution::Integer) =
    stage == "ed" ? ORDC_PRICE_CAP * rt_resolution / 60 : ORDC_PRICE_CAP

"""unit, investor, phase, tech, maxcap of one project group `p` of an EMIS checkpoint."""
function ordc_unit_row(p, name::AbstractString, investor::AbstractString)
    t = p["tech"]
    mx = haskey(t, "active_power_limits") ? read(t["active_power_limits/max"]) : read(t["output_active_power_limits/max"])
    phase = last(split(pystr(read_attribute(p, "build_phase")), "."))
    return (unit = name, investor = investor, phase = String(phase), tech = ordc_tech_of(name, pystr(read(t["type"]))),
            maxcap = Float64(mx))
end

"""Build phase etc. (ordc_unit_row) of every project at the end of `year` (checkpoint simulation_data_year_N.h5), without
the market data ordc_load_emis reads; nothing if the checkpoint is missing. Used for the horizon events of every year."""
function ordc_unit_phases(run::OrdcRun, year::Int)
    f = joinpath(run.run_dir, "simulation_data_year_$year.h5")
    isfile(f) || return nothing
    rows = NamedTuple[]
    h5open(f, "r") do ck
        for inv in keys(ck["investors"]), n in keys(ck["investors/$inv/projects"])
            push!(rows, ordc_unit_row(ck["investors/$inv/projects/$n"], n, inv))
        end
    end
    return DataFrame(rows)
end

"""All other EMIS outputs of one run and year (ordc_vs_base.load_emis)."""
function ordc_load_emis(run::OrdcRun, year::Int)
    R = run.run_dir
    o = Dict{String, Any}()
    cf = Dict{String, Dict{String, Vector{Float64}}}()
    acc = Dict{String, Float64}()
    da_res, rt_res = ordc_resolutions(run)
    o["cap_uc"], o["cap_ed"] = ordc_cap_threshold("uc", rt_res), ordc_cap_threshold("ed", rt_res)
    h5open(joinpath(R, "realized_market_data", "year_$year.h5"), "r") do r
        o["zones"] = pystr.(read(r["energy_price_ed/axis1_values"]))
        for st in ("uc", "ed")
            o["energy_$(st)_z"] = py(r["energy_price_$st/data"])[:, 1, :]           # (8760, zones) $/MWh
        end
        # energy_voll / reserve_voll_uc are stored in system per unit (EMIS divides the PSI MW slack by base_power):
        # MWh = sum(pu) x base x interval length in hours
        o["unserved_ed"] = sum(py(r["energy_voll/data"])[:, 1, :]) * ORDC_BASE * rt_res / 60
        o["unserved_uc"] = sum(py(r["energy_voll_uc/data"])[:, 1, :]) * ORDC_BASE * da_res / 60
        for p in ORDC_RES_PRODUCTS
            # a product absent from the run's market data (not traded) counts as zero price / no shortage
            o["rp_$p"] = haskey(r["reserve_price_uc"], p) ? py(r["reserve_price_uc/$p"])[:, 1] : zeros(8760)
            o["rshort_$p"] = haskey(r["reserve_voll_uc"], p) ? sum(py(r["reserve_voll_uc/$p"])) * ORDC_BASE * da_res / 60 : 0.0
        end
        o["cap_price"] = Float64(first(read(r["capacity_price/data"])))
        o["rec_price"] = Float64(first(read(r["rec_price/data"])))
        o["cet_ratio"] = Float64(first(read(r["cet_achieved_ratio"])))
        num(g) = Dict(u => vec(Float64.(read(r[g][u]))) for u in keys(r[g])
                      if r[g][u] isa HDF5.Dataset && eltype(r[g][u]) <: AbstractFloat)
        o["startup"] = sum((sum(v) for v in values(num("start_up_costs"))); init = 0.0)
        o["shutdown"] = sum((sum(v) for v in values(num("shut_down_costs"))); init = 0.0)
        cf["ed"], cf["uc"] = num("capacity_factors_ed"), num("capacity_factors_uc")
        ab = r["capacity_accepted_bids"]
        for (k, v) in zip(pystr.(read(ab["keys"])), read(ab["values"]))
            acc[k] = v
        end
    end
    # units: checkpoint at the end of this year
    rows = NamedTuple[]
    h5open(joinpath(R, "simulation_data_year_$year.h5"), "r") do ck
        for inv in keys(ck["investors"]), n in keys(ck["investors/$inv/projects"])
            p = ck["investors/$inv/projects/$n"]
            rp = p["finance_data/realized_profit"]
            prof = Dict(zip(pystr.(read(rp["axis1_values"])), py(rp["data"])[year, :]))
            der = haskey(p, "products/Capacity") ? Float64(first(read(p["products/Capacity/derating/values"]))) : NaN
            row = merge(ordc_unit_row(p, n, inv), (derating = der, cap_accepted = Float64(get(acc, n, 0.0))))
            push!(rows, merge(row, NamedTuple(Symbol("profit_$k") => Float64(get(prof, k, 0.0)) for k in ORDC_PROFIT_PRODUCTS)))
        end
    end
    u = DataFrame(rows)
    u.gen_ed_MWh = [haskey(cf["ed"], n) ? sum(cf["ed"][n]) * m : 0.0 for (n, m) in zip(u.unit, u.maxcap)]
    u.gen_uc_MWh = [haskey(cf["uc"], n) ? sum(cf["uc"][n]) * m : 0.0 for (n, m) in zip(u.unit, u.maxcap)]
    o["units"] = u
    # investors' CEM forecast made in this year (invperiod 1 = the year after); only the capacity price is used
    exp = NamedTuple[]
    for inv in sort(filter(d -> startswith(d, "investor") && isdir(joinpath(R, d)), readdir(R)))
        f = joinpath(R, inv, "expected_market_data", "scenario_1_year_$year.h5")
        isfile(f) || continue
        h5open(f, "r") do e
            per = read(e["capacity_price/axis1_values"])
            cp = vec(read(e["capacity_price/data"]))
            for (i, k) in enumerate(per)
                push!(exp, (investor = inv, invperiod = Int(k), cap_price = Float64(cp[i])))
            end
        end
    end
    o["expected"] = isempty(exp) ? DataFrame(investor = String[], invperiod = Int[], cap_price = Float64[]) : DataFrame(exp)
    h5open(joinpath(R, "shortfall_data_scenario_1_year$year.h5"), "r") do sf
        g = sf["shortfall"]
        o["eue"] = Float64(sum(read(g["shortfall_mean"])))             # MWh, PRAS mean over samples
        o["lole"] = Float64(first(read(g["eventperiod_mean"])))
    end
    ce = h5open(f -> vec(read(f["clean_energy_percentage"])), joinpath(R, "clean_energy_percentage_year$year.h5"), "r")
    o["clean_energy"] = Float64(ce[year])
    return o
end
