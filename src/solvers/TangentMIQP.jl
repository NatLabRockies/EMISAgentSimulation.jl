# TangentMIQP: a MathOptInterface optimizer that wraps Xpress, Gurobi or HiGHS and solves convex MIQPs with the
# strategy found for that solver by *-mip-algorithm-discovery research on a unit-commitment family (Dec 2026; Xpress:
# experiment 006). Copied from mip-algorithm-discovery/TangentMIQP.jl/src/TangentMIQP.jl with two changes: MOI is
# MathOptInterface (EMIS does not load Xpress, which would initialize it), and the inner optimizer must be given.
#
#   optimizer = JuMP.optimizer_with_attributes(() -> TangentMIQP.Optimizer(Xpress.Optimizer),
#                                              "MIPRELSTOP" => 1e-2, "MAXTIME" => 7200, ...)
#   optimizer = JuMP.optimizer_with_attributes(() -> TangentMIQP.Optimizer(Gurobi.Optimizer), "MIPGap" => 1e-2, ...)
#   optimizer = JuMP.optimizer_with_attributes(() -> TangentMIQP.Optimizer(HiGHS.Optimizer), "mip_rel_gap" => 1e-2, ...)
#
# Every MOI call is forwarded to the inner optimizer, so for PowerSimulations it behaves like that solver. Only optimize! of a
# qualifying problem is different. A problem qualifies when it is a minimization with integer variables whose
# objective is quadratic with only diagonal, convex terms c x^2 (c >= 0) on variables with finite bounds (e.g. UC with a
# quadratic-cost unit). Anything else (LPs, MILPs, PSI's fixed-integer dual re-solves) is passed through unchanged.
#
# Qualifying optimize! (the solver's profile, PROFILES below, sets the gap/time-limit names and the stages used):
#   0. HiGHS only (restricted stage, experiment 033): on a copy of the tangent MILP of step 1, LP relaxation (<= 10% of
#      the time; its optimal value is a valid lower bound), binaries at 0/1 in the LP fixed, restricted MILP (<= 25% of
#      the remaining time). If the restricted schedule's exact objective is within the gap of the LP bound, it is
#      returned (results served by the wrapper).
#   1. Each c x^2 is replaced by an epigraph variable t with tangent cuts t >= c (2 a x - a^2) at NUM_TANGENTS points a
#      over [l, u]. Every tangent lies below c x^2, so this MILP is a RELAXATION of the original: its bound is a valid
#      lower bound for the original MIQP, and its schedule is feasible for it (same constraints). Time cap: the
#      profile's share of the user's time limit (Xpress 40%, Gurobi/HiGHS 100%).
#   2. If the schedule's exact objective (original quadratic objective) is within the gap of the best valid bound, the
#      original MIQP is solved to the requested gap: results are returned from the MILP solve, with ObjectiveValue and
#      RelativeGap recomputed with the exact objective.
#   3. Otherwise, if the solver can solve MIQPs (Xpress, Gurobi) and time remains, the tangent cuts are removed, the
#      original objective restored, and the MIQP is solved warm-started with the schedule for the remaining time;
#      ObjectiveBound is the larger of the valid bounds. If not (HiGHS, or the time limit was used up), the best
#      schedule found is returned with its exact objective and the best valid bound.
# The tangent variables and cuts are removed lazily, at the next modification or optimize!, so results stay readable
# after optimize! returns.

module TangentMIQP

import MathOptInterface
const MOI = MathOptInterface

const NUM_TANGENTS = 8
const VI = MOI.VariableIndex
const SAF = MOI.ScalarAffineFunction{Float64}
const SQF = MOI.ScalarQuadraticFunction{Float64}
# One entry per qualifying optimize! of any Optimizer in this process: (stage, exact_objective, bound, seconds)
# stage 0 = proven by the HiGHS restricted stage, 1 = proven by the tangent relaxation, 2 = MIQP solved,
# 3 = best schedule returned without proof (time limit, or HiGHS with a remaining gap)
const LOG = NamedTuple{
    (:stage, :objective, :bound, :seconds),
    Tuple{Int, Float64, Float64, Float64},
}[]

"""Per-solver strategy: parameter names and the stages the research selected for that solver."""
Base.@kwdef struct Profile
    gap_name::String                              # raw relative-gap parameter
    default_gap::Float64                          # solver default when the user did not set it
    limit_names::Vector{String}                   # raw time-limit parameters, first = preferred
    integer_limit::Vector{String} = String[]      # limit parameters taking integer seconds
    relaxation_share::Float64                     # share of the time limit for the tangent MILP
    can_solve_miqp::Bool                          # stage 3 (warm-started MIQP) available
    restricted_stage::Bool = false                # stage 0 (HiGHS 033)
    milp_attributes::Vector{Pair{String, Any}} = Pair{String, Any}[]   # set for the tangent MILP only, then restored
end

const PROFILES = Dict(
    # Xpress research, experiment 006: tangent MILP (40% of the time), then warm-started MIQP
    "Xpress" => Profile(; gap_name = "MIPRELSTOP", default_gap = 1e-4,
        limit_names = ["MAXTIME", "TIMELIMIT"],
        integer_limit = ["MAXTIME"], relaxation_share = 0.40, can_solve_miqp = true,
    ),
    # Gurobi research, experiment 004/020: tangent MILP for the whole time
    "Gurobi" =>
        Profile(; gap_name = "MIPGap", default_gap = 1e-4, limit_names = ["TimeLimit"],
            relaxation_share = 1.0, can_solve_miqp = true),
    # HiGHS research, experiment 027/033: restricted stage + tangent MILP with mip_pscost_minreliable 4
    "HiGHS" => Profile(; gap_name = "mip_rel_gap", default_gap = 1e-4,
        limit_names = ["time_limit"],
        relaxation_share = 1.0, can_solve_miqp = false, restricted_stage = true,
        milp_attributes = Pair{String, Any}["mip_pscost_minreliable" => 4]),
)
const LP_SHARE = 0.10                 # HiGHS stage 0: LP relaxation share of the time limit
const RESTRICTED_SHARE = 0.25         # HiGHS stage 0: restricted MILP share of the remaining time
const MIN_STAGE_SECONDS = 1.0         # a stage with less time left is skipped
const MAX_REFINEMENTS = 20            # outer-approximation rounds when the solver has no MIQP stage (HiGHS)

"""Record a qualifying solve in LOG and, if the environment variable TANGENTMIQP_LOG names a file, append it there
(CSV: unix_time,pid,stage,objective,bound,seconds)."""
function _record!(entry)
    push!(LOG, entry)
    path = get(ENV, "TANGENTMIQP_LOG", "")
    if !isempty(path)
        new = !isfile(path)
        open(path, "a") do io
            new && println(io, "unix_time,pid,stage,objective,bound,seconds")
            println(
                io,
                join(
                    (
                        time(),
                        getpid(),
                        entry.stage,
                        entry.objective,
                        entry.bound,
                        entry.seconds,
                    ),
                    ",",
                ),
            )
        end
    end
    return
end

"""Results served by the wrapper instead of the inner optimizer (stage 0, or a schedule kept from another solve)."""
struct Served
    termination::MOI.TerminationStatusCode
    values::Union{Nothing, Dict{VI, Float64}}    # nothing: VariablePrimal from the inner optimizer's last solve
end

mutable struct Optimizer{T <: MOI.AbstractOptimizer} <: MOI.AbstractOptimizer
    inner::T
    make_inner::Any                              # constructor of the inner optimizer (HiGHS stage 0 builds a copy)
    raw::Dict{String, Any}                       # raw parameters set by the user (gap, time limit, threads, ...)
    # active tangent relaxation (removed lazily)
    added_vars::Vector{VI}
    added_cons::Vector{MOI.ConstraintIndex}
    original_objective::Union{Nothing, SQF}
    # results of the last qualifying solve
    certified::Bool                              # the exact objective is reported instead of the inner one
    exact_objective::Float64
    relaxation_bound::Float64
    served::Union{Nothing, Served}
    solve_time::Float64
    log::Vector{String}                          # one line per qualifying solve (for checks)
end
function Optimizer(make_inner)                   # e.g. Xpress.Optimizer
    inner = make_inner()
    return Optimizer{typeof(inner)}(inner, make_inner, Dict{String, Any}(), VI[],
        MOI.ConstraintIndex[], nothing,
        false, NaN, -Inf, nothing, 0.0, String[])
end

function profile(o::Optimizer)
    name = MOI.get(o.inner, MOI.SolverName())
    for (key, p) in PROFILES
        startswith(name, key) && return p
    end
    return nothing                               # unknown solver: everything is passed through
end

# ---- lazy cleanup: restore the original model before anything changes it ------------------------------------------
function cleanup!(o::Optimizer)
    if o.original_objective !== nothing
        MOI.delete(o.inner, o.added_cons)
        MOI.delete(o.inner, o.added_vars)
        MOI.set(o.inner, MOI.ObjectiveFunction{SQF}(), o.original_objective)
        empty!(o.added_cons)
        empty!(o.added_vars)
        o.original_objective = nothing
    end
    o.certified = false
    o.served = nothing
    return
end

# ---- forwarding (exact MOI signatures, to avoid method ambiguities) ------------------------------------------------
MOI.is_empty(o::Optimizer) = MOI.is_empty(o.inner)
MOI.empty!(o::Optimizer) =
    (o.original_objective = nothing; empty!(o.added_cons); empty!(o.added_vars);
        o.certified = false; o.served = nothing; MOI.empty!(o.inner))
MOI.supports_incremental_interface(o::Optimizer) =
    MOI.supports_incremental_interface(o.inner)
MOI.copy_to(dest::Optimizer, src::MOI.ModelLike) = MOI.Utilities.default_copy_to(dest, src)
MOI.Utilities.final_touch(o::Optimizer, index_map) =
    MOI.Utilities.final_touch(o.inner, index_map)
MOI.supports(
    o::Optimizer,
    a::Union{MOI.AbstractOptimizerAttribute, MOI.AbstractModelAttribute},
) = MOI.supports(o.inner, a)
MOI.supports(o::Optimizer,
    a::Union{MOI.AbstractVariableAttribute, MOI.AbstractConstraintAttribute},
    ::Type{T}) where {T <: MOI.Index} = MOI.supports(o.inner, a, T)
MOI.supports_constraint(
    o::Optimizer,
    ::Type{F},
    ::Type{S},
) where {F <: MOI.AbstractFunction, S <: MOI.AbstractSet} =
    MOI.supports_constraint(o.inner, F, S)
MOI.supports_add_constrained_variable(
    o::Optimizer,
    ::Type{S},
) where {S <: MOI.AbstractScalarSet} =
    MOI.supports_add_constrained_variable(o.inner, S)
MOI.supports_add_constrained_variables(
    o::Optimizer,
    ::Type{S},
) where {S <: MOI.AbstractVectorSet} =
    MOI.supports_add_constrained_variables(o.inner, S)
MOI.supports_add_constrained_variables(o::Optimizer, ::Type{MOI.Reals}) =
    MOI.supports_add_constrained_variables(o.inner, MOI.Reals)

MOI.add_variable(o::Optimizer) = (cleanup!(o); MOI.add_variable(o.inner))
MOI.add_variables(o::Optimizer, n::Int) = (cleanup!(o); MOI.add_variables(o.inner, n))
MOI.add_constrained_variable(o::Optimizer, s::MOI.AbstractScalarSet) =
    (cleanup!(o); MOI.add_constrained_variable(o.inner, s))
MOI.add_constrained_variables(o::Optimizer, s::MOI.AbstractVectorSet) =
    (cleanup!(o); MOI.add_constrained_variables(o.inner, s))
MOI.add_constrained_variables(o::Optimizer, s::Vector{<:MOI.AbstractScalarSet}) =
    (cleanup!(o); MOI.add_constrained_variables(o.inner, s))
MOI.add_constraint(o::Optimizer, f::MOI.AbstractFunction, s::MOI.AbstractSet) =
    (cleanup!(o); MOI.add_constraint(o.inner, f, s))
MOI.add_constraints(
    o::Optimizer,
    f::Vector{<:MOI.AbstractFunction},
    s::Vector{<:MOI.AbstractSet},
) =
    (cleanup!(o); MOI.add_constraints(o.inner, f, s))
MOI.delete(o::Optimizer, i::MOI.Index) = (cleanup!(o); MOI.delete(o.inner, i))
MOI.delete(o::Optimizer, i::Vector{<:MOI.Index}) = (cleanup!(o); MOI.delete(o.inner, i))
MOI.is_valid(o::Optimizer, i::MOI.Index) = MOI.is_valid(o.inner, i)
MOI.modify(o::Optimizer, c::MOI.ConstraintIndex, ch::MOI.AbstractFunctionModification) =
    (cleanup!(o); MOI.modify(o.inner, c, ch))
MOI.modify(
    o::Optimizer,
    c::Vector{<:MOI.ConstraintIndex},
    ch::Vector{<:MOI.AbstractFunctionModification},
) =
    (cleanup!(o); MOI.modify(o.inner, c, ch))
MOI.modify(o::Optimizer, a::MOI.ObjectiveFunction, ch::MOI.AbstractFunctionModification) =
    (cleanup!(o); MOI.modify(o.inner, a, ch))

function MOI.set(o::Optimizer, a::MOI.RawOptimizerAttribute, v)
    o.raw[a.name] = v
    return MOI.set(o.inner, a, v)
end
MOI.set(o::Optimizer, a::MOI.AbstractOptimizerAttribute, v) = MOI.set(o.inner, a, v)
MOI.set(o::Optimizer, a::MOI.AbstractModelAttribute, v) =
    (cleanup!(o); MOI.set(o.inner, a, v))
MOI.set(o::Optimizer, a::MOI.AbstractVariableAttribute, i::VI, v) =
    (cleanup!(o); MOI.set(o.inner, a, i, v))
MOI.set(o::Optimizer, a::MOI.AbstractVariableAttribute, i::Vector{VI}, v::Vector) =
    (cleanup!(o); MOI.set(o.inner, a, i, v))
MOI.set(o::Optimizer, a::MOI.AbstractConstraintAttribute, i::MOI.ConstraintIndex, v) =
    (cleanup!(o); MOI.set(o.inner, a, i, v))
MOI.set(
    o::Optimizer,
    a::MOI.AbstractConstraintAttribute,
    i::Vector{<:MOI.ConstraintIndex},
    v::Vector,
) =
    (cleanup!(o); MOI.set(o.inner, a, i, v))
MOI.set(o::Optimizer, a::MOI.ConstraintFunction, i::MOI.ConstraintIndex, v) =
    (cleanup!(o); MOI.set(o.inner, a, i, v))
MOI.set(o::Optimizer, a::MOI.ConstraintSet, i::MOI.ConstraintIndex, v) =
    (cleanup!(o); MOI.set(o.inner, a, i, v))

MOI.get(o::Optimizer, a::MOI.AbstractOptimizerAttribute) = MOI.get(o.inner, a)
MOI.get(o::Optimizer, a::MOI.AbstractModelAttribute) = MOI.get(o.inner, a)
MOI.get(o::Optimizer, a::MOI.AbstractVariableAttribute, i::VI) = MOI.get(o.inner, a, i)
MOI.get(o::Optimizer, a::MOI.AbstractVariableAttribute, i::Vector{VI}) =
    MOI.get(o.inner, a, i)
MOI.get(o::Optimizer, a::MOI.AbstractConstraintAttribute, i::MOI.ConstraintIndex) =
    MOI.get(o.inner, a, i)
MOI.get(
    o::Optimizer,
    a::MOI.AbstractConstraintAttribute,
    i::Vector{<:MOI.ConstraintIndex},
) = MOI.get(o.inner, a, i)
MOI.get(o::Optimizer, ::Type{VI}, name::String) = MOI.get(o.inner, VI, name)
MOI.get(o::Optimizer, ::Type{C}, name::String) where {C <: MOI.ConstraintIndex} =
    MOI.get(o.inner, C, name)
MOI.compute_conflict!(o::Optimizer) = MOI.compute_conflict!(o.inner)
MOI.get(o::Optimizer, ::MOI.SolverName) =
    "TangentMIQP(" * MOI.get(o.inner, MOI.SolverName()) * ")"

# Results that differ after a qualifying solve (exact objective, combined bound, total time, served schedule)
MOI.get(o::Optimizer, a::MOI.ObjectiveValue) =
    o.certified ? o.exact_objective : MOI.get(o.inner, a)
function MOI.get(o::Optimizer, a::MOI.ObjectiveBound)
    o.served !== nothing && o.served.values !== nothing && return o.relaxation_bound
    b = MOI.get(o.inner, a)
    return isfinite(o.relaxation_bound) ? max(b, o.relaxation_bound) : b
end
function MOI.get(o::Optimizer, a::MOI.RelativeGap)
    o.certified || isfinite(o.relaxation_bound) || return MOI.get(o.inner, a)
    obj, bnd = MOI.get(o, MOI.ObjectiveValue()), MOI.get(o, MOI.ObjectiveBound())
    return abs(obj - bnd) / max(abs(obj), 1e-9)
end
MOI.get(o::Optimizer, ::MOI.SolveTimeSec) = o.solve_time
MOI.get(o::Optimizer, a::MOI.TerminationStatus) =
    o.served === nothing ? MOI.get(o.inner, a) : o.served.termination
function MOI.get(o::Optimizer, a::MOI.RawStatusString)
    o.served === nothing && return MOI.get(o.inner, a)
    return "TangentMIQP: $(o.served.termination), schedule served by the wrapper (see TangentMIQP.LOG)"
end
_served_values(o::Optimizer) = o.served === nothing ? nothing : o.served.values
function MOI.get(o::Optimizer, a::MOI.ResultCount)
    return _served_values(o) === nothing ? MOI.get(o.inner, a) : 1
end
function MOI.get(o::Optimizer, a::MOI.PrimalStatus)
    _served_values(o) === nothing && return MOI.get(o.inner, a)
    return a.result_index == 1 ? MOI.FEASIBLE_POINT : MOI.NO_SOLUTION
end
function MOI.get(o::Optimizer, a::MOI.DualStatus)
    return _served_values(o) === nothing ? MOI.get(o.inner, a) : MOI.NO_SOLUTION
end
function MOI.get(o::Optimizer, a::MOI.VariablePrimal, i::VI)
    vals = _served_values(o)
    vals === nothing && return MOI.get(o.inner, a, i)
    MOI.check_result_index_bounds(o, a)
    return vals[i]
end
function MOI.get(o::Optimizer, a::MOI.VariablePrimal, i::Vector{VI})
    vals = _served_values(o)
    vals === nothing && return MOI.get(o.inner, a, i)
    MOI.check_result_index_bounds(o, a)
    return [vals[x] for x in i]
end

# ---- optimize! -----------------------------------------------------------------------------------------------------
function _bounds(model, x::VI)
    l, u = -Inf, Inf
    for S in (
        MOI.GreaterThan{Float64},
        MOI.LessThan{Float64},
        MOI.EqualTo{Float64},
        MOI.Interval{Float64},
    )
        ci = MOI.ConstraintIndex{VI, S}(x.value)
        MOI.is_valid(model, ci) || continue
        s = MOI.get(model, MOI.ConstraintSet(), ci)
        s isa MOI.GreaterThan && (l = s.lower)
        s isa MOI.LessThan && (u = s.upper)
        s isa MOI.EqualTo && (l = u = s.value)
        s isa MOI.Interval && (l = s.lower; u = s.upper)
    end
    return l, u
end

"""Diagonal convex quadratic terms (x, c) of the objective c x^2 if the problem qualifies, else nothing."""
function _qualifying_terms(o::Optimizer)
    MOI.get(o.inner, MOI.ObjectiveSense()) == MOI.MIN_SENSE || return nothing
    MOI.get(o.inner, MOI.ObjectiveFunctionType()) == SQF || return nothing
    types = MOI.get(o.inner, MOI.ListOfConstraintTypesPresent())
    any(t -> t[1] == VI && t[2] in (MOI.ZeroOne, MOI.Integer), types) || return nothing
    f = MOI.get(o.inner, MOI.ObjectiveFunction{SQF}())
    terms = Tuple{VI, Float64, Float64, Float64}[]
    for t in f.quadratic_terms
        t.variable_1 == t.variable_2 || return nothing
        c = t.coefficient / 2                     # MOI: diagonal coefficient q means q/2 x^2
        c >= 0 || return nothing
        l, u = _bounds(o.inner, t.variable_1)
        (isfinite(l) && isfinite(u)) || return nothing
        push!(terms, (t.variable_1, c, l, u))
    end
    return isempty(terms) ? nothing : (f, terms)
end

_raw(o::Optimizer, name, default) = get(o.raw, name, default)
_exact(f::SQF, value) = MOI.Utilities.eval_variables(value, f)
_gap(obj, bnd) = abs(obj - bnd) / max(abs(obj), 1e-9)

function _set_limit!(model, p::Profile, name, seconds)
    v = name in p.integer_limit ? max(1, floor(Int, seconds)) : max(0.0, seconds)
    MOI.set(model, MOI.RawOptimizerAttribute(name), v)
    return
end

"""HiGHS stage 0 on a copy of the tangent MILP (the inner model with cuts): LP relaxation, binaries at 0/1 in the LP
fixed, restricted MILP. Returns (lp_bound, schedule of the original variables or nothing)."""
function _restricted_stage(o::Optimizer, p::Profile, limit_name, time_left)
    copy = o.make_inner()
    for (k, v) in o.raw                          # same parameters, threads included (HiGHS fixes its scheduler)
        MOI.set(copy, MOI.RawOptimizerAttribute(k), v)
    end
    for a in (MOI.Silent(), MOI.NumberOfThreads())     # also when set through MOI attributes (set_silent, ...)
        MOI.supports(copy, a) && MOI.set(copy, a, MOI.get(o.inner, a))
    end
    index_map = MOI.copy_to(copy, o.inner)
    budget = time_left()
    MOI.set(copy, MOI.RawOptimizerAttribute("solve_relaxation"), true)
    isfinite(budget) && _set_limit!(copy, p, limit_name, LP_SHARE * budget)
    MOI.optimize!(copy)
    MOI.get(copy, MOI.TerminationStatus()) == MOI.OPTIMAL || return (-Inf, nothing)   # only an optimal LP is a bound
    lp_bound = MOI.get(copy, MOI.ObjectiveValue())
    binaries = [
        VI(ci.value) for
        ci in MOI.get(o.inner, MOI.ListOfConstraintIndices{VI, MOI.ZeroOne}())
    ]
    nfixed = 0
    for x in binaries
        y = index_map[x]
        v = MOI.get(copy, MOI.VariablePrimal(), y)
        (v <= 1e-6 || v >= 1 - 1e-6) || continue
        for S in (
            MOI.GreaterThan{Float64},
            MOI.LessThan{Float64},
            MOI.EqualTo{Float64},
            MOI.Interval{Float64},
        )
            ci = MOI.ConstraintIndex{VI, S}(y.value)
            MOI.is_valid(copy, ci) && MOI.delete(copy, ci)
        end
        MOI.add_constraint(copy, y, MOI.EqualTo(round(v)))
        nfixed += 1
    end
    MOI.set(copy, MOI.RawOptimizerAttribute("solve_relaxation"), false)
    budget = time_left()
    isfinite(budget) && _set_limit!(copy, p, limit_name, RESTRICTED_SHARE * budget)
    MOI.optimize!(copy)
    push!(
        o.log,
        "stage 0: lp_bound=$lp_bound fixed $nfixed of $(length(binaries)) binaries, restricted " *
        "$(MOI.get(copy, MOI.TerminationStatus()))",
    )
    (
        MOI.get(copy, MOI.ResultCount()) > 0 &&
        MOI.get(copy, MOI.PrimalStatus()) == MOI.FEASIBLE_POINT
    ) ||
        return (lp_bound, nothing)
    schedule = Dict{VI, Float64}()
    for x in MOI.get(o.inner, MOI.ListOfVariableIndices())
        x in o.added_vars && continue
        schedule[x] = MOI.get(copy, MOI.VariablePrimal(), index_map[x])
    end
    return (lp_bound, schedule)
end

function MOI.optimize!(o::Optimizer)
    cleanup!(o)
    o.relaxation_bound = -Inf
    start = time()
    p = profile(o)
    q = p === nothing ? nothing : _qualifying_terms(o)
    if q === nothing
        MOI.optimize!(o.inner)
        o.solve_time = time() - start
        return
    end
    original, terms = q
    gap_target = Float64(_raw(o, p.gap_name, p.default_gap))
    # time limit as the user set it (e.g. Xpress MAXTIME integer seconds or TIMELIMIT seconds)
    limit_name =
        p.limit_names[something(findfirst(n -> haskey(o.raw, n), p.limit_names), 1)]
    time_limit = Float64(_raw(o, limit_name, Inf))
    time_left() = time_limit - (time() - start)
    restore_limit!() =
        haskey(o.raw, limit_name) &&
        MOI.set(o.inner, MOI.RawOptimizerAttribute(limit_name), o.raw[limit_name])
    # Stage 1 model: tangent relaxation
    relaxed = SAF(copy(original.affine_terms), original.constant)   # copy: original must stay unchanged
    for (x, c, l, u) in terms
        t = MOI.add_variable(o.inner)
        push!(o.added_vars, t)
        for a in range(l, u; length = NUM_TANGENTS)
            f = SAF([MOI.ScalarAffineTerm(1.0, t), MOI.ScalarAffineTerm(-2c * a, x)], 0.0)
            push!(o.added_cons, MOI.add_constraint(o.inner, f, MOI.GreaterThan(-c * a^2)))
        end
        push!(relaxed.terms, MOI.ScalarAffineTerm(1.0, t))
    end
    o.original_objective = original
    MOI.set(o.inner, MOI.ObjectiveFunction{SAF}(), relaxed)
    # Stage 0 (HiGHS): restricted MILP on a copy
    best, best_objective = nothing, Inf          # best schedule not held by the inner optimizer (stage 0)
    if p.restricted_stage
        lp_bound, schedule0 = _restricted_stage(o, p, limit_name, time_left)
        o.relaxation_bound = lp_bound
        if schedule0 !== nothing
            best, best_objective = schedule0, _exact(original, v -> schedule0[v])
            if isfinite(lp_bound) && _gap(best_objective, lp_bound) <= gap_target
                o.certified, o.exact_objective = true, best_objective
                o.served = Served(MOI.OPTIMAL, best)
                o.solve_time = time() - start
                push!(
                    o.log,
                    "certified stage 0: obj=$best_objective bound=$lp_bound t=$(o.solve_time)",
                )
                _record!((
                    stage = 0,
                    objective = best_objective,
                    bound = lp_bound,
                    seconds = o.solve_time,
                ))
                return
            end
        end
    end
    # Stage 1: tangent MILP; without an MIQP stage (HiGHS), refined by outer approximation while the MILP meets its gap
    # but the exact objective does not: a tangent at each term's current value is added and the MILP re-solved
    saved = Pair{String, Any}[]
    for (k, v) in p.milp_attributes
        push!(saved, k => MOI.get(o.inner, MOI.RawOptimizerAttribute(k)))
        MOI.set(o.inner, MOI.RawOptimizerAttribute(k), v)
    end
    started = VI[]                                # variables given a start by the refinement (cleared afterwards)
    rounds = 0
    schedule, previous = nothing, nothing         # MILP schedule of the last round / of the round before
    while true
        if isfinite(time_limit)
            share = if rounds == 0
                min(p.relaxation_share * time_limit, time_left())
            else
                time_left()
            end
            _set_limit!(o.inner, p, limit_name, share)
        end
        MOI.optimize!(o.inner)
        isfinite(time_limit) && restore_limit!()
        schedule = nothing
        milp_objective = Inf
        if MOI.get(o.inner, MOI.ResultCount()) > 0 &&
           MOI.get(o.inner, MOI.PrimalStatus()) == MOI.FEASIBLE_POINT
            b = MOI.get(o.inner, MOI.ObjectiveBound())
            isfinite(b) && (o.relaxation_bound = max(o.relaxation_bound, b))
            vars = MOI.get(o.inner, MOI.ListOfVariableIndices())
            schedule = Dict(
                v => MOI.get(o.inner, MOI.VariablePrimal(), v) for
                v in vars if !(v in o.added_vars)
            )
            milp_objective = _exact(original, v -> schedule[v])
        elseif p.restricted_stage
            b = MOI.get(o.inner, MOI.ObjectiveBound())  # bound without a schedule (HiGHS time limit)
            isfinite(b) && (o.relaxation_bound = max(o.relaxation_bound, b))
        end
        if schedule !== nothing && milp_objective <= best_objective
            best, best_objective = nothing, milp_objective     # the inner optimizer holds the best schedule
        elseif best === nothing && isfinite(best_objective)
            best = previous                                   # an earlier round's schedule is better: serve it
        end
        certified =
            isfinite(best_objective) && isfinite(o.relaxation_bound) &&
            _gap(best_objective, o.relaxation_bound) <= gap_target
        refine =
            !certified && !p.can_solve_miqp && schedule !== nothing &&
            rounds < MAX_REFINEMENTS &&
            MOI.get(o.inner, MOI.TerminationStatus()) == MOI.OPTIMAL &&
            (!isfinite(time_limit) || time_left() >= MIN_STAGE_SECONDS)
        refine || break
        rounds += 1
        previous = schedule                       # kept in case a later round finds a worse schedule
        for (i, (x, c, l, u)) in enumerate(terms)
            a, t = schedule[x], o.added_vars[i]
            f = SAF([MOI.ScalarAffineTerm(1.0, t), MOI.ScalarAffineTerm(-2c * a, x)], 0.0)
            push!(o.added_cons, MOI.add_constraint(o.inner, f, MOI.GreaterThan(-c * a^2)))
        end
        for (v, val) in schedule                  # start: the schedule, epigraph variables at their exact cost
            MOI.set(o.inner, MOI.VariablePrimalStart(), v, val)
            push!(started, v)
        end
        for (i, (x, c, l, u)) in enumerate(terms)
            MOI.set(o.inner, MOI.VariablePrimalStart(), o.added_vars[i], c * schedule[x]^2)
        end
    end
    for (k, v) in saved
        MOI.set(o.inner, MOI.RawOptimizerAttribute(k), v)
    end
    for v in started
        MOI.set(o.inner, MOI.VariablePrimalStart(), v, nothing)
    end
    rounds > 0 && push!(o.log, "outer approximation: $rounds refinement round(s)")
    if isfinite(best_objective) && isfinite(o.relaxation_bound) &&
       _gap(best_objective, o.relaxation_bound) <= gap_target
        o.certified, o.exact_objective = true, best_objective   # results stay those of the MILP solve (or served)
        best === nothing || (o.served = Served(MOI.OPTIMAL, best))
        o.solve_time = time() - start
        push!(
            o.log,
            "certified stage 1: obj=$best_objective bound=$(o.relaxation_bound) t=$(o.solve_time)",
        )
        _record!((
            stage = 1,
            objective = best_objective,
            bound = o.relaxation_bound,
            seconds = o.solve_time,
        ))
        return
    end
    if !p.can_solve_miqp || (isfinite(time_limit) && time_left() < MIN_STAGE_SECONDS)
        # No MIQP stage: best schedule with its exact objective and the best valid bound
        o.solve_time = time() - start
        if isfinite(best_objective)
            o.certified, o.exact_objective = true, best_objective
            inner_status = MOI.get(o.inner, MOI.TerminationStatus())
            # the MILP may have met its gap while the exact objective did not: not OPTIMAL for the original problem
            status = inner_status == MOI.OPTIMAL ? MOI.ALMOST_OPTIMAL : inner_status
            o.served = Served(status, best)
        end
        push!(
            o.log,
            "stage 3: obj=$best_objective bound=$(o.relaxation_bound) t=$(o.solve_time)",
        )
        _record!((
            stage = 3,
            objective = best_objective,
            bound = o.relaxation_bound,
            seconds = o.solve_time,
        ))
        return
    end
    # Stage 2: original MIQP, warm-started
    bound1 = o.relaxation_bound
    start_values = best === nothing ? schedule : best
    cleanup!(o)
    o.relaxation_bound = bound1
    if start_values !== nothing
        for (v, val) in start_values
            MOI.set(o.inner, MOI.VariablePrimalStart(), v, val)
        end
    end
    isfinite(time_limit) && _set_limit!(o.inner, p, limit_name, time_left())
    MOI.optimize!(o.inner)
    isfinite(time_limit) && restore_limit!()
    o.solve_time = time() - start
    push!(o.log, "stage 2: bound1=$bound1 t=$(o.solve_time)")
    has = MOI.get(o.inner, MOI.ResultCount()) > 0
    _record!((stage = 2, objective = has ? MOI.get(o.inner, MOI.ObjectiveValue()) : NaN,
        bound = MOI.get(o, MOI.ObjectiveBound()), seconds = o.solve_time))
    return
end

end # module
