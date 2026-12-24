# Unit tests of EMISAgentSimulation.TangentMIQP (src/solvers/TangentMIQP.jl) on small models, one testset per solver.
# HiGHS always runs. Xpress runs when it loads (licensed install, e.g. `module load xpressmp/9.8.1`); otherwise it is
# skipped with a message. Xpress is an EMIS dependency, so it is loaded by package id (not a test dependency).
using Test
using JuMP
import HiGHS
using EMISAgentSimulation: TangentMIQP

const XPRESS_ID = Base.PkgId(Base.UUID("9e70acf3-d6c9-5be6-b5bd-4e2c73e3e054"), "Xpress")
const XPRESS = try
    Base.require(XPRESS_ID)
catch err
    @info "Skipping the TangentMIQP Xpress tests: Xpress could not be loaded" exception = err
    nothing
end

const TANGENT_SOLVERS = Dict{String, Any}(
    "highs" => (
        make = HiGHS.Optimizer,
        gap = "mip_rel_gap",
        limits = ("time_limit" => 5.5,),
        silent = "output_flag" => false,
    ),
)
if XPRESS !== nothing
    TANGENT_SOLVERS["xpress"] = (
        make = XPRESS.Optimizer,
        gap = "MIPRELSTOP",
        limits = ("MAXTIME" => 5, "TIMELIMIT" => 5.5),
        silent = "OUTPUTLOG" => 0,
    )
end

"""Convex MIQP with optimum -4 at u = (1, 2) or (2, 1), w = 0; u integer (not binary) and b binary."""
function tangent_tiny_miqp!(m)
    @variable(m, 0 <= u[1:2] <= 3, Int)
    @variable(m, 0 <= w <= 10)
    @variable(m, b, Bin)
    @constraint(m, u[1] + u[2] + w >= 1)
    @constraint(m, u[1] <= 3b)
    @objective(m, Min, u[1]^2 + u[2]^2 - 3u[1] - 3u[2] + 0.1w + 0.5b)   # optimum -4 + 0.5 = -3.5
    return u, w, b
end

"""Unit commitment toy: 3 units with binaries, one quadratic cost; tangent error is nonzero off the tangent points."""
function tangent_toy_uc!(m)
    T, P = 6, [40.0, 25.0, 30.0]
    load = [50.0, 60.0, 80.0, 70.0, 55.0, 45.0]
    @variable(m, on[1:3, 1:T], Bin)
    @variable(m, 0 <= p[g = 1:3, 1:T] <= P[g])
    @constraint(m, [g = 1:3, t = 1:T], p[g, t] <= P[g] * on[g, t])
    @constraint(m, [g = 1:3, t = 1:T], p[g, t] >= 0.2P[g] * on[g, t])
    @constraint(m, [t = 1:T], sum(p[:, t]) == load[t])
    @objective(
        m,
        Min,
        sum(0.05 * p[1, t]^2 + 2p[2, t] + 1.5p[3, t] + 20on[1, t] + 30on[2, t] + 25on[3, t] for t in 1:T)
    )
    return on, p
end

for key in sort(collect(keys(TANGENT_SOLVERS)))
    s = TANGENT_SOLVERS[key]
    W = () -> TangentMIQP.Optimizer(s.make)
    @testset "TangentMIQP $key" begin
        @testset "pass-through LP and MILP" for integer in (false, true)
            obj = Dict{Symbol, Float64}()
            for (k, opt) in ((:plain, s.make), (:wrapped, W))
                m = Model(opt)
                set_silent(m)
                @variable(m, 0 <= x[1:3] <= 4, integer = integer)
                @constraint(m, 2x[1] + 3x[2] + x[3] >= 7.5)
                @objective(m, Min, 3x[1] + 4x[2] + 2x[3])
                n0 = length(TangentMIQP.LOG)
                optimize!(m)
                @test termination_status(m) == OPTIMAL
                @test length(TangentMIQP.LOG) == n0              # not a qualifying problem
                obj[k] = objective_value(m)
            end
            @test obj[:plain] ≈ obj[:wrapped]
        end
        @testset "solver name" begin
            m = Model(W)
            @test startswith(solver_name(m), "TangentMIQP(")
            # a solver without a profile would silently pass everything through
            @test TangentMIQP.profile(TangentMIQP.Optimizer(s.make)) !== nothing
        end
        @testset "convex MIQP ($limit)" for limit in s.limits
            m = Model(optimizer_with_attributes(W, s.gap => 1e-2, limit, first(s.silent) => last(s.silent)))
            u, w, b = tangent_tiny_miqp!(m)
            n0 = length(TangentMIQP.LOG)
            optimize!(m)
            @test length(TangentMIQP.LOG) == n0 + 1
            @test termination_status(m) == OPTIMAL
            @test primal_status(m) == FEASIBLE_POINT && result_count(m) >= 1
            @test objective_value(m) ≈ -3.5 atol = 1e-6
            @test value(objective_function(m)) ≈ objective_value(m) atol = 1e-6     # values consistent with objective
            @test objective_bound(m) <= -3.5 + 1e-9                                  # valid bound
            @test relative_gap(m) <= 1e-2 + 1e-9
            @test get_attribute(m, first(limit)) == last(limit)                     # the user's limit is restored
            set_upper_bound(w, 5)                                                    # model restored after a change
            optimize!(m)
            @test objective_value(m) ≈ -3.5 atol = 1e-6
            @test objective_function(m) isa QuadExpr && length(objective_function(m).terms) == 2
        end
        @testset "toy UC vs exact optimum" begin
            # reference: a tight gap; plain solver for Xpress, wrapper for HiGHS (it cannot solve MIQPs)
            ref = Model(key == "highs" ? W : s.make)
            set_silent(ref)
            set_attribute(ref, s.gap, 1e-9)
            tangent_toy_uc!(ref)
            optimize!(ref)
            best = key == "highs" ? objective_bound(ref) : objective_value(ref)    # a valid lower bound either way
            m = Model(optimizer_with_attributes(W, s.gap => 1e-2, first(s.silent) => last(s.silent)))
            on, p = tangent_toy_uc!(m)
            optimize!(m)
            @test primal_status(m) == FEASIBLE_POINT
            @test objective_bound(m) <= objective_value(ref) + 1e-6
            @test objective_value(m) >= best - 1e-6
            @test value(objective_function(m)) ≈ objective_value(m) rtol = 1e-9
            @test all(sum(value.(p[:, t])) ≈ [50.0, 60.0, 80.0, 70.0, 55.0, 45.0][t] for t in 1:6)
            if termination_status(m) == OPTIMAL
                @test relative_gap(m) <= 1e-2 + 1e-9
            end
            # PSI-like dual re-solve: fix the binaries, re-optimize (a QP without integers, passed through)
            vals = value.(on)
            n0 = length(TangentMIQP.LOG)
            for i in eachindex(on)
                unset_binary(on[i])
                fix(on[i], round(vals[i]); force = true)
            end
            optimize!(m)
            @test length(TangentMIQP.LOG) == n0
            @test termination_status(m) == OPTIMAL
            # plain Xpress also returns no duals for this fixed-binary re-solve; PSI's re-solve does
            key == "xpress" || @test has_duals(m)
        end
        @testset "non-qualifying quadratic (maximization of a concave objective)" begin
            m = Model(W)
            set_silent(m)
            @variable(m, 0 <= u <= 3, Int)
            @objective(m, Max, -u^2 + 3u)
            n0 = length(TangentMIQP.LOG)
            if key == "highs"
                ok = try
                    optimize!(m)
                    termination_status(m) != OPTIMAL
                catch
                    true
                end
                @test ok                                       # HiGHS cannot solve MIQPs; passed through unchanged
            else
                optimize!(m)
                @test objective_value(m) ≈ 2 atol = 1e-6
            end
            @test length(TangentMIQP.LOG) == n0
        end
    end
end
