# Tests for the MRI capacity accreditation helpers.
# src: src/derating_factor_updates/derating_factor_calculator.jl
# Run from REPL after loading the package:
#   using EMISAgentSimulation
#   include("test/test_mri_accreditation.jl")
#
# MRI credit = (M_base - M_with_resource) / (M_base - M_with_perfect_capacity), where M is LOLE or EUE.
# Test sets, from the arithmetic up to the per-group calculation:
#   1. mri_capacity_credit: the ratio itself, including the undefined case.
#   2. add_perfect_capacity: how the perfect-capacity generator is inserted into a PRAS system.
#   3. reliability assessment with perfect capacity: more perfect MW lowers LOLE and EUE.
#   4. mri_group_credit: assessments combined into a credit for a perfect, zero and partial resource.
# Not covered: group_area_capacity (needs a PSY system) and calculate_derating_factors (needs a full simulation).

using Test
using PRAS
using EMISAgentSimulation

const _MRI = EMISAgentSimulation
const _TestData = PRAS.PRASCore.Systems.TestData

@testset "MRI accreditation" begin
    # Pure arithmetic: 0.6 left of 1.0 with a resource and 0.2 left with perfect capacity gives
    # (1.0 - 0.6) / (1.0 - 0.2) = 0.5; a resource equal to perfect capacity gives 1; one with no
    # effect gives 0; and when perfect capacity does not lower the metric the ratio is undefined.
    @testset "mri_capacity_credit" begin
        @test _MRI.mri_capacity_credit(1.0, 0.6, 0.2) ≈ 0.5
        @test _MRI.mri_capacity_credit(1.0, 1.0, 0.5) == 0.0
        @test _MRI.mri_capacity_credit(1.0, 0.2, 0.2) ≈ 1.0
        # Perfect capacity that does not reduce risk leaves the ratio undefined.
        @test isnothing(_MRI.mri_capacity_credit(1.0, 0.5, 1.0))
        @test isnothing(_MRI.mri_capacity_credit(0.0, 0.0, 0.0))
    end

    # Uses the two-region PRAS test system. Checks that the perfect generator is added to the
    # requested region only, with the right name, capacity, zero outage rate and immediate
    # recovery; that existing generators keep their data and region; that zero MW adds nothing;
    # that the input system is not mutated; and that an unknown region name raises an error.
    @testset "add_perfect_capacity" begin
        sys = _TestData.test1
        n_gens = length(sys.generators)
        region_b = sys.regions.names[2]

        aug = _MRI.add_perfect_capacity(sys, Dict(region_b => 12.0))
        @test length(aug.generators) == n_gens + 1
        @test length(aug.region_gen_idxs[1]) == length(sys.region_gen_idxs[1])
        @test length(aug.region_gen_idxs[2]) == length(sys.region_gen_idxs[2]) + 1

        idx = last(aug.region_gen_idxs[2])
        @test aug.generators.names[idx] == "MRI_perfect_$(region_b)"
        @test aug.generators.categories[idx] == _MRI.MRI_PERFECT_CATEGORY
        @test all(aug.generators.capacity[idx, :] .== 12)
        @test all(aug.generators.λ[idx, :] .== 0.0)
        @test all(aug.generators.μ[idx, :] .== 1.0)

        # Existing generators keep their data and region assignment.
        for r in 1:2
            for (old_i, new_i) in zip(sys.region_gen_idxs[r], aug.region_gen_idxs[r])
                @test sys.generators.names[old_i] == aug.generators.names[new_i]
                @test sys.generators.capacity[old_i, :] == aug.generators.capacity[new_i, :]
            end
        end

        # Zero capacity adds nothing; the input system is not modified.
        same = _MRI.add_perfect_capacity(sys, Dict(region_b => 0.0))
        @test length(same.generators) == n_gens
        @test length(sys.generators) == n_gens

        @test_throws ErrorException _MRI.add_perfect_capacity(sys, Dict("nope" => 5.0))
    end

    # Runs real PRAS assessments on the single-region test system for both LOLE and EUE.
    # Checks the metric falls as perfect MW increases (0 > 10 > 100 MW) and reaches exactly zero
    # once the added capacity covers every shortage.
    @testset "reliability assessment with perfect capacity" begin
        sys = _TestData.singlenode_a
        region = only(sys.regions.names)

        for ra_metric in (PRAS.LOLE, PRAS.EUE)
            base = _MRI.assess_reliability_metric(sys, ra_metric)
            some = _MRI.assess_reliability_metric(
                _MRI.add_perfect_capacity(sys, Dict(region => 10.0)),
                ra_metric,
            )
            lots = _MRI.assess_reliability_metric(
                _MRI.add_perfect_capacity(sys, Dict(region => 100.0)),
                ra_metric,
            )
            @test val(base) > val(some) > val(lots)
            @test val(lots) == 0.0
        end
    end

    # Combines assessments into a group credit for LOLE and EUE. A resource equal to the 10 MW
    # perfect case earns 1.0; a resource that changes nothing earns 0.0; a resource equal to
    # 5 MW of perfect capacity earns a credit strictly between 0 and 1. A group with no nameplate
    # capacity returns nothing, so the caller keeps the previous derating factor.
    @testset "mri_group_credit" begin
        sys = _TestData.singlenode_a
        region = only(sys.regions.names)
        area_mw = Dict(region => 10.0)

        for ra_metric in (PRAS.LOLE, PRAS.EUE)
            base = _MRI.assess_reliability_metric(sys, ra_metric)
            perfect = _MRI.assess_reliability_metric(
                _MRI.add_perfect_capacity(sys, area_mw),
                ra_metric,
            )
            half = _MRI.assess_reliability_metric(
                _MRI.add_perfect_capacity(sys, Dict(region => 5.0)),
                ra_metric,
            )

            # A resource identical to perfect capacity earns the full nameplate.
            @test _MRI.mri_group_credit(base, perfect, sys, area_mw, ra_metric, "perfect") ≈ 1.0
            # A resource that changes nothing earns no credit.
            @test _MRI.mri_group_credit(base, base, sys, area_mw, ra_metric, "none") ≈ 0.0
            # A partial resource lies strictly in between.
            credit = _MRI.mri_group_credit(base, half, sys, area_mw, ra_metric, "half")
            @test 0.0 < credit < 1.0
        end

        # No nameplate capacity: undefined, caller keeps the previous factor.
        base = _MRI.assess_reliability_metric(sys, PRAS.LOLE)
        @test isnothing(
            _MRI.mri_group_credit(base, base, sys, Dict(region => 0.0), PRAS.LOLE, "empty"),
        )
    end
end
