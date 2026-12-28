# Tests for create_PSY_generator(::BatteryEMIS): BatteryTech holds MW / MWh, and
# PSY.EnergyReservoirStorage takes per-unit values on the device base_power.
# src: src/struct_creators/simulation_structs/siip_psy_device_creator.jl
# Regression: before ae14f00 the MW values were passed unscaled, so a new 200 MW
# LDES was modeled as 40 GW / 480 GWh in the GS_2026 ERCOT runs.
# Run from REPL after loading the package:
#   using EMISAgentSimulation
#   include("test/test_storage_device_creator.jl")

using Test
using PowerSystems
using EMISAgentSimulation
include(joinpath(@__DIR__, "helpers.jl"))

const _PSY_storage_test = PowerSystems

@testset "create_PSY_generator(BatteryEMIS): MW/MWh -> per-unit on base_power" begin
    sys = _PSY_storage_test.System(100.0)
    bus = _PSY_storage_test.ACBus(;
        number = 1,
        name = "bus1",   # _battery_tech() bus
        available = true,
        bustype = _PSY_storage_test.ACBusTypes.REF,
        angle = 0.0,
        magnitude = 1.0,
        voltage_limits = (min = 0.9, max = 1.1),
        base_voltage = 230.0,
    )
    _PSY_storage_test.add_component!(sys, bus)

    # _battery_tech(): 100 MW in/out, 200 MWh, rating 100, base_power 100
    p = BatteryEMIS{Option}("new_batt", _battery_tech(), 2020, 2021, 2040, 2045,
        Product[_cap()], _dummy_finance())
    d = create_PSY_generator(p, sys)
    _PSY_storage_test.add_component!(sys, d)

    _PSY_storage_test.set_units_base_system!(sys, _PSY_storage_test.UnitSystem.NATURAL_UNITS)
    @test _PSY_storage_test.get_rating(d) ≈ 100.0                          # MW (old code: 10,000)
    @test _PSY_storage_test.get_output_active_power_limits(d).max ≈ 100.0  # MW
    @test _PSY_storage_test.get_input_active_power_limits(d).max ≈ 100.0   # MW
    @test _PSY_storage_test.get_storage_capacity(d) ≈ 200.0                # MWh (old code: 20,000)

    _PSY_storage_test.set_units_base_system!(sys, _PSY_storage_test.UnitSystem.DEVICE_BASE)
    @test _PSY_storage_test.get_output_active_power_limits(d).max ≈ 1.0
    @test _PSY_storage_test.get_storage_capacity(d) ≈ 2.0                  # hours at rated power
end
