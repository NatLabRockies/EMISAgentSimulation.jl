# MRI capacity accreditation: implementation plan and expert discussion

## Purpose and decisions needed

ELCC accreditation is a performance bottleneck because each resource-group calculation runs several PRAS reliability simulations during its search. MRI replaces the search with a calculation performed in EMIS from a small, fixed number of PRAS assessments.

**The method:** measure the reliability metric for a **base case**, add the resource and measure it again, then compare that reduction with the reduction from adding the **same nameplate MW of perfect capacity** (available in every hour). The credit is the ratio of the two reductions. The metric is the one chosen in the `accreditation_metric` case setting (`LOLE` or `EUE`); no default is changed. The shipped project template [scripts/template/simulation_settings.csv](../scripts/template/simulation_settings.csv) already uses `EUE`.

**Status on branch `pg/mri_capacity_accreditation`:** setting `accreditation_methodology` to `MRI` now computes the group derating factors this way (section 4 shows what is done). It is opt-in; ELCC, EFC and TopNetLoad are unchanged. The formula, the call count and the open points below still need expert confirmation, and the method has not been compared with ELCC on a real case.

The main decisions for the meeting are:

1. Is a separate perfect-capacity assessment per group acceptable, or does the expert have a way to avoid it?
2. Is it acceptable to use the same addition sizes as the current ELCC path?
3. How should noisy or ill-defined ratios be handled? (The code currently skips them, or clamps to 0-100%.)
4. How should batteries and transmission limits be treated?
5. Must EMIS still adjust the starting system to its existing adequacy targets?

## 1. What MRI means in simple terms

MRI asks: **“How much of the shortage-risk reduction that perfect capacity would give do we actually get from this resource?”**

The steps are:

1. Measure the metric $M$ (LOLE or EUE) for the **base case**.
2. Add the resource (with its real availability and outages) and measure $M$ again.
3. Add the same nameplate MW as perfect capacity instead (a generator that never fails, in the same area) and measure $M$ again.
4. Take the ratio:

$$
\text{Credit fraction} =
\frac{M_{\text{base}} - M_{\text{with resource}}}
     {M_{\text{base}} - M_{\text{with perfect capacity}}},
\qquad
\text{Credit (MW)} = \text{Credit fraction} \times \text{nameplate MW}.
$$

The ratio is unitless, so the units and any annualizing of $M$ do not change it.

**Example (made-up numbers, LOLE).** Base LOLE is 0.50 hours/year. Adding 100 MW of solar lowers it to 0.38; adding 100 MW of perfect capacity lowers it to 0.10. The solar reduction is 0.12 and the perfect reduction is 0.40, so the fraction is $0.12 / 0.40 = 0.30$: a credit of **30 MW**, or 30%.

The quantity measured is a **finite** difference at the chosen size, not an infinitely small change. That choice of size matters; see the caveats in section 3.

### How this differs from ELCC

| Question | ELCC | MRI-based accreditation |
|---|---|---|
| What does it ask? | How much extra demand can be served after adding the resource, at the original risk? | How much of perfect capacity's risk reduction does the resource deliver? |
| What does it calculate? | The extra demand that returns risk to the base level. | A ratio of two risk reductions at one chosen size. |
| How is the answer found? | PRAS repeatedly tests extra demand during bisection. | PRAS assesses a few fixed systems; EMIS does the arithmetic. |
| Is it necessarily the same answer? | No. | It can differ, especially for large additions, storage, or changing shortage patterns. |

This is not the same as the LOLP-weighted output average in [the earlier ELCC and LOLP explanation](ELCC_bisection_gradient_and_LOLP.md): this method re-simulates the system with the resource, so dispatch, storage and transmission are handled by PRAS.

The metric choice matters. LOLE counts hours with any shortage, regardless of depth, so a resource only removes a shortage hour if it covers the whole missing amount; LOLE-based credits are lower and noisier than EUE-based ones for resources that cover part of a large shortage. EUE rewards any usable output during a shortage. The two settings can give different credits for the same resource.

## 2. What the current code does

For each scenario and derating update, EMIS:

1. Creates a capacity-market system and, when adequacy targets are set, adds or removes generators while repeatedly checking risk.
2. Builds the adjusted PRAS system.
3. Runs separate group calculations for existing renewables by type and zone, existing batteries by duration, and—when `marginal_cc` is on—new options and new battery durations.
4. Divides each group's credited MW by its stated capacity and writes a common group factor to `derating_dict.csv`. Per-type scalars are applied later.

With ELCC, one group call internally makes **three initial reliability assessments plus one for each midpoint tried**, and reassesses the starting system in every call. Existing groups always use ELCC; new options use the selected ELCC or EFC method.

With `accreditation_methodology = MRI`, the same four group sites call the MRI helpers instead. Methodology is routed in [`update_simulation_derating_data!`](../src/derating_factor_updates/derating_factor_calculator.jl#L1228) (TopNetLoad is handled separately; everything else goes to [`calculate_derating_factors`](../src/derating_factor_updates/derating_factor_calculator.jl#L641)). Metric and methodology come from the case settings through [`parallelize_update_derating_data`](../src/utils/parallel_utils.jl#L235). The parameter defaults of `update_simulation_derating_data!` (`ELCC`, `LOLE`) are unchanged.

Other code that matters here: [base-system adjustment](../src/resource_adequacy/ra_utils.jl#L505-L687) and [the reliability wrapper](../src/resource_adequacy/ra_utils.jl#L50-L110), which returns `LOLE` and `NEUE` keys, not `EUE`; MRI therefore assesses the PRAS system directly.

**MRI does not remove base-system preparation.** It also does not remove copying systems, converting them to PRAS, or other RA assessments in the investment simulation.

## 3. The selected method in the EMIS group structure

EMIS accredits **groups** (existing renewables by type and zone, existing batteries by duration, new options, new batteries). The method maps onto them as follows. The adjusted base system already contains the existing fleet; call it the **full system**.

| Group | Base case | With resource | With perfect capacity |
|---|---|---|---|
| New option or new battery group | Full system (shared) | Full system + group | Full system + perfect capacity of the group's nameplate |
| Existing group | Full system minus the group | Full system (shared) | Full system minus the group + perfect capacity of the group's nameplate |

Only the system-wide metric from `PRAS.Shortfall` is needed (`PRAS.LOLE` or `PRAS.EUE`, per `accreditation_metric`), not sample-level output.

**Where the perfect capacity goes.** It is added in the PRAS region (PSY area) of the group's projects, found from each project's bus, in proportion to nameplate MW per area ([`group_area_capacity`](../src/derating_factor_updates/derating_factor_calculator.jl#L558)). Projects whose bus cannot be matched to an area are spread by regional load share, with a warning. This differs from ELCC, which spreads extra demand by regional load share.

### How many PRAS calls?

Per group, two assessments are specific to that group (the resource case and the perfect case for new options; the group-removed case and the perfect case for existing groups). One assessment of the full system is shared by all groups. So the number is **not two in total**; it is:

$$
\text{MRI assessments} = 1 + 2G,
$$

where $G$ is the number of groups. The implementation assesses the shared full system once (cached in `calculate_derating_factors`), and each group adds its own resource-or-removed-group case and perfect-capacity case. The current ELCC path needs $\sum_{g=1}^{G}(3+b_g)$ assessments, where $b_g$ is the number of midpoint trials for group $g$. If, for example, each group needs 7 midpoints, ELCC needs $10G$ against $2G + 1$, roughly five times fewer. This is an illustration, not a measurement.

To reach two calls *in total*, the perfect-capacity reference would have to be obtained without its own simulation, or reused across groups. Reuse is only valid for identical size and location, so groups with the same nameplate MW and area could share one; the code does not do this yet. The expert should say whether the perfect reference is intended to be a separate run.

Base-system preparation, copying and PRAS conversion costs are unchanged. Every assessment still runs the full sample count, so benchmark wall time and memory as well as call counts.

### Size of each addition: same as the current ELCC path

Use the same nameplate that the ELCC calls use today, so MRI and ELCC credits can be compared like for like. The resource and the perfect capacity are both added at this size ([derating calculator](../src/derating_factor_updates/derating_factor_calculator.jl#L641)):

| Group | Addition (current ELCC) |
|---|---|
| New renewable option (type and zone) | Four copies of the first matching option, i.e. 4 x its max capacity (`build_size = 4`, one per investor) |
| Existing renewable group (type and zone) | The whole group, i.e. the sum of its max capacities |
| Existing battery group (duration) | The whole group, i.e. the sum of its max capacities |
| New battery group (duration) | All option batteries of that duration |

In the ELCC calls, this nameplate is passed to PRAS as the upper limit of the extra demand searched. For MRI it is the size of the addition itself.

**Fixed ELCC bug (new batteries with more than one duration).** In the new-battery loop, `max_cap` used to be initialised outside the duration loop and kept growing, but each augmented system is built from the base system plus only the current duration's batteries. The ELCC result was then divided by the running total instead of the current duration's nameplate, so every duration after the first got a factor that was too low. Example with made-up numbers: option batteries of 100 MW at 2 hours and 100 MW at 4 hours. If 2 hours was processed first, `max_cap` = 100 and a 60 MW ELCC gave 0.60, which is correct. For 4 hours, `max_cap` = 200 while only 100 MW was added; an 80 MW ELCC gave 80/200 = 0.40 instead of 0.80. Which duration was processed first depended on `Dict` iteration order. `max_cap` is now reset for each duration, so ELCC and EFC results for cases with two or more option-battery durations change (later durations rise). MRI already used only the current duration's batteries.

### Caveats to test

- **Size of the addition drives the answer; large additions bias credits upward.** The denominator does grow with size, but less than in proportion, because LOLE cannot fall below zero: each extra MW of perfect capacity removes fewer remaining shortage hours. Write $R(x)$ for the reduction in the metric from $x$ MW of perfect capacity, and $N$ for the nameplate. A resource whose real effect equals $c$ MW of perfect capacity (its equivalent firm capacity) gets a ratio of $R(c)/R(N)$. Because $R$ is concave with $R(0)=0$, this is at least $c/N$. Example with made-up numbers: if 30 MW of perfect capacity cuts LOLE by 0.70 and 100 MW cuts it by 0.90, a resource equivalent to 30 MW gets $0.70/0.90 \approx 78\%$, not 30%. The effect is largest when the perfect addition removes most shortages. This applies to equivalent firm capacity; ELCC is defined with added demand and is similar but not identical. Compare against ELCC at the ELCC sizes first; if the gap is large, test smaller additions, which reduce the bias but make both reductions noisier.
- **The base metric may be tiny.** If the base is adjusted to a target such as 0.1 hours/year of LOLE, both reductions are small differences between noisy estimates.
- **Uncertainty.** PRAS reports a standard error for each estimate. The code warns when the perfect-capacity reduction is within 2 combined standard errors (independence assumed, which overstates uncertainty if the runs are positively correlated). A common seed alone does not prove paired samples.
- **Ill-defined cases (current behaviour).** If perfect capacity does not reduce the metric, the credit is not computed and the previous derating factor is kept, with a warning. A ratio below 0 or above 1 (from noise) is clamped to 0-1, with a warning. The expert should confirm these choices.
- **Perfect reference for batteries.** Perfect capacity has unlimited energy; a battery does not. Confirm that the reference is a firm generator of the same power rating.
- **Location.** The perfect capacity is placed in the same area as the resource so transmission limits apply equally (see section 3).

## 4. Developer implementation plan

| Phase | Status |
|---|---|
| 1. Agree on the calculation and record the ELCC baseline | Open: needs the expert and a real case |
| 2. PRAS-to-EMIS data contract | Done |
| 3. MRI calculation and `MRI` methodology option | Done (opt-in) |
| 4. Base-system bottleneck | Open: separate workstream |
| 5. Validation and rollout | Partly done: unit tests only |

### Phase 1 — Agree on the calculation and record the baseline

- Obtain an expert-approved formula, a small numerical example with expected answers, the exact PRAS call list, the addition size, and assumptions for renewables, outages, storage, and transmission.
- Define whether results represent individual resources or groups; additions or removals; annual or seasonal credits; and what reference system is used.
- Instrument the existing path: count underlying reliability assessments separately from outer ELCC calls. Measure base preparation, conversion/copying, PRAS execution, EMIS calculations, data transfer, and writing results.
- Record the exact system, scenario, study period, sample count, seed, and package versions. The current settings use [1,000 samples and seed 42](../src/definitions.jl#L26-L29).

**Deliverable:** approved MRI specification and reproducible ELCC performance/accuracy baseline. Do not implement an arbitrary interpretation of MRI just to meet a two-call target.

### Phase 2 — Establish the PRAS-to-EMIS data contract (done)

Implemented in [derating_factor_calculator.jl](../src/derating_factor_updates/derating_factor_calculator.jl):

- [`assess_reliability_metric`](../src/derating_factor_updates/derating_factor_calculator.jl#L454) runs `PRAS.assess` with `PRAS.SequentialMonteCarlo` (the existing sample count and seed) and `PRAS.Shortfall`, and returns `PRAS.LOLE` or `PRAS.EUE` with its standard error. It assesses a `PRAS.SystemModel` directly, so it does not go through `calculate_RA_metrics`.
- [`add_perfect_capacity`](../src/derating_factor_updates/derating_factor_calculator.jl#L473) returns a copy of a PRAS system with a zero-outage, always-available generator added to the requested regions. It works on the PRAS model, not the PSY system, so no PSY copy or conversion is needed for the perfect case.
- The existing `build_augmented_pras_system` and `build_pruned_pras_system` build the resource and group-removed cases.
- Full sample arrays (`ShortfallSamples`) are not used.

Still to check: how PRAS ties random draws to assets after a system is modified. Until verified, runs are treated as independent.

### Phase 3 — Implement the MRI calculations inside EMIS (done)

- Pure ratio: [`mri_capacity_credit`](../src/derating_factor_updates/derating_factor_calculator.jl#L587). Group wrapper with logging, noise warning, clamping and undefined handling: [`mri_group_credit`](../src/derating_factor_updates/derating_factor_calculator.jl#L599).
- `accreditation_methodology = MRI` is accepted by `calculate_derating_factors`; the four group sites choose between `pras_group_credit` (the previous code, moved into a function) and `mri_group_credit`. When the credit is undefined, the column keeps its previous value.
- The metric is whatever `accreditation_metric` is set to (`LOLE` or `EUE`). No defaults were changed. Setting names and descriptions were updated in the case docs and both settings templates.
- Group outputs and the downstream `update_derating_factor!` path are unchanged: same `derating_dict.csv` columns, and per-type scalars are still applied once, later.
- Tests: [test_mri_accreditation.jl](../test/test_mri_accreditation.jl) covers the ratio, the perfect-capacity helper on a two-region system, LOLE and EUE assessments, and group credits for a perfect, zero and partial resource. They are listed in `runtests.jl`.

Not done: caching identical perfect-capacity runs across groups; per-resource (rather than group) credits; seasonal credits (the seasonal PRAS accreditation path is deferred in Issue_22.md).

### Phase 4 — Address the remaining base-system bottleneck separately

First retain the current target-adjustment policy so an accreditation-method change can be tested fairly. Then consider a separate, expert-approved improvement:

- Reuse the final base-system assessment as an MRI input **only if** the system, period, sample settings, and requested outputs match exactly. The current `create_base_system` returns the system, not its final results; it could return a structured preparation result with metrics, provenance, and assessment counts.
- Warm-start from a previous adjustment only when it remains appropriate for the new fleet and study year. Recheck risk; do not reuse a stale credit or shortage pattern.
- Predict the next capacity adjustment from observed risk changes, limit the step, and verify with PRAS. Any change to added generator location, target policy, or use of demand adjustments needs expert approval because it can change MRI values.
- Add iteration limits, target tolerances accounting for uncertainty, and a clear failure path when removable generators run out. The current removal loop can keep looping without new assessments if that list becomes empty before the stopping condition is met.
- Resolve the intended stopping policy after a removal crosses a target: the current function returns the modified system rather than restoring the removed generator. Confirm whether that is acceptable before using it as the MRI reference.

**Deliverable:** separately benchmarked preparation optimization, with proof that it meets the agreed RA policy. Do not describe the overall update as “only two calls” while these checks remain.

### Phase 5 — Validation and rollout

Done: unit tests for the ratio, perfect-capacity placement, and credits on small PRAS systems (see Phase 3). Not done: everything that needs a real case.

- Run both metrics (`LOLE`, `EUE`) on a real project and check the logged base, resource and perfect-capacity values for sensible ordering.
- Test no-shortage cases, near-zero denominators, noisy estimates, period boundaries, units, and reproducibility. Add counters to verify the $1 + 2G$ assessment count.
- Compare MRI with well-converged ELCC for several addition sizes and for large existing groups, using several seeds and enough samples to distinguish differences. Use this to choose the addition size, and report differences rather than treating all MRI–ELCC disagreement as a bug.
- Test battery charging limits and energy exhaustion, transmission congestion, resource correlations, and any approved seasonal treatment.
- Compare investment and capacity-market outcomes, not just factor errors. Small factor changes can change build or retirement decisions.
- Benchmark end-to-end runtime and peak memory, including base preparation. Keep MRI opt-in until expert-approved accuracy, robustness, and speed criteria are met.

## 5. Questions for the RA expert

### Highest priority: establish what is being implemented

1. **Is the formula right?** Credit = (M_base − M_with resource) / (M_base − M_with perfect capacity of the same nameplate), where M is LOLE or EUE as selected. Is there a reference or accepted name for it?
2. **Does the perfect-capacity case need its own PRAS run per group?** The expert mentioned two calls; this method needs $1 + 2G$. Is there a way to get the perfect-capacity reduction without a run, or one shared reference that is valid across groups?
3. **Which metric should be used, and should results be compared across both?** The user selects LOLE or EUE. LOLE ignores the depth of shortages. What should we do when the two give very different credits?
4. **Which system is the base case?** Must it be the target-adjusted system, or can it be the actual forecast system? How sensitive are credits to this choice?
5. **What is the perfect capacity?** A firm generator with no outages at the same bus/area? For storage, is it a firm generator of the same MW rating?

### Size, dispatch, and scope

6. **Is it acceptable to keep the current ELCC addition sizes?** (Four copies of a new option, whole existing groups, all option batteries of a duration.) Or does the expert want smaller additions, such as a share of peak load, to be closer to a marginal result?
7. For existing groups, is removing the whole group, then comparing with the full system, the intended base case? How should this differ from the current average-group ELCC?
8. For batteries, should the addition keep the group's duration (power and energy scale together), as in the current ELCC path?
9. Is a separate credit needed per individual resource, or is group-level, as today, acceptable?
10. How should transmission constraints be handled? Is it acceptable to place the perfect capacity at the same bus/area as the resource, and does one zone's result transfer to another?
11. Must credits for groups sum to a portfolio total? If not, is it acceptable that credits depend on the order and set of resources already in the system?
12. The code clamps credits to 0-100% and keeps the previous factor when the ratio is undefined. Is that acceptable, or should credits above 100% be allowed?

### Reliability, validation, and preparation

13. What should EMIS do with zero observed shortages or a perfect-capacity reduction that is not clearly positive? Should it increase samples, flag failure, or fall back to another method (today: keep the previous factor)—and does that count against the assessment budget?
14. What uncertainty estimate and sample size are appropriate? Is verified sample pairing necessary, and how much MRI–ELCC difference is acceptable for each resource class?
15. Is the existing base-adjustment policy scientifically necessary for MRI? Can we warm-start, use a different adjustment resource, or avoid adjustment altogether without changing the intended accreditation meaning?
16. What are acceptable target tolerances and stopping rules, especially with multiple RA targets or after removing a generator crosses a target?
17. Are annual credits the first scope, or must this support seasons immediately? How should battery chronology across seasonal boundaries and weather years be handled?
18. What worked cases and expected results can the expert supply to approve the implementation? What end-to-end speedup and decision-level accuracy would justify replacing ELCC in production?

## Source and status notes

This brief uses current EMIS source and installed PRAS implementations as engineering references. It does **not** assert that PRAS implements MRI or that the method has been validated against ELCC on a real case.

- Current package versions: [PRAS manifest entries](../Manifest.toml#L1106-L1122): PRAS 0.8.0, PRASCapacityCredits 0.8.0, PRASCore 0.8.1.
- Installed source inspected: PRASCapacityCredits `ELCC` implementation and PRASCore `Shortfall`, `ShortfallSamples`, and available result specifications.
- Current integration and factors: [derating calculator](../src/derating_factor_updates/derating_factor_calculator.jl), [case settings](../src/structs/CaseDefinition.jl), and [base-system/reliability utilities](../src/resource_adequacy/ra_utils.jl).
- Additional RA work and per-scenario updates: [investment simulation](../src/investment_simulation.jl#L381-L475).

**Suggested meeting outcome:** approve the formula and the $1 + 2G$ call scope first, then agree on the addition size, an initial resource scope, and acceptance tests. Treat base-system acceleration as a separate workstream with its own RA-policy decisions.