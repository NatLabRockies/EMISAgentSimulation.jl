# Plot EMIS run time and memory allocation by category, parsed from a run's log.
#
# Standalone script: it is NOT included in the EMISAgentSimulation module, and
# CairoMakie is not a package dependency. Run it from any Julia environment
# that has CairoMakie installed.
#
# EMIS prints the EMIS_TIMER table (TimerOutputs) to stderr after every iteration
# year (investment_simulation.jl). This script reads the LAST table in the log,
# which holds the cumulative totals for the run.
#
# Usage:
#   julia --project=<env with CairoMakie> src/utils/plot_runtime_breakdown.jl \
#       <run log | job_stdio dir> [output_dir] [--system NAME]
#
# Example:
#   julia --project=<env> src/utils/plot_runtime_breakdown.jl \
#       <run_dir>/job_stdio/job_wf1319_j1884287_r1_a1.e <run_dir> --system ERCOT
#
# If a directory is given, the most recently modified *.log/.out/.err/.e/.o file
# in it that contains a timer table is used. Output defaults to the log's folder
# and is written as <log name>_runtime_breakdown.{png,pdf,svg}.
# --system sets the name in the title, e.g. "EMIS run breakdown, ERCOT, 15 years".
#
# Categories are assigned from the EMIS_TIMER section names set by @timeit in
# investment_simulation.jl and agent_simulation_creator.jl. When a new timer
# section is added there, add it to CATEGORY_RULES below; until then it is
# counted under RESULTS and a warning is printed.
using CairoMakie
using Printf

# ── Category rules ─────────────────────────────────────────────────────────────
# Top-level timer sections are mapped to categories by the first matching rule.
# Code outside any timer, and sections that match no rule (with a warning),
# are counted under RESULTS.
const RESULTS = "Results processing & reading/writing"
const CATEGORY_RULES = [
    "EMIS setup" => [r"^setup/"],
    "PCM" => [r"^realized_marketdata$"],
    "RA" => [r"^update_delta_irm$", r"^ra_metrics$", r"^update_derating$"],
    "CEM" => [r"^investor_predictions$"],
    RESULTS => [r"^investor_iteration$", r"^save_year_data$", r"^reserve_ts_scaling$"],
]

# ── Parsing ────────────────────────────────────────────────────────────────────
const TIME_UNITS = Dict("ns" => 1e-9, "μs" => 1e-6, "us" => 1e-6, "ms" => 1e-3,
    "s" => 1.0, "min" => 60.0, "m" => 60.0, "h" => 3600.0, "d" => 86400.0)
const MEM_UNITS = Dict("B" => 1.0, "KiB" => 2.0^10, "MiB" => 2.0^20,
    "GiB" => 2.0^30, "TiB" => 2.0^40, "PiB" => 2.0^50)

# Row: indent, name, ncalls, time value+unit, %tot, avg, alloc value+unit, %tot, avg
const ROW_RE =
    r"^( *)(\S.*?)\s+(\d+)\s+([\d.]+)([A-Za-zμ]+)\s+[\d.]+%\s+\S+\s+([\d.]+)([A-Za-z]+)\s+[\d.]+%\s+\S+\s*$"
# "Tot / % measured:   2471s /  96.9%   382GiB /  96.5%"
const TOTAL_RE =
    r"Tot / % measured:\s+([\d.]+)([A-Za-zμ]+)\s*/\s*([\d.]+)%\s+([\d.]+)([A-Za-z]+)\s*/\s*([\d.]+)%"

struct TimerRow
    name::String
    depth::Int          # 0 = top level, 1 = nested once, ...
    ncalls::Int
    seconds::Float64
    bytes::Float64
end

struct TimerTable
    rows::Vector{TimerRow}
    total_seconds::Float64   # wall time since reset_timer!, including untimed code
    total_bytes::Float64
end

"""
Line ranges of every EMIS timer table in the log, from the totals line to the closing rule.
PowerSimulations prints its own boxed timer tables (lines prefixed with '│'); those are skipped.
"""
function table_spans(lines)
    is_header(l) = startswith(l, "Section") && occursin("ncalls", l)
    spans = UnitRange{Int}[]
    i = 1
    while i <= length(lines)
        if occursin("Tot / % measured", lines[i]) && !startswith(lstrip(lines[i]), "│")
            # the EMIS header sits two lines below its totals line
            hdr = findnext(is_header, lines, i)
            if hdr === nothing || hdr - i > 4
                i += 1
                continue
            end
            # the header is followed by a rule; the rows end at the next rule
            close = findnext(l -> startswith(strip(l), "─"), lines, hdr + 2)
            close === nothing && break
            push!(spans, i:close)
            i = close + 1
        else
            i += 1
        end
    end
    return spans
end

function parse_table(lines)
    m = match(TOTAL_RE, lines[1])
    m === nothing && error("Could not parse the 'Tot / % measured' line:\n$(lines[1])")
    total_s = parse(Float64, m[1]) * TIME_UNITS[m[2]]
    total_b = parse(Float64, m[4]) * MEM_UNITS[m[5]]

    rows = TimerRow[]
    for l in lines
        r = match(ROW_RE, l)
        # skips headers, rules and worker output interleaved with the table
        r === nothing && continue
        (haskey(TIME_UNITS, r[5]) && haskey(MEM_UNITS, r[7])) || continue
        push!(
            rows,
            TimerRow(
                String(strip(r[2])),
                length(r[1]) ÷ 2,
                parse(Int, r[3]),
                parse(Float64, r[4]) * TIME_UNITS[r[5]],
                parse(Float64, r[6]) * MEM_UNITS[r[7]],
            ),
        )
    end
    isempty(rows) && error("Found a timer table but parsed no rows from it")
    return TimerTable(rows, total_s, total_b)
end

has_timer_table(path) =
    try
        any(l -> occursin("Tot / % measured", l), eachline(path))
    catch
        false
    end

function resolve_log(path)
    isfile(path) && return path
    isdir(path) || error("No such file or directory: $path")
    candidates = filter(readdir(path; join = true)) do f
        isfile(f) && any(endswith(f, ext) for ext in (".log", ".out", ".err", ".e", ".o"))
    end
    sort!(candidates; by = mtime, rev = true)
    idx = findfirst(has_timer_table, candidates)
    idx === nothing && error("No log with an EMIS timer table found in $path")
    return candidates[idx]
end

function read_last_table(log_path)
    lines = readlines(log_path)
    spans = table_spans(lines)
    isempty(spans) && error("No EMIS timer table found in $log_path")
    return parse_table(lines[last(spans)]), length(spans)
end

# ── Categorize ─────────────────────────────────────────────────────────────────
function categorize(name)
    for (cat, patterns) in CATEGORY_RULES
        any(p -> occursin(p, name), patterns) && return cat, true
    end
    return RESULTS, false
end

"""Sum top-level rows by category; time/memory outside any timer goes to RESULTS."""
function summarize(t::TimerTable)
    cats = first.(CATEGORY_RULES)
    sec = Dict(c => 0.0 for c in cats)
    mem = Dict(c => 0.0 for c in cats)
    unmapped = String[]
    for row in t.rows
        row.depth == 0 || continue
        cat, matched = categorize(row.name)
        matched || push!(unmapped, row.name)
        sec[cat] += row.seconds
        mem[cat] += row.bytes
    end
    # Code outside any top-level timer: the gap between the measured total and the sum
    sec[RESULTS] += max(0.0, t.total_seconds - sum(values(sec)))
    mem[RESULTS] += max(0.0, t.total_bytes - sum(values(mem)))
    return (;
        cats,
        seconds = [sec[c] for c in cats],
        bytes = [mem[c] for c in cats],
        unmapped,
    )
end

# ── Formatting helpers ─────────────────────────────────────────────────────────
function fmt_time(s)
    s >= 3600 && return @sprintf("%.1f h", s / 3600)
    s >= 60 && return @sprintf("%.1f min", s / 60)
    return @sprintf("%.1f s", s)
end
function fmt_mem(b)
    for (u, f) in (("TiB", 2.0^40), ("GiB", 2.0^30), ("MiB", 2.0^20))
        b >= f && return @sprintf("%.1f %s", b / f, u)
    end
    return @sprintf("%.0f B", b)
end
fmt_pct(p) = @sprintf("%.1f%%", p)
# Bar-label percentage: whole numbers, with "<1%" so small non-zero shares don't read as 0%
bar_pct(p) = p > 0 && p < 0.5 ? "<1%" : @sprintf("%.0f%%", p)

# One unit per run for the bar labels, chosen from the run total
time_unit(total_s) = total_s >= 3600 ? ("hours", 3600.0) : ("minutes", 60.0)
mem_unit(total_b) = total_b >= 2.0^40 ? ("TiB", 2.0^40) : ("GiB", 2.0^30)

# ── Plot ───────────────────────────────────────────────────────────────────────
# Reference categorical slots 1 (blue) and 2 (orange)
const C_TIME = colorant"#2a78d6"
const C_MEM = colorant"#eb6834"
const INK, INK_MUTED, GRID = colorant"#0b0b0b", colorant"#52514e", colorant"#e4e3df"

function plot_breakdown(s, t::TimerTable, title, run_label)
    set_theme!(Theme(; fontsize = 15, font = "DejaVu Sans"))
    # axis labels: wrap the long Results category onto two lines
    labels = [c == RESULTS ? "Results processing &\nreading/writing" : c for c in s.cats]
    n = length(labels)
    time_pct = 100 .* s.seconds ./ t.total_seconds
    mem_pct = 100 .* s.bytes ./ t.total_bytes
    tu, tf = time_unit(t.total_seconds)
    mu, mf = mem_unit(t.total_bytes)
    time_txt = [
        @sprintf("%.1f %s (%s)", v / tf, tu, bar_pct(p)) for
        (v, p) in zip(s.seconds, time_pct)
    ]
    mem_txt = [
        @sprintf("%.1f %s (%s)", v / mf, mu, bar_pct(p)) for
        (v, p) in zip(s.bytes, mem_pct)
    ]

    fig = Figure(; size = (1400, 170 + 95n), backgroundcolor = :white)
    Label(fig[0, 1], title; fontsize = 20, font = :bold, color = INK,
        halign = :left, tellwidth = false)

    centers = Float64.(n:-1:1)   # first category at the top
    off, w = 0.21, 0.4
    ax = Axis(fig[1, 1];
        yticks = (centers, labels), yticksvisible = false, yticklabelcolor = INK,
        xticks = 0:20:100, xtickformat = xs -> ["$(round(Int, x))%" for x in xs],
        xgridcolor = GRID, ygridvisible = false,
        leftspinevisible = false, rightspinevisible = false, topspinevisible = false,
        bottomspinecolor = GRID, xtickcolor = GRID, xticklabelcolor = INK_MUTED,
        xlabel = "Share of run total", xlabelcolor = INK_MUTED)

    barplot!(ax, centers .+ off, time_pct; direction = :x, width = w, color = C_TIME)
    barplot!(ax, centers .- off, mem_pct; direction = :x, width = w, color = C_MEM)

    for i in 1:n
        text!(ax, time_pct[i] + 0.8, centers[i] + off; text = time_txt[i],
            align = (:left, :center), color = INK, fontsize = 14)
        text!(ax, mem_pct[i] + 0.8, centers[i] - off; text = mem_txt[i],
            align = (:left, :center), color = INK, fontsize = 14)
    end
    xlims!(ax, 0, max(103, 1.3 * max(maximum(time_pct), maximum(mem_pct))))
    ylims!(ax, centers[end] - 0.6, centers[1] + 0.6)

    Legend(fig[2, 1],
        [PolyElement(; color = C_TIME), PolyElement(; color = C_MEM)],
        ["Wall-clock time ($(fmt_time(t.total_seconds)) total)",
            "Memory allocated (Julia, main process, cumulative; $(fmt_mem(t.total_bytes)) total)",
        ];
        orientation = :horizontal, framevisible = false, labelcolor = INK, tellheight = true,
    )

    Label(fig[3, 1],
        "Memory is the total bytes Julia allocated in the main EMIS process over the run (TimerOutputs), " *
        "not peak RAM; worker processes and solver memory are not included.\n" *
        "Results processing & reading/writing includes investor decisions/portfolio updates, " *
        "output writing, and time outside any EMIS timer.  Source: $run_label";
        fontsize = 12.5, color = INK_MUTED, halign = :left, justification = :left,
        tellwidth = false)
    return fig
end

# ── Main ───────────────────────────────────────────────────────────────────────
function parse_args(args)
    positional = String[]
    system = nothing
    i = 1
    while i <= length(args)
        if args[i] == "--system"
            i < length(args) || error("--system needs a value")
            system = args[i + 1]
            i += 2
        else
            push!(positional, args[i])
            i += 1
        end
    end
    isempty(positional) &&
        error(
            "Usage: julia plot_runtime_breakdown.jl <run.log | log dir> [output_dir] [--system NAME]",
        )
    return positional, system
end

function main(args)
    positional, system = parse_args(args)
    log_path = resolve_log(positional[1])
    outdir = length(positional) >= 2 ? positional[2] : dirname(abspath(log_path))
    mkpath(outdir)

    t, n_tables = read_last_table(log_path)
    s = summarize(t)
    # one realized_marketdata call per simulated year
    pcm = findfirst(r -> r.depth == 0 && r.name == "realized_marketdata", t.rows)
    n_years = pcm === nothing ? n_tables : t.rows[pcm].ncalls

    isempty(s.unmapped) ||
        @warn "Timer sections not mapped to a category (counted under \"$RESULTS\"): " *
              "$(join(s.unmapped, ", ")). Add them to CATEGORY_RULES."

    parts = ["EMIS run breakdown"]
    system === nothing || push!(parts, system)
    push!(parts, n_years == 1 ? "1 year" : "$n_years years")
    title = join(parts, ", ")

    stem = splitext(basename(log_path))[1]
    fig = plot_breakdown(s, t, title, basename(log_path))
    # PNG at 4x for slides; PDF and SVG are vector and scale without loss
    save(joinpath(outdir, "$(stem)_runtime_breakdown.png"), fig; px_per_unit = 4)
    for ext in ("pdf", "svg")
        save(joinpath(outdir, "$(stem)_runtime_breakdown.$ext"), fig)
    end

    println("Log:     ", log_path, "  (last of $n_tables timer tables)")
    println("Saved:   ", joinpath(outdir, "$(stem)_runtime_breakdown.{png,pdf,svg}"))
    println()
    @printf("%-40s %10s %7s %12s %7s\n", "Category", "Time", "%", "Allocated", "%")
    for (c, sec, b) in zip(s.cats, s.seconds, s.bytes)
        @printf("%-40s %10s %7s %12s %7s\n", c, fmt_time(sec),
            fmt_pct(100sec / t.total_seconds),
            fmt_mem(b), fmt_pct(100b / t.total_bytes))
    end
    @printf(
        "%-40s %10s %7s %12s\n",
        "Total",
        fmt_time(t.total_seconds),
        "",
        fmt_mem(t.total_bytes)
    )
end

if abspath(PROGRAM_FILE) == @__FILE__
    main(ARGS)
end
