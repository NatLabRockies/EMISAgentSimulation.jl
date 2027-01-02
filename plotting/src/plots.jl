# CairoMakie equivalents of the matplotlib/pandas plotting calls in EMISPlotting/viz_utils.py.
# Same data, colors, titles, axis labels, legend entries and file names; fonts and spacing differ (matplotlib vs Makie).
# Figure sizes are matplotlib's in inches (default 6.4 x 4.8); 1 inch = 72 units, PNG at --dpi, PDF in points.

const MPL_COLORS = Dict("b" => "#0000ff", "k" => "#000000", "black" => "#000000", "brown" => "#a52a2a",
                        "blue" => "#0000ff")
mplcolor(c) = parse(Makie.Colors.Colorant, get(MPL_COLORS, c, c))

"""Tick labels as matplotlib's default formatter writes them: plain numbers, and for |values| >= 1e6 the values
scaled by 10^k with the exponent on each label (matplotlib puts a single "1ek" offset at the axis end instead)."""
function plain_ticks(vs)
    m = maximum(abs, vs; init = 0.0)
    if m >= 1e6
        k = floor(Int, log10(m))
        return [v == 0 ? "0" : l * "e$k" for (v, l) in zip(vs, _plain(vs ./ 10.0^k))]
    end
    return _plain(vs)
end
function _plain(vs)
    digs = something(findfirst(d -> all(v -> abs(round(v; digits = d) - v) <= 1e-9 * max(1.0, abs(v)), vs), 0:12), 13) - 1
    return [digs == 0 ? string(round(Int, v)) : string(round(v; digits = digs)) for v in vs]
end

"""A figure laid out as matplotlib's: optional suptitle row, the axis, optional legend below or right."""
struct MplFig
    fig::Figure
    ax::Axis
end

function mpl_figure(; figsize = (6.4, 4.8), suptitle = nothing, suptitle_fontsize = 12, title = nothing,
                    title_fontsize = 12, xlabel = "", ylabel = "", label_fontsize = 10, xtick_rotation = 0,
                    tick_fontsize = 10, ytick_fontsize = tick_fontsize, grid = false)
    fig = Figure(size = (72 * figsize[1], 72 * figsize[2]), fontsize = 10)
    if suptitle !== nothing
        Label(fig[0, 1], suptitle; fontsize = suptitle_fontsize, tellwidth = false)
    end
    ax = Axis(fig[1, 1]; title = something(title, ""), titlesize = title_fontsize, titlefont = :regular,
              xtickformat = plain_ticks, ytickformat = plain_ticks,
              xlabel = xlabel, ylabel = ylabel, xlabelsize = label_fontsize, ylabelsize = label_fontsize,
              xticklabelrotation = deg2rad(xtick_rotation), xticklabelsize = tick_fontsize,
              yticklabelsize = ytick_fontsize, xgridvisible = grid, ygridvisible = grid)
    return MplFig(fig, ax)
end

"""Legend below the axis (matplotlib bbox_to_anchor below the plot, ncol columns) or to the right."""
function add_legend!(mf::MplFig, elems, labels; ncol = 1, fontsize = 8, position = :below, title = nothing)
    isempty(elems) && return
    n = length(elems)
    kw = (; labelsize = fontsize, framevisible = true, titlesize = fontsize, rowgap = 0, colgap = 6, patchsize = (12, 8))
    tt = something(title, "")
    if position === :below
        Legend(mf.fig[2, 1], elems, labels, tt; orientation = :horizontal, nbanks = cld(n, ncol), tellheight = true,
               tellwidth = false, kw...)
    else
        Legend(mf.fig[1, 2], elems, labels, tt; nbanks = ncol, kw...)
    end
end

# CRC-32 (PNG chunk checksum)
const CRC_TABLE = [begin
                       c = UInt32(n)
                       for _ in 1:8
                           c = isodd(c) ? 0xedb88320 ⊻ (c >> 1) : c >> 1
                       end
                       c
                   end for n in 0:255]
crc32(data) = ~foldl((c, b) -> CRC_TABLE[((c ⊻ b) & 0xff) + 1] ⊻ (c >> 8), data; init = 0xffffffff)

"""Write the resolution into the PNG's pHYs chunk. Figure sizes here are in points (72 per inch, as matplotlib's
inches); CairoMakie writes 96 x px_per_unit as the resolution, so a 300-dpi figure (right pixel size) would say 400."""
function set_png_dpi!(path, dpi)
    b = read(path)
    ppm = hton(round(UInt32, dpi / 0.0254))
    body = vcat(Vector{UInt8}("pHYs"), reinterpret(UInt8, [ppm, ppm]), UInt8[1])
    phys = vcat(reinterpret(UInt8, [hton(UInt32(9))]), body, reinterpret(UInt8, [hton(crc32(body))]))
    out = b[1:8]; pos = 9
    while pos <= length(b)
        len = Int(ntoh(reinterpret(UInt32, b[pos:pos+3])[1]))
        typ = String(b[pos+4:pos+7]); stop = pos + 11 + len
        typ == "pHYs" || append!(out, b[pos:stop])        # drop the existing pHYs ...
        typ == "IHDR" && append!(out, phys)               # ... and put ours right after IHDR
        pos = stop + 1
    end
    write(path, out)
end

"""save_figure: every format of --formats at --dpi; the extension in `path` is replaced."""
function save_figure(fig::Figure, path)
    c = cfg()
    root = splitext(path)[1]
    ensure_dir(dirname(root))
    for fmt in c.fig_formats
        if fmt == "png"
            save(root * ".png", fig; px_per_unit = c.fig_dpi / 72)
            set_png_dpi!(root * ".png", c.fig_dpi)
        else
            save(root * "." * fmt, fig; pt_per_unit = 1)
        end
    end
end
save_figure(mf::MplFig, path) = save_figure(mf.fig, path)

cyc(colors, i) = colors[mod1(i, length(colors))]

"""Explicit (positions, labels) ticks; the plain-number formatter cannot apply to those."""
function set_xticks!(ax, pos, labels)
    ax.xtickformat = Makie.automatic
    ax.xticks = (Float64.(collect(pos)), string.(labels))
end
function set_yticks!(ax, pos, labels)
    ax.ytickformat = Makie.automatic
    ax.yticks = (Float64.(collect(pos)), string.(labels))
end
zero_nan(x) = (ismissing(x) || (x isa AbstractFloat && isnan(x))) ? 0.0 : Float64(x)

"""pandas df.plot(kind='bar'/'barh', stacked=...) on a matrix (rows = index labels, columns = series).
Positions 0..n-1 as pandas; stacked bars stack positives and negatives separately; NaN draws as 0.
Colors cycle as matplotlib does when fewer colors than columns are given. Returns legend (elements, labels)."""
function pd_bar!(mf::MplFig, rowlabels, colnames, M; colors = MPL_CYCLE, stacked = false, horizontal = false,
                 width = 0.5)
    ax = mf.ax
    n, k = size(M)
    pos = collect(0:n-1)
    elems = Any[]
    pos_prior = zeros(n); neg_prior = zeros(n)
    for j in 1:k
        y = [zero_nan(M[i, j]) for i in 1:n]
        col = mplcolor(cyc(colors, j))
        if stacked
            start = [y[i] > 0 ? pos_prior[i] : neg_prior[i] for i in 1:n]
            xs, w = pos, width
            pos_prior .+= [y[i] > 0 ? y[i] : 0.0 for i in 1:n]
            neg_prior .+= [y[i] > 0 ? 0.0 : y[i] for i in 1:n]
        else
            w = width / k
            xs = pos .+ (j - 0.5) * w .- width / 2
            start = zeros(n)
        end
        n > 0 && barplot!(ax, xs, start .+ y; fillto = start, width = w, color = col, gap = 0,
                          direction = horizontal ? :x : :y)
        push!(elems, PolyElement(color = col))
    end
    labels = string.(rowlabels)
    if horizontal
        set_yticks!(ax, pos, labels)
        n > 0 && ylims!(ax, -0.5, n - 0.5)
    else
        set_xticks!(ax, pos, labels)
        n > 0 && xlims!(ax, -0.5, n - 0.5)
    end
    return elems, string.(colnames)
end

"""df.set_index(x).plot(): one line per column, matplotlib color cycle."""
function pd_lines!(mf::MplFig, x, colnames, M)
    elems = Any[]
    for j in 1:size(M, 2)
        col = mplcolor(cyc(MPL_CYCLE, j))
        lines!(mf.ax, Float64.(x), [ismissing(v) ? NaN : Float64(v) for v in M[:, j]]; color = col)
        push!(elems, LineElement(color = col))
    end
    return elems, string.(colnames)
end

"""plt.plot(x, y, 'ko')"""
dots!(mf::MplFig, xs, ys) = scatter!(mf.ax, Float64.(xs), Float64.(ys); color = :black, markersize = 6)

"""plt.axhline(0, color='black', linewidth=0.5)"""
hline0!(mf::MplFig) = hlines!(mf.ax, [0.0]; color = :black, linewidth = 0.5)

"""save_twin_axis_plot: twin y-axis plot (e.g. generation/reserves/price vs. hour)."""
function save_twin_axis_plot(ax1_series, ax2_series, ax1_ylabel, ax2_ylabel, xlabel, suptitle, save_path;
                             title = nothing, ax1_kind = "line", ax2_kind = "line", ax1_ylim = nothing,
                             ax2_ylim = nothing, ax1_color = "b", ax2_color = "brown", ax1_labelpad = 0,
                             ax2_labelpad = 10, show_legend = false, suptitle_fontsize = 12, title_fontsize = 10)
    mf = mpl_figure(; suptitle = suptitle, suptitle_fontsize = suptitle_fontsize, title = title,
                    title_fontsize = title_fontsize, xlabel = xlabel, xtick_rotation = 80, tick_fontsize = 8)
    ax1 = mf.ax
    c1 = mplcolor(ax1_color); c2 = mplcolor(ax2_color)
    ax1.ylabel = ax1_ylabel; ax1.ylabelcolor = c1; ax1.yticklabelcolor = c1; ax1.ylabelpadding = 5 + ax1_labelpad
    ax1.xlabelsize = 10
    ax2 = Axis(mf.fig[1, 1]; yaxisposition = :right, ytickformat = plain_ticks, ylabel = ax2_ylabel, ylabelcolor = c2, yticklabelcolor = c2,
               ylabelrotation = -pi / 2, ylabelpadding = 5 + ax2_labelpad, yticklabelsize = 8,
               xgridvisible = false, ygridvisible = false)
    hidespines!(ax2); hidexdecorations!(ax2)
    linkxaxes!(ax1, ax2)
    elems = Any[]; labels = String[]
    for (k, s) in enumerate(ax1_series)
        x = Float64.(collect(s[:x])); y = [ismissing(v) ? NaN : Float64(v) for v in s[:y]]
        if ax1_kind == "bar"
            col = mplcolor(cyc(MPL_CYCLE, k))
            barplot!(ax1, x, y; color = col, width = 0.8, gap = 0)
            push!(elems, PolyElement(color = col))
        else
            col = mplcolor(get(s, :color, cyc(MPL_CYCLE, k)))
            ls = get(s, :linestyle, "-") == "--" ? :dash : :solid
            lines!(ax1, x, y; color = col, linestyle = ls)
            push!(elems, LineElement(color = col, linestyle = ls))
        end
        push!(labels, string(get(s, :label, "")))
    end
    ax1_ylim === nothing || ylims!(ax1, ax1_ylim...)
    for (k, s) in enumerate(ax2_series)
        x = Float64.(collect(s[:x])); y = [ismissing(v) ? NaN : Float64(v) for v in s[:y]]
        if ax2_kind == "scatter"
            col = mplcolor(get(s, :color, "k"))
            scatter!(ax2, x, y; color = col, markersize = sqrt(2.0))
            push!(elems, MarkerElement(color = col, marker = :circle))
        else
            # matplotlib's cycle on the twin axis starts again at C0
            col = mplcolor(get(s, :color, cyc(MPL_CYCLE, k)))
            ls = get(s, :linestyle, "-") == "--" ? :dash : :solid
            lines!(ax2, x, y; color = col, linestyle = ls)
            push!(elems, LineElement(color = col, linestyle = ls))
        end
        push!(labels, string(get(s, :label, "")))
    end
    ax2_ylim === nothing || ylims!(ax2, ax2_ylim...)
    show_legend && add_legend!(mf, elems, labels; ncol = 2, fontsize = 8)
    save_figure(mf, save_path)
end
