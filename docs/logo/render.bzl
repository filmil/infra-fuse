# SPDX-License-Identifier: Apache-2.0

"""Hermetic PDF-to-PNG rasterization rule using the registered LaTeX toolchain's Ghostscript."""

_TC = "@rules_latex_host//latex:toolchain_type"

def _pdf_to_png_impl(ctx):
    tc = ctx.toolchains[_TC].latex
    out = ctx.actions.declare_file(ctx.attr.out)
    if ctx.attr.dpi > 0:
        scale_flag = "-r%d" % ctx.attr.dpi
        progress = "Rasterizing %s (%d dpi)" % (out.short_path, ctx.attr.dpi)
    else:
        size = ctx.attr.size_px
        scale_flag = "-g%dx%d -dPDFFitPage" % (size, size)
        progress = "Rasterizing %s (%dx%d)" % (out.short_path, size, size)
    device = "pngalpha" if ctx.attr.transparent else "png16m"
    cmd = "\n".join([
        "set -eu",
        'export PATH="/usr/bin:/bin:/usr/local/bin:${PATH:-}"',
        'GS="$(pwd)/' + tc.gs.path + '"',
        '"$GS" -q -dSAFER -dBATCH -dNOPAUSE -sDEVICE=' + device + " " +
        "-dTextAlphaBits=4 -dGraphicsAlphaBits=4 " +
        scale_flag + " " +
        '-sOutputFile="' + out.path + '" "' + ctx.file.src.path + '"',
    ])
    ctx.actions.run_shell(
        inputs = [ctx.file.src],
        tools = depset([tc.gs], transitive = [tc.files]),
        outputs = [out],
        command = cmd,
        mnemonic = "PdfToPng",
        progress_message = progress,
    )
    return [DefaultInfo(files = depset([out]))]

pdf_to_png = rule(
    implementation = _pdf_to_png_impl,
    attrs = {
        "src": attr.label(
            allow_single_file = [".pdf"],
            mandatory = True,
            doc = "Source PDF file produced by latex_document.",
        ),
        "out": attr.string(
            mandatory = True,
            doc = "Output PNG filename.",
        ),
        "size_px": attr.int(
            default = 512,
            doc = "Square output dimensions in pixels (used when dpi == 0).",
        ),
        "dpi": attr.int(
            default = 0,
            doc = "Output resolution in DPI preserving page aspect ratio when > 0.",
        ),
        "transparent": attr.bool(
            default = False,
            doc = "Emit an RGBA PNG with transparent background using Ghostscript pngalpha.",
        ),
    },
    toolchains = [_TC],
)
