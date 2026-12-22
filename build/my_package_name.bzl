# SPDX-License-Identifier: Apache-2.0

"""Build settings used to parameterize release package filenames."""

load("@rules_pkg//pkg:providers.bzl", "PackageVariablesInfo")

def _name_part_from_command_line_impl(ctx):
    return PackageVariablesInfo(values = {"name_part": ctx.build_setting_value})

name_part_from_command_line = rule(
    implementation = _name_part_from_command_line_impl,
    doc = "String build setting forwarded into rules_pkg package_file_name templates as {name_part}.",
    build_setting = config.string(flag = True),
)
