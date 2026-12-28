"""Merge workerd C++ objects and precompiled Rust archives into one static archive."""

load("@rules_cc//cc/common:cc_info.bzl", "CcInfo")

def _aw_static_archive_impl(ctx):
    precompiled = []
    seen = {}
    for dep in ctx.attr.deps:
        for linker_input in dep[CcInfo].linking_context.linker_inputs.to_list():
            for lib in linker_input.libraries:
                if lib._contains_objects:
                    continue
                archive = lib.pic_static_library or lib.static_library
                if archive != None and archive.path not in seen:
                    seen[archive.path] = True
                    precompiled.append(archive)

    base = ctx.attr.base[DefaultInfo].files.to_list()[0]
    output = ctx.actions.declare_file("libanydb_workerd.a")
    script = ctx.actions.declare_file(ctx.label.name + ".mri")
    lines = ["CREATE " + output.path, "ADDLIB " + base.path]
    for archive in precompiled:
        lines.append("ADDLIB " + archive.path)
    lines.extend(["SAVE", "END"])
    ctx.actions.write(script, "\n".join(lines) + "\n")
    ctx.actions.run_shell(
        inputs = depset([base, script] + precompiled),
        outputs = [output],
        command = "{} -M < {}".format(ctx.executable.ar.path, script.path),
        tools = [ctx.executable.ar],
        mnemonic = "AwStaticArchive",
        progress_message = "Merging static archive %{output}",
    )
    return [DefaultInfo(files = depset([output]))]

aw_static_archive = rule(
    implementation = _aw_static_archive_impl,
    attrs = {
        "base": attr.label(allow_files = True, mandatory = True),
        "ar": attr.label(mandatory = True, executable = True, cfg = "exec"),
        "deps": attr.label_list(providers = [CcInfo], mandatory = True),
    },
)
