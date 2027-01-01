use std::env;
use std::ffi::OsStr;
use std::ffi::OsString;
use std::io;
use std::io::Error;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;

fn run_bazel(root: &Path, args: &[&str]) -> io::Result<String> {
    let bazel = env::var_os("BAZEL").unwrap_or_else(|| OsString::from("bazel"));
    let output = Command::new(bazel)
        .args(args)
        .current_dir(root)
        .output()
        .map_err(|e| {
            Error::other(format!(
                "failed to execute bazel; ensure bazel is installed: {e}"
            ))
        })?;
    if !output.status.success() {
        return Err(Error::other(format!("bazel {args:?} failed")));
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn macos_clang_rt_dir() -> io::Result<PathBuf> {
    let candidates: &[(&str, &[&str])] = &[
        ("xcrun", &["clang", "--print-libgcc-file-name"]),
        ("cc", &["-print-file-name=libclang_rt.osx.a"]),
    ];
    for (bin, args) in candidates {
        if let Ok(output) = Command::new(bin).args(*args).output()
            && output.status.success()
        {
            let rt_path = PathBuf::from(String::from_utf8_lossy(&output.stdout).trim());
            if rt_path.file_name() == Some(OsStr::new("libclang_rt.osx.a"))
                && rt_path.is_file()
                && let Some(rt_dir) = rt_path.parent()
            {
                return Ok(rt_dir.to_path_buf());
            }
        }
    }
    Err(Error::other("missing macOS libclang_rt.osx.a"))
}

fn main() -> io::Result<()> {
    let manifest = PathBuf::from(
        env::var_os("CARGO_MANIFEST_DIR")
            .ok_or_else(|| Error::other("missing CARGO_MANIFEST_DIR"))?,
    );
    let workerd_root = manifest
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| Error::other("missing workerd root"))?
        .to_path_buf();
    let bazel = env::var_os("BAZEL").unwrap_or_else(|| OsString::from("bazel"));
    let status = Command::new(&bazel)
        .args(["build", "//anydb:anydb_workerd_static"])
        .current_dir(&workerd_root)
        .status()
        .map_err(|e| {
            Error::other(format!(
                "failed to execute bazel; ensure bazel is installed: {e}"
            ))
        })?;
    if !status.success() {
        return Err(Error::other(
            "bazel build //anydb:anydb_workerd_static failed",
        ));
    }
    let archive_dir = workerd_root.join("bazel-bin/anydb");
    println!("cargo:rustc-link-search=native={}", archive_dir.display());
    println!("cargo:rustc-link-lib=static=anydb_workerd");
    match env::var_os("CARGO_CFG_TARGET_OS").as_deref() {
        Some(os) if os == OsStr::new("linux") => {
            let output_base = run_bazel(&workerd_root, &["info", "output_base"])?;
            let libcxx = Command::new("find")
                .args([
                    "-L",
                    &output_base,
                    "-maxdepth",
                    "6",
                    "-type",
                    "f",
                    "-name",
                    "libc++.a",
                    "-print",
                    "-quit",
                ])
                .output()
                .map_err(|e| Error::other(format!("failed to locate libc++.a: {e}")))?;
            let libcxx_path = PathBuf::from(String::from_utf8_lossy(&libcxx.stdout).trim());
            if !libcxx_path.is_file() {
                return Err(Error::other("missing libc++.a under bazel output_base"));
            }
            let libcxx_dir = libcxx_path
                .parent()
                .ok_or_else(|| Error::other("missing libc++ directory"))?;
            println!("cargo:rustc-link-search=native={}", libcxx_dir.display());
            println!("cargo:rustc-link-lib=static=c++");
            println!("cargo:rustc-link-lib=static=c++abi");
            println!("cargo:rustc-link-lib=static=unwind");
            // Apple's ld64 rejects --allow-multiple-definition.
            println!("cargo:rustc-link-arg=-Wl,--allow-multiple-definition");
        }
        Some(os) if os == OsStr::new("macos") => {
            let rt_dir = macos_clang_rt_dir()?;
            println!("cargo:rustc-link-search=native={}", rt_dir.display());
            println!("cargo:rustc-link-lib=static=clang_rt.osx");
            println!("cargo:rustc-link-lib=c++");
            println!("cargo:rustc-link-lib=framework=CoreFoundation");
            println!("cargo:rustc-link-lib=framework=Security");
        }
        _ => {}
    }
    println!("cargo:rustc-link-lib=m");
    println!("cargo:rustc-link-lib=pthread");
    println!("cargo:rustc-link-lib=dl");
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=../anydb_workerd.h");
    println!("cargo:rerun-if-changed=../anydb_workerd.c++");
    println!("cargo:rerun-if-changed=../hio_event_port.h");
    println!("cargo:rerun-if-changed=../hio_event_port.c++");
    println!("cargo:rerun-if-changed=../BUILD.bazel");
    println!("cargo:rerun-if-env-changed=BAZEL");
    Ok(())
}
