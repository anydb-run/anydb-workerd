use std::env;
use std::path::PathBuf;
use std::process::Command;

fn run_bazel(root: &PathBuf, args: &[&str]) -> String {
    let bazel = env::var("BAZEL").unwrap_or_else(|_| String::from("bazel"));
    let output = Command::new(bazel)
        .args(args)
        .current_dir(root)
        .output()
        .expect("failed to execute bazel; ensure bazel is installed");
    assert!(output.status.success(), "bazel {:?} failed", args);
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn main() {
    let manifest = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("manifest dir"));
    let workerd_root = manifest
        .parent()
        .and_then(|p| p.parent())
        .expect("workerd root")
        .to_path_buf();
    let bazel = env::var("BAZEL").unwrap_or_else(|_| String::from("bazel"));
    let status = Command::new(&bazel)
        .args(["build", "//anydb:anydb_workerd_static"])
        .current_dir(&workerd_root)
        .status()
        .expect("failed to execute bazel; ensure bazel is installed");
    assert!(
        status.success(),
        "bazel build //anydb:anydb_workerd_static failed"
    );
    let archive_dir = workerd_root.join("bazel-bin/anydb");
    println!("cargo:rustc-link-search=native={}", archive_dir.display());
    println!("cargo:rustc-link-lib=static=anydb_workerd");
    if env::var("CARGO_CFG_TARGET_OS").as_deref() == Ok("linux") {
        let output_base = run_bazel(&workerd_root, &["info", "output_base"]);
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
            .expect("failed to locate libc++.a");
        let libcxx_path = PathBuf::from(String::from_utf8_lossy(&libcxx.stdout).trim());
        assert!(
            libcxx_path.is_file(),
            "missing libc++.a under bazel output_base"
        );
        let libcxx_dir = libcxx_path.parent().expect("libc++ dir");
        println!("cargo:rustc-link-search=native={}", libcxx_dir.display());
        println!("cargo:rustc-link-lib=static=c++");
        println!("cargo:rustc-link-lib=static=c++abi");
        println!("cargo:rustc-link-lib=static=unwind");
    }
    println!("cargo:rustc-link-lib=m");
    println!("cargo:rustc-link-lib=pthread");
    println!("cargo:rustc-link-lib=dl");
    println!("cargo:rustc-link-arg=-Wl,--allow-multiple-definition");
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=../anydb_workerd.c++");
    println!("cargo:rerun-if-changed=../hio_event_port.c++");
    println!("cargo:rerun-if-env-changed=BAZEL");
}
