fn main() {
    let dir = std::env::var("ANYDB_WORKERD_LIB_DIR")
        .expect("ANYDB_WORKERD_LIB_DIR must point at the Bazel shared library output");
    let lib = std::env::var("ANYDB_WORKERD_LIB").unwrap_or_else(|_| "anydb_workerd_shared".to_string());
    println!("cargo:rustc-link-search=native={dir}");
    println!("cargo:rustc-link-lib=dylib={lib}");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{dir}");
    println!("cargo:rerun-if-env-changed=ANYDB_WORKERD_LIB_DIR");
    println!("cargo:rerun-if-env-changed=ANYDB_WORKERD_LIB");
}
