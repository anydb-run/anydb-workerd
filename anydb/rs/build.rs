use std::path::PathBuf;

fn main() {
  let dir = std::env::var("ANYDB_WORKERD_LIB_DIR").unwrap_or_else(|_| {
    PathBuf::from("..")
      .join("dist")
      .join(format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH))
      .to_string_lossy()
      .into_owned()
  });
  let path = PathBuf::from(&dir);
  println!("cargo:rustc-link-search=native={}", path.display());
  let static_dir = std::env::var("ANYDB_WORKERD_STATIC").is_ok() || path.join("libc++.a").is_file();
  if static_dir && path.join("libanydb_workerd.a").is_file() {
    println!("cargo:rustc-link-lib=static=anydb_workerd");
    println!("cargo:rustc-link-lib=static=c++");
    println!("cargo:rustc-link-lib=static=c++abi");
    println!("cargo:rustc-link-lib=static=unwind");
    println!("cargo:rustc-link-lib=m");
    println!("cargo:rustc-link-lib=pthread");
    println!("cargo:rustc-link-lib=dl");
    println!("cargo:rustc-link-arg=-Wl,--allow-multiple-definition");
  } else {
    let lib = std::env::var("ANYDB_WORKERD_LIB").unwrap_or_else(|_| "anydb_workerd_shared".to_string());
    println!("cargo:rustc-link-lib=dylib={lib}");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{}", path.display());
  }
  println!("cargo:rerun-if-env-changed=ANYDB_WORKERD_LIB_DIR");
  println!("cargo:rerun-if-env-changed=ANYDB_WORKERD_LIB");
  println!("cargo:rerun-if-env-changed=ANYDB_WORKERD_STATIC");
}
