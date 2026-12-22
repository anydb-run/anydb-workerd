#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_dir="$(cd "${script_dir}/.." && pwd)"

platform="$(uname -s | tr '[:upper:]' '[:lower:]')"
arch="$(uname -m)"
case "${arch}" in
  x86_64|amd64) arch="x86_64" ;;
  arm64|aarch64) arch="aarch64" ;;
esac

out_dir="${OUT_DIR:-${script_dir}/dist/${platform}-${arch}}"
mkdir -p "${out_dir}"

cd "${repo_dir}"
bazel build //anydb:anydb_workerd_static

archive="${repo_dir}/bazel-bin/anydb/libanydb_workerd.a"
if [[ ! -f "${archive}" ]]; then
  echo "missing ${archive}" >&2
  exit 1
fi

cp -f "${archive}" "${out_dir}/libanydb_workerd.a"
cp -f "${script_dir}/anydb_workerd.h" "${out_dir}/anydb_workerd.h"
cp -f "${repo_dir}/LICENSE" "${out_dir}/LICENSE"

runtime_libs=()
if [[ "${platform}" == "linux" ]]; then
  output_base="$(bazel info output_base)"
  libcxx_dir="$(dirname "$(find -L "${output_base}/external" -maxdepth 5 -type f -name libc++.a -print -quit 2>/dev/null)")"
  if [[ -z "${libcxx_dir}" || "${libcxx_dir}" == "." || ! -f "${libcxx_dir}/libc++.a" ]]; then
    echo "missing LLVM libc++.a under ${output_base}/external" >&2
    exit 1
  fi
  for lib in libc++.a libc++abi.a libunwind.a; do
    if [[ ! -f "${libcxx_dir}/${lib}" ]]; then
      echo "missing ${libcxx_dir}/${lib}" >&2
      exit 1
    fi
    cp -f "${libcxx_dir}/${lib}" "${out_dir}/${lib}"
    runtime_libs+=("${lib}")
  done
fi

{
  echo "Static link requirements for this platform:"
  echo "  libanydb_workerd.a anydb_workerd.h"
  if [[ "${#runtime_libs[@]}" -gt 0 ]]; then
    printf '  runtime archives: %s\n' "${runtime_libs[*]}"
    echo "  system libraries: -lm -lpthread -ldl"
    echo "  Rust linkers: pass -Wl,--allow-multiple-definition when the host also links its own Rust runtime"
  fi
} > "${out_dir}/LINKING.txt"

(
  cd "${out_dir}"
  files=(libanydb_workerd.a anydb_workerd.h LINKING.txt LICENSE)
  files+=("${runtime_libs[@]}")
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "${files[@]}" > SHA256SUMS
  else
    shasum -a 256 "${files[@]}" > SHA256SUMS
  fi
)

echo "exported static library to ${out_dir}"
