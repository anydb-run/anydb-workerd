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
bazel build //anydb:anydb_workerd

archive="${repo_dir}/bazel-bin/anydb/libanydb_workerd.a"
if [[ ! -f "${archive}" ]]; then
  echo "missing ${archive}" >&2
  exit 1
fi

cp -f "${archive}" "${out_dir}/libanydb_workerd.a"
cp -f "${script_dir}/anydb_workerd.h" "${out_dir}/anydb_workerd.h"

(
  cd "${out_dir}"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum libanydb_workerd.a anydb_workerd.h > SHA256SUMS
  else
    shasum -a 256 libanydb_workerd.a anydb_workerd.h > SHA256SUMS
  fi
)

echo "exported static library to ${out_dir}"
