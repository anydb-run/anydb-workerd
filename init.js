#!/usr/bin/env bun
import { $, which } from 'zx'

$.verbose = 1

const OS_LINUX = 1,
  OS_MACOS = 2,
  OS_UNKNOWN = 0,
  PKG_PACMAN = 1,
  PKG_APT = 2,
  PKG_BREW = 3,
  PKG_NONE = 0,
  CLANG_VERSION = '23.1.5',
  SYS_TOOL_LI = [
    ['python3', 'python', 'python3', 'python3'],
    ['git', 'git', 'git', 'git'],
    ['curl', 'curl', 'curl', 'curl'],
    ['unzip', 'unzip', 'unzip', 'unzip'],
    ['lld', 'lld', 'lld', 'lld'],
    ['clang', 'clang', 'clang', 'llvm']
  ],
  root_dir = import.meta.dirname,
  cmdHas = async (cmd) => Boolean(await which(cmd, { nothrow: true })),
  osKindGet = () => {
    if (process.platform === 'linux') return OS_LINUX
    if (process.platform === 'darwin') return OS_MACOS
    return OS_UNKNOWN
  },
  pkgKindGet = async () => {
    if (await cmdHas('pacman')) return PKG_PACMAN
    if (await cmdHas('apt-get')) return PKG_APT
    if (await cmdHas('brew')) return PKG_BREW
    return PKG_NONE
  },
  pnpmSpecGet = async () => {
    const text = await Bun.file(root_dir + '/package.json').text(),
      package_manager = JSON.parse(text).packageManager
    return typeof package_manager === 'string' &&
      package_manager.startsWith('pnpm@')
      ? package_manager
      : 'pnpm@latest'
  },
  miseEnsure = async () => {
    if (await cmdHas('mise')) return
    await $`sh -c "curl -fsSL https://mise.run | sh"`
    if (!(await cmdHas('mise'))) {
      throw new Error('mise installation failed, add ~/.local/bin to PATH')
    }
  },
  miseUse = async (spec) => {
    await $`mise use -g ${spec}`
  },
  miseToolEnsure = async (cmd, spec) => {
    if (await cmdHas(cmd)) return true
    await miseUse(spec)
    return await cmdHas(cmd)
  },
  pnpmEnsure = async (spec) => {
    const version = spec.slice(spec.indexOf('@') + 1)
    if (await cmdHas('pnpm')) {
      const res = await $({ nothrow: true, quiet: true })`pnpm --version`
      if (res.exitCode === 0 && res.stdout.trim() === version) return true
    }
    await miseUse(spec)
    return await cmdHas('pnpm')
  },
  systemPackagesEnsure = async (pkg_kind, missing_cmd_li) => {
    if (missing_cmd_li.length === 0) return
    const col = pkg_kind === PKG_PACMAN ? 1 : pkg_kind === PKG_APT ? 2 : 3,
      pkg_li = []
    for (let i = 0; i < SYS_TOOL_LI.length; ++i) {
      const row = SYS_TOOL_LI[i]
      if (missing_cmd_li.includes(row[0]) && !pkg_li.includes(row[col])) {
        pkg_li.push(row[col])
      }
    }
    if (pkg_kind === PKG_PACMAN) {
      await $`sudo pacman -S --needed --noconfirm ${pkg_li}`
    } else if (pkg_kind === PKG_APT) {
      await $`sudo apt-get update`
      await $`sudo apt-get install -y ${pkg_li}`
    } else if (pkg_kind === PKG_BREW) {
      await $`brew install ${pkg_li}`
    } else {
      console.log(
        'missing system tools, install manually: ' + missing_cmd_li.join(', ')
      )
    }
  }

await miseEnsure()
await $({ cwd: root_dir, nothrow: true })`mise trust`

const pnpm_spec = await pnpmSpecGet()
await miseToolEnsure('bazelisk', 'bazelisk@latest')
await miseToolEnsure('just', 'just@latest')
await pnpmEnsure(pnpm_spec)

const clang_ready = await miseToolEnsure('clang', 'clang@' + CLANG_VERSION),
  sys_missing_li = []
for (let i = 0; i < SYS_TOOL_LI.length; ++i) {
  const cmd = SYS_TOOL_LI[i][0]
  if (cmd === 'clang' && clang_ready) continue
  if (!(await cmdHas(cmd))) sys_missing_li.push(cmd)
}
if (sys_missing_li.length > 0) {
  const pkg_kind = await pkgKindGet()
  await systemPackagesEnsure(pkg_kind, sys_missing_li)
}

if (osKindGet() === OS_UNKNOWN) {
  console.log('unsupported platform: ' + process.platform + ', continuing')
}
console.log('workerd build environment ready')
console.log('build: bazel build //src/workerd/server:workerd')
