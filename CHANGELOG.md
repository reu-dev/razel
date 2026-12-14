# Changelog

## Unreleased

### Added

- `razel command --rules-file` and `razel import --rules-file` to read rules from a file

### Changed

- **breaking**: `razel command` and `razel task` write outputs to the paths as given instead of `razel-out/<path>`;
  paths with `razel-out/` prefix are kept as is
- **breaking**: `razel exec` and `razel list-commands` only accept `razel.jsonl` files,
  batch files need to be converted with `razel import` first

### Fixed

- `razel import`: paths in the created `razel.jsonl` are relative to its directory instead of the current one
- `razel import`: stdout/stderr files are not listed in outputs of the created `razel.jsonl`, like in the APIs
- `razel import`: paths and default command names in the created `razel.jsonl` use `/` as separator also on Windows, to be usable on all platforms
- executables with `..` in their path are resolved relative to the batch/`razel.jsonl` file instead of the current directory

## [v0.5.7](https://github.com/reu-dev/razel/releases/tag/v0.5.7) - 2026-04-17

### Fixed

- remote cache: support files > 4MB

## [v0.5.6](https://github.com/reu-dev/razel/releases/tag/v0.5.6) - 2025-11-11

### Added

- apis: main function to download/run native binary
- binary for macos-14 aarch64
- binary for ubuntu-24.04 aarch64

### Fixed

- finish tui status before printing report

### Changed

- update macos x86_64 binary from macos-13 to macos-14
- also use stdout for improving error message

## [v0.5.5](https://github.com/reu-dev/razel/releases/tag/v0.5.5) - 2025-08-03

### Fixed

- error handling for download-file task
- http-remote-exec: disable host after server error

### Changed

- api: improve env handling
- update Windows release to windows-2022

## [v0.5.4](https://github.com/reu-dev/razel/releases/tag/v0.5.4) - 2025-04-17

### Fixed

- api: use full paths in ensureEqual/ensureNotEqual to fix command filtering
- fix filtering commands with explicit deps

### Changed

- update Linux release to Ubuntu 22.04
- update deps

## [v0.5.3](https://github.com/reu-dev/razel/releases/tag/v0.5.3) - 2025-02-21

### Fixed

- handling of non UTF-8 stdout/stderr

### Changed

- deno api: replace deprecated Deno.run() with Deno.Command()
- deno api: use deno fmt
- update deps [#49](https://github.com/reu-dev/razel/pull/49)

## [v0.5.2](https://github.com/reu-dev/razel/releases/tag/v0.5.2) - 2024-12-09

### Added

- changelog
- `system check-remote-cache` subcommand
- error message in log file items [#48](https://github.com/reu-dev/razel/pull/48)

### Changed

- Python API speed up [#47](https://github.com/reu-dev/razel/pull/47) thanks [@phenyque](https://github.com/phenyque)
- improve error message by parsing C/C++ assert and Rust panic from
  stderr [#48](https://github.com/reu-dev/razel/pull/48)
- improve rules to specify in/out files in batch files
- update deps

## [v0.5.1](https://github.com/reu-dev/razel/releases/tag/v0.5.1) - 2024-11-07

### Added

- target filter: positional args, `--filter-regex` and `--filter-regex-all`
- timeout tag
- `import` subcommand to create `razel.jsonl` from batch files
- improve parsing batch files

### Fixed

- retry on oom kill

### Changed

- improve retry printout
- update deps

## [v0.5.0](https://github.com/reu-dev/razel/releases/tag/v0.5.0) - 2024-06-19

### Added

- http remote exec [#46](https://github.com/reu-dev/razel/pull/46)
- apis: add function to read log file

### Changed

- improve log file readability
- update rust-version
