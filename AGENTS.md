# Instructions

Read `README.md` first to understand the repository layout and build commands.

## Build and test

- Build all targets with `bazel build //...`.
- Run all unit tests with `bazel test //...`.
- Run the race detector with `bazel test --@rules_go//go/config:race //...`.
- Run Go commands through Bazel only: `bazel run @rules_go//go -- ARGS`.
- Update Bazel build files with `bazel run //:gazelle`.
- Format Bazel files with `bazel run //:buildifier`.
- Update `MODULE.bazel` with `bazel mod tidy`.
- Validate BCR-only dependency resolution with
  `bazel --ignore_all_rc_files mod graph --registry=https://bcr.bazel.build`.
- Validate the consumer integration module with
  `cd integration && bazel test --registry=https://bcr.bazel.build //...`.

## Hermeticity

- Every build tool comes from `MODULE.bazel`.
- `BAZEL_DO_NOT_DETECT_CPP_TOOLCHAIN=1` is set in `.bazelrc`.
- Do not call a host `go` binary or host C compiler.
- Repository scripts must be Bazel targets run via `bazel run`.

## Code standards

- Start every source file and `BUILD.bazel` file with
  `SPDX-License-Identifier: Apache-2.0` (do not modify `//third_party`
  without explicit permission).
- Never use `glog.Fatalf`; log at `glog.Errorf` and call `os.Exit(1)` instead.
- Document every exported symbol, config field, CLI flag, and exit status.
- Keep the **Available programs** table in `README.md` updated whenever a daemon binary is added, renamed, or removed.
- Wire every daemon binary to `pkg/logging` so all standard `glog` flags work uniformly, and add both version and glog-flag integration tests in `integration/BUILD.bazel`.
- Write unit tests for every new package and feature.
- Keep the IEEEtran manual in `docs/manual/` (`//docs/manual:infra-fuse-manual`)
  in sync whenever you add or change a daemon, CLI flag, configuration schema,
  cache backend, or `.status/` field, and verify it builds with
  `bazel build //docs/manual:infra-fuse-manual`.

## Git and pull requests

- Use Conventional Commits v1.0.0 for commit titles.
- Set `GIT_EDITOR=true` for non-interactive git operations.
- Prefer rebase over merge (`git pull origin main --rebase`).
- Append the automated assistant attribution note and full prompt to commits
  and pull requests.

## Prose style

- Write plain, short declarative sentences (15 to 25 words).
- Never use em-dashes or en-dashes in prose.
- Use semantic line breaks in Markdown source.
