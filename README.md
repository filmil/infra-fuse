[![Test](https://github.com/filmil/infra-fuse/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/filmil/infra-fuse/actions/workflows/test.yml)
[![Tag and Release](https://github.com/filmil/infra-fuse/actions/workflows/tag-and-release.yml/badge.svg)](https://github.com/filmil/infra-fuse/releases)
[![Publish to Bazel Registry](https://github.com/filmil/infra-fuse/actions/workflows/publish.yml/badge.svg)](https://github.com/filmil/infra-fuse/actions/workflows/publish.yml)

# infra-fuse

`infra-fuse` is a repository of useful infrastructure FUSE daemons written in Go and built hermetically with Bazel.

## Building and testing

Every build tool comes from `MODULE.bazel`.
Do not invoke a host `go` binary or host C compiler.

```sh
bazel build //...
bazel test //...
bazel test --@rules_go//go/config:race -- //... -//third_party/...
bazel --ignore_all_rc_files mod graph --registry=https://bcr.bazel.build
cd integration && bazel test --registry=https://bcr.bazel.build //...
```

## Registry notice

> None of the modules published here are published with any sort of guarantee
> whatsoever. Use at your own risk.
>
> See the overall description at the [project page][pp].
>
> [pp]: https://hdlfactory.com/post/2025/09/29/getting-ready-for-the-brave-new-bazel-modules-world/
