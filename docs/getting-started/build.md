# Building RMS

Make sure you have the [build prerequisites](prerequisites.md) installed first.

## Cloning the RMS repo

```bash
git clone https://github.com/dsx-ai-factory/nv-rms.git
cd nv-rms
```

The `librms` gRPC definitions are built from `crates/librms` in the workspace -
there is no submodule to initialize.

## Building the binaries

The workspace produces two binaries: `rackmanagementservice` (the service) and
`nvfwupd` (the bundled firmware-update CLI, used for operator diagnostics).

### Release build

Recommended, via the [`Justfile`](https://github.com/dsx-ai-factory/nv-rms/blob/main/Justfile):

```bash
just build
```

Or directly with Cargo:

```bash
cargo build --release --workspace
```

Optimized binaries land under `target/release/`. The container image ships
these two, built with `--exclude librms --exclude tonic-client-wrapper`:

```text
target/release/rackmanagementservice
target/release/nvfwupd
```

### Debug build

For faster iteration during development:

```bash
cargo build --workspace
```

Unoptimized binaries with debug symbols land under `target/debug/`.

### Code quality checks

```bash
just check
just docs-api
```

## Container images

RMS ships a multi-stage [`Dockerfile`](https://github.com/dsx-ai-factory/nv-rms/blob/main/Dockerfile):

- **`toolchain`** (`rust:1.96-bookworm`): the build environment, including the
  Rust toolchain, `protoc`, and CI tools.
- **`source`**: adds workspace source to the toolchain; used for CI lint and
  coverage jobs.
- **`planner`**: generates the `cargo-chef` dependency recipe and resolves the
  production workspace members from Cargo metadata.
- **`dependencies`**: caches production and test dependency compilation before
  application source and commit metadata enter the build.
- **`production-build`**: copies application source onto the dependency stage
  and compiles the workspace release binaries with the production exclusions.
- **`builder`**: adds pre-compiled workspace test binaries to `production-build`;
  used for native CI tests.
- **`benchmark-builder`**: adds the Criterion scale benchmark executable to
  `production-build`; used by the weekly or manually dispatched benchmark workflow.
- **`release`** (`debian:bookworm-slim`): a minimal runtime image
  containing only the `rackmanagementservice` and `nvfwupd` binaries plus
  `ca-certificates` and `ipmitool`. It excludes the Rust toolchain and is the
  artifact for production deployments. It exposes port `8801` and its entrypoint
  is `rackmanagementservice`.

### Build with the Justfile (recommended)

The `Justfile` injects git version metadata so the binary reports a real version
(the image is tagged `rms-api:<git-describe>`):

```bash
# Release image (rms-api:<git-describe>)
just docker-build

# Builder-stage image (rms-builder:<git-describe>)
just docker-build-builder
```

The `.git` directory is excluded from the Docker build context, so `vergen`
cannot read it at compile time. The `Justfile` passes `VERGEN_GIT_SHA` and
`VERGEN_GIT_DESCRIBE` as build args to compensate.

Source-only changes can reuse the dependency layers. Changes to workspace
manifests, the lockfile, Cargo configuration, or the toolchain rebuild the
affected layers. Production and test dependency preparation use their respective
workspace member and feature selections; the release image copies binaries
from `production-build`.

Release-only image builds also compile workspace test dependencies when the
dependency layer needs to be rebuilt.

### Build with raw docker

BuildKit must be enabled because the Dockerfile uses heredocs.

The raw commands work too, but without the `--build-arg VERGEN_*` values the
binary's git version fields show `VERGEN_IDEMPOTENT_OUTPUT`:

```bash
# Minimal release image
docker build --target release -t rms-release .

# Builder-stage image
docker build --target builder -t rms-builder .
```

### Standalone nvfwupd binaries

The `nvfwupd` CLI can be built on its own - convenient for distributing a
diagnostics tool. A plain `cargo build --release -p nvfwupd` inherits the host
sysroot glibc baseline; the `docker/nvfwupd-standalone/` Dockerfiles produce
portable x86-64 and arm64 binaries with a glibc 2.17 baseline. See the
[Development](../reference/development.md#building-standalone-nvfwupd) reference
for the full set of cross-build and verification commands.

## Next steps

- [Testing RMS](testing.md) - run the unit, integration, and persistence suites
- [Running RMS](running.md) - start the binary locally
