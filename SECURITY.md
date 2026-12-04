# Security Policy: Rack Management Service

## Reporting a Vulnerability

If you discover a potential security vulnerability in Rack Management Service (RMS),
please **do not open a public issue, pull request, or discussion**.

Report security issues privately through one of the NVIDIA channels below:

- **NVIDIA Vulnerability Disclosure Program** (preferred):
  [NVIDIA security page](https://www.nvidia.com/en-us/security/)
- **Email**: [NVIDIA PSIRT](mailto:psirt@nvidia.com)
  - NVIDIA encourages use of the
    [public NVIDIA PGP key](https://www.nvidia.com/en-us/security/pgp-key)
- **Repository private reporting**: use the repository **Security** tab >
  **Report a vulnerability**, or the private vulnerability-reporting workflow
  where enabled.

Please include:

- Product/project name, affected version, release tag, branch, or commit SHA
- Vulnerability type and affected component or RPC
- Step-by-step reproduction instructions
- Proof-of-concept code or request payloads, if available
- Impact assessment, including affected rack, node, BMC, switch, database,
  NVSSVT scan, or firmware-artifact boundary
- Whether the issue was observed with mTLS enabled, `insecure = true`, Helm
  defaults, `nvssvt.enabled: true`, or a site-specific deployment override

Detailed reports help NVIDIA PSIRT validate severity, coordinate fixes, and
publish security bulletins as appropriate.

## Security Architecture & Context

Rack Management Service is a Rust service for managing data center racks at
scale. It exposes a tonic gRPC API on port 8801 (`RackManager` and
`RackManagerV2`) for rack inventory, power control, firmware update workflows,
firmware-object management, switch image operations, switch password rotation,
scale-up fabric manager operations, declarative fabric layout configuration,
and NVSSVT system-validation scans.

RMS operates as a **privileged infrastructure service**. Its primary security
responsibility is to protect the rack-management control plane: authenticated
RPC callers can affect power state, install firmware, stage system images,
change switch credentials, reconfigure fabric link state, launch validation
scans against live DUTs, query inventory, and persist firmware metadata. A
compromised RMS deployment or unauthenticated RMS listener can become a direct
path to BMC, Redfish, NVUE, SSH/SFTP, NMX-C, NVSSVT, PostgreSQL, and
firmware-artifact surfaces.

The audited production scope is the Cargo workspace's deployed members: the
`rackmanagementservice` service crate under `crates/rackmanagementservice`,
plus `librms`, `rust_nvfwupd`, `redfish_client`, `nvue_client`, `nvssvt`,
`common`, and `nvswitch_cli`, all of which compile into deployed RMS binaries.
The `redfish_test_support` workspace member is a test-only Redfish simulator used
by integration tests and benchmarks; it is out of scope for deployed RMS
binaries except where simulator behavior could affect production test
confidence.

### Key components and boundaries

| Boundary | Interface | Primary code | Security posture |
| --- | --- | --- | --- |
| Client to RMS gRPC | `RackManager` / `RackManagerV2` on `0.0.0.0:<port>` | `crates/rackmanagementservice/src/api/grpc/server.rs`, `crates/rackmanagementservice/src/api/grpc/mtls_reload.rs`, `.../api/grpc/*_handlers.rs` | Production deployments are expected to use mTLS with the `[tls] cert`, `key`, and `ca` config keys. The mTLS handshake is terminated in-process by `mtls_reload::TlsIncoming` (rustls) rather than by tonic's `ServerTlsConfig`, restricted to **TLS 1.3 only**, advertising only the `h2` ALPN, and requiring a client certificate chaining to `[tls] ca`. RMS does **not** implement application-level users, roles, per-RPC authorization, or in-process rate limiting; an mTLS-authenticated caller is treated as trusted for all RPCs. The CA configured as `[tls] ca` is consequently the authorization boundary and is required to be dedicated to RMS and its clients, not an organization-wide or cluster-wide issuer; see [Deployment Prerequisites](docs/deployment/prerequisites.md#the-inbound-ca-is-the-authorization-boundary). The router is built with `Server::builder().accept_http1(true)`, so an HTTP/1.1 request that completes the mTLS handshake is served on the same port. `[tls] insecure = true` is plaintext and unauthenticated, documented for development/testing only, and additionally requires the `RMS_ALLOW_INSECURE=1` environment gate (sourced outside the config file) before RMS will bind plaintext, so a stale config cannot by itself downgrade the API. |
| gRPC server identity rotation | Polled reload of `tls.cert` / `tls.key` | `crates/rackmanagementservice/src/api/grpc/mtls_reload.rs` | `spawn_cert_reload_task` re-reads the server leaf on `[tls] cert_reload_interval_seconds` (Helm `apiServer.tls.certReloadIntervalSeconds`, default 300s) and swaps the identity served to **new** handshakes, so cert-manager renewals need no restart. A cert/key pair that parses but does not match is rejected and the working identity retained. Two things are outside this reload. The **client CA root is read once at bind time and is never reloaded**, and RMS performs no CRL or OCSP checking, so client-certificate revocation requires a process restart plus an out-of-band CA change. The reload is also **scoped to the gRPC listener**: the metrics listener builds its own `rustls::ServerConfig` once at startup from the same `tls.cert` / `tls.key` material (`TlsConfig::metrics_rustls_config`) and never re-reads it, so with `[metrics] tls = true` a renewed certificate does not reach `/metrics` until the pod restarts. |
| RMS to NVSSVT launcher | Plaintext HTTP to an in-pod sidecar at the fixed address `http://127.0.0.1:8000` | `crates/nvssvt/`, `crates/rackmanagementservice/src/api/grpc/nvssvt_handlers.rs`, `docker/nvssvt/nvssvt_server.py`, `docker/nvssvt/Dockerfile`, `helm/templates/api-server-deployment.yaml` | `RackManagerV2.StartSystemValidation` drives the NVSSVT FastAPI launcher (`POST /runs`, `GET /runs/{run_id}`), which spawns the bundled NVSSVT scanner against caller-named DUTs. The launcher performs no authentication of its own: it is deliberately deployed as a sidecar rather than as its own Deployment so that uvicorn binds loopback inside the API server pod's network namespace, and no Service publishes port 8000, so pod membership is the access-control boundary — the same delegation of identity to the surrounding network that the SSH and BMC rows make, relocated to the pod. The launcher address and request timeout are compile-time constants (`DEFAULT_HOST`, `DEFAULT_PORT`, `DEFAULT_REQUEST_TIMEOUT` = 10s in `crates/nvssvt/src/config.rs`) rather than `config.toml` keys. DUT BMC and host-OS credentials cross this hop as cleartext JSON, but they do not reach the scanner's command line: the launcher renders them into a per-run `dut_config.yaml` created `0600` inside a `0700` `.credentials/` subdirectory of the run directory and passes that path as `--dutconfig`, and `_cleanup_old_runs` deletes that subdirectory once the run is neither reserved nor in progress. Values that cannot be written as a verbatim YAML scalar are refused with a 400. The launcher validates `run_id` shape (1-64 characters of `[A-Za-z0-9._-]`, leading alphanumeric), rejects duplicate run IDs, and accepts only the fields RMS drives — the DUT's addresses and credentials, and a `quallevel` whose entries must match `[A-Za-z0-9][A-Za-z0-9._-]{0,31}` so that none can be read as a CLI flag — with `extra="forbid"` turning any other key into a 422. What pins a scan to the `NICo` profile is **RMS**, which always sends that one level (`SYSTEM_VALIDATION_QUALLEVEL`); the launcher only supplies `NICo` as the default for a request that omits `quallevel` or sends it empty, rather than leaving the level to NVSSVT's own `config.yaml`. The launcher's own validation of `quallevel` is shape-only, so a caller that reaches port 8000 directly can ask for any level matching the pattern; what a non-`NICo` level does is outside what RMS exercises. The other NVSSVT options RMS does not drive are unreachable through this API. `config_override` is absent from both the launcher model and `LaunchRequestBody`, and `StartSystemValidation` rejects a non-empty `config_override` on the RPC rather than silently scanning with different settings than the caller asked for. Status replies return at most a 4000-byte tail of scanner stdout/stderr. RMS holds that tail in the job's `result_json` in the in-memory job registry — jobs are never written to PostgreSQL — and on a failed run it also becomes the job's failure message, which `log_terminal` emits at `INFO`, so the tail reaches the pod's logs and any OTLP trace export as well as the RPC caller. Run directories are retained per `NVSSVT_MAX_RETAINED_RUNS` (default 12) and `NVSSVT_MIN_RUN_AGE_SECONDS` (default 3600). The sidecar is disabled by default (`nvssvt.enabled: false`). |
| RMS to BMC / Redfish / NVUE | HTTP(S) through `reqwest` and `rustls` | `crates/rackmanagementservice/src/transport/http_client.rs`, `crates/redfish_client/`, compute/powershelf node implementations (including `powershelf_vrnvl72_delta` / `_liteon`), `crates/rackmanagementservice/src/nodes/switch_gb200_nvidia/`, `crates/nvue_client/` | Client-supplied endpoint configuration cannot change TLS certificate validation. BMC/Redfish uses HTTPS with Basic auth. With `[bmc] insecure_bmc = true` (historical default), RMS skips BMC server certificate verification because current deployments typically use self-signed BMC certificates. Set `[bmc] insecure_bmc = false` to verify BMC certificates against the process trust store. Switch NVUE uses HTTPS with an RMS client certificate and validates the switch server certificate by default. With `[switches] insecure_switch = true`, NVUE remains HTTPS but uses no client certificate and does not verify the server certificate. Redfish and NVUE responses are device-controlled input, and only the NVUE side is size-bounded: `nvue_client` caps response bodies at `DEFAULT_MAX_RESPONSE_BYTES` (8 MiB, checked against `Content-Length` and again while accumulating the stream) and bounds HTTP error text to `MAX_HTTP_ERROR_BODY_CHARS` (1024) on top of redacting it. The `redfish_client` path applies **no body-size limit at all** — `nv-redfish-bmc-http` reads the whole body with `response.bytes()` — so a Redfish response is bounded only by `RedfishClient::REQUEST_TIMEOUT` (30s) and whatever the BMC can send inside it. Collection fan-out, redirect handling, and status/version strings also still steer RMS state machines. |
| RMS to switch OS | SSH for command execution and SCP/SFTP file transfer | `crates/rackmanagementservice/src/transport/ssh/client.rs` (re-exported at `transport/ssh_client.rs`), `crates/rust_nvfwupd/src/ssh_transport.rs`, `crates/rust_nvfwupd/src/ssh_options.rs`, `crates/rackmanagementservice/src/nodes/switch_gb200_nvidia/` | Two different postures coexist. The RMS-side `SshHandler::check_server_key` returns `Ok(true)` unconditionally, so **RMS's own SSH/SFTP sessions accept any host key**. `rust_nvfwupd` implements an `SshHostKeyPolicy` with `Strict`, `TrustOnFirstUse`, and `InsecureAcceptAny` modes backed by a `known_hosts` file, but **RMS selects the mode in code per call path and exposes no way to change it**: `nvfwupd_adapter` hardcodes `Disabled` (`InsecureAcceptAny`) with no `known_hosts` file for out-of-band BMC targets, and `compute_gb200_nvidia` hardcodes `TrustOnFirstUse` against `$HOME/.ssh/known_hosts` for in-band host targets. RMS does reach `parse_ssh_options` on its in-band host path — `flint::os_access_from_config` builds an `OsAccess` argument dictionary for every host target — but it always writes the mode into that dictionary explicitly, so the `disabled` default `parse_ssh_options` applies to an omitted mode is reachable only from the CLI argument path (`bmc_access.rs`); RMS's own out-of-band path builds `BmcAccess` directly from the target and never consults it. No `config.toml` key and no Helm value alters any of this, so host identity relies on trusted management-network segmentation and cannot be hardened by configuration. SCP transfer invokes the legacy `scp -t` sink through an SSH exec channel. |
| RMS to NMX-C | gRPC over HTTPS/mTLS by default, or plaintext HTTP when explicitly opted out | `crates/rackmanagementservice/src/libnmxc/`, `crates/rackmanagementservice/src/libnmxc/managed_config.rs`, `crates/rackmanagementservice/src/api/grpc/scaleupfabricmanager_handlers/` | The client requires HTTPS and client certificates by default. `[switches] insecure_switch = true` uses plaintext HTTP without client TLS. Every controller static-configuration key/value write crosses this boundary as a `managed_config::StaticConfigEntry`, whose only constructors validate the target name (`validate_static_config_key`) and the literal (`validate_static_config_value`), so neither the fabric-layout catalog nor a `ConfigureScaleUpFabricManager` request can inject a second directive, a comment, or a path component into a controller file. The reserved `fm_config`/`MNNVL_TOPOLOGY` pair is rejected by that constructor and reachable only through the dedicated topology field, whose value is validated on the same rules. `ConfigureScaleUpFabricManager` applies the same checks at admission — including to `fm_config:<key>` node-descriptor attributes, which are merged before validation — so a rejected request fails before any switch is touched rather than partway through a multi-entry write. `set_static_config_file` is a separate operation that writes caller-supplied file content verbatim and is not covered by these rules. |
| Fabric layout catalog | The optional `[workflows.fabric_layout]` table of the RMS TOML config, parsed into fabric sizing, grouping, link targets, and NMX-C controller settings | `crates/rackmanagementservice/src/config/fabric_layout.rs`, `.../fabric_layout/calculation.rs`, `.../fabric_layout/controller.rs`, `crates/rackmanagementservice/src/api/grpc/scaleupfabricmanager_handlers/handlers_v2/layout*` | It ships in the same `config.toml` as every other RMS setting, so in the Helm deployment it lives in the `rms-api-config` ConfigMap mounted read-only at `/etc/rms/config.toml`; the chart exposes no values key for it, so supplying a catalog means editing that ConfigMap or the rendered config directly. Catalog construction is bounded (`MAX_CATALOG_BYTES` 2 MiB, `MAX_PROFILES` 64, `MAX_POSITIONS` 256, `MAX_OPTIONS` 256, `MAX_INTERFACES` 1024), rejects ambiguous selectors, uses `deny_unknown_fields` on positional types, and digests the catalog with SHA-256. `MAX_CATALOG_BYTES` is **not** an input guard: `FabricLayoutCatalog::from_config` applies it to a JSON re-serialization of the already-deserialized structure, so TOML parsing and the `MAX_PROFILES` check both complete first and the raw `config.toml` is never size-bounded here. The catalog is nonetheless **operator-supplied data that decides which physical switch interfaces are driven up or down** and which NMX-C controller settings are written. Activation proofs are scoped to member switches. |
| Hardware-profile configuration | YAML catalogs parsed into Redfish paths, multipart update parameters, and power endpoints. **Compiled into the binary by default**: `build.rs` embeds every `hardware-profiles/v1/*.yaml` with `include_str!`, and `main.rs` uses that built-in catalog unless `[workflows] hardware_profiles_dir` names a replacement directory to load at startup | `crates/rackmanagementservice/build.rs`, `crates/rackmanagementservice/src/config/hardware_profiles.rs`, `.../hardware_profiles/selectors/`, `hardware-profiles/v1/*.yaml`, `crates/rackmanagementservice/src/api/grpc/node_type_resolver.rs` | In the default deployment the trust owner is the **build and release pipeline**, not the cluster: the profiles are whatever was in the source tree at compile time, so protecting them means protecting the repository and image provenance, and changing them means shipping a new image. The chart exposes no key for `hardware_profiles_dir` and mounts no profile ConfigMap. Where an operator does set that directory it **wholly replaces** the built-in catalog, and `load_directory` reads each file with `fs::read_to_string` under no size cap, so the directory becomes a startup-time input that needs the same access control as the firmware directory. Profiles name `request_targets`, `update_parameters.Targets` / `HttpPushUriTargets`, `oem_parameters`, power `*_path` endpoints, stage ordering, and `activate_after_stage`. Through `oem_parameters` a profile can also carry vendor-specific update-service settings, but two behaviours a reader might look for there are decided elsewhere: whether an update is a forced downgrade comes from the request's `force_update` flag unless a profile or the request's `special_json` names `ForceUpdate` outright, and no shipped profile does; and preserving a BMC's own access settings across an upload is not a profile setting either, but something only two node adapters do at all — `compute_gb200_dell` through `preserve_bmc_access`, and `compute_gb300_lenovo` through `preserve_bmc_update_configuration` when the target is a Lenovo BMC. Whoever controls a profile YAML controls which Redfish resources receive firmware and in what order. Node-type registration and rack admission select the profile a node binds to. |
| Firmware artifacts | Local paths, `file:` URLs, and HTTP(S) URLs from firmware-object JSON or from an inline `ApplySwitchSystemImage` manifest | `crates/rackmanagementservice/src/api/grpc/firmware_object_handlers.rs`, `.../firmware_object_handlers/workflow.rs`, `.../artifact_download.rs`, `.../firmware_artifact_paths.rs`, `crates/rackmanagementservice/src/utilities/filename.rs` | RMS validates object IDs, artifact basenames (`validate_non_hidden_basename`), cache subdirectories, and local firmware paths under the `[workflows] firmware_dir` config key. A caller-supplied JFrog token is attached as `X-JFrog-Art-Api` to **every** `artifactory`/`jfrog`-typed location whose `access_token` is non-empty; nothing ties the token to an expected origin, so the catalog entry alone decides which host receives it. What the origin check does cover is the request's own chain: a token-bearing request and every one of its redirect hops must stay on the HTTPS origin of the location URL, and a hop that leaves it — or a token-bearing location that is not HTTPS to begin with — is rejected rather than retried without the token. Redirects are followed manually with automatic redirects disabled, capped at `MAX_ARTIFACT_REDIRECTS` (10). **Origin pinning is conditional on carrying a token.** An unauthenticated download — which includes every `HttpFileServer` location, since those never carry one — may be redirected to a different origin and may be downgraded from HTTPS to HTTP; each hop is still screened by `artifact_https_hosts` and `artifact_allow_private_targets`, but those default to unrestricted. Catalog SHA-256 digests are verified when present. `[workflows] artifact_require_sha256` can require a catalog digest (default `false`). Optional `[workflows] artifact_https_hosts` allow-lists hosts including redirect hops; `[workflows] artifact_allow_private_targets` can reject IANA special-purpose addresses (loopback, RFC1918/ULA, CGNAT, NAT64, reserved). **Both default to unrestricted.** These controls are not specific to firmware objects: an inline `ApplySwitchSystemImageRequest.config_json` reaches the same downloader through `prepare_switch_apply` and `artifacts::materialize`, carrying its own `access_token`, so the digest and host policies govern it identically. RMS does not verify signatures at cache time. |
| Job orchestration | In-process job tracker, admission interlocks, and fabric operation registry | `crates/rackmanagementservice/src/orchestrator/job_tracker.rs`, `.../orchestrator/fabric_operation.rs`, `crates/rackmanagementservice/src/api/grpc/switch_scope.rs` | Jobs are serialized per rack/node, and `switch_scope` admits switch work across registered, direct, and managed operations using normalized `JobScope` aliases (logical node, physical chassis+tray, and endpoint host+port). Endpoint-only admission cannot identify unobserved aliases of the same switch. Terminal jobs are retained for `[workflows] terminal_job_ttl_seconds` (default 24h), evicted by a periodic reaper, and capped by `[workflows] max_tracked_jobs`. |
| Persistence | PostgreSQL or in-memory backend | `crates/rackmanagementservice/src/persistence/` | When `[postgres] db_url` (or the `DATABASE_URL` env override) is set, RMS connects to PostgreSQL with `sqlx` and runs embedded migrations; otherwise it logs a warning and uses in-memory storage. The rights RMS holds on that database depend on how it was provisioned. The `rmsPostgres.patchExternalCluster` pre-install hook creates a `LOGIN` role with an empty flag list, so that role is neither `SUPERUSER` nor `CREATEDB`, and migrations only create tables in the database the operator already created; the hook does not re-run on upgrade, so a cluster patched before the flag list was emptied keeps its `superuser` role until those PostgreSQL user flags are cleared by hand. The optional in-cluster `postgres` deployment is a different case: the `postgres:16-alpine` image creates the `postgres.auth.username` account as the cluster's bootstrap superuser, so RMS connects to it with superuser rights. |
| Kubernetes deployment | Helm-managed API server pod, optional NVSSVT sidecar, secrets, and hostPath firmware cache | `helm/templates/api-server-deployment.yaml`, `helm/values.yaml`, `Dockerfile`, `docker/nvssvt/Dockerfile` | The chart defaults to `apiServer.allowInsecure: false` and `apiServer.tls.enabled: true`, mounts API server TLS material and optional switch/NMX-C client certificates from Kubernetes Secrets, and constructs `DATABASE_URL` from database credentials in a Secret or External Secrets Operator workflow. Neither `Dockerfile` declares a `USER`, and the chart declares **no `securityContext`, `runAsNonRoot`, `runAsUser`, `allowPrivilegeEscalation`, `readOnlyRootFilesystem`, or capability drop** for either the `rms-api-server` or `nvssvt-server` container, so nothing in the repository constrains either container's runtime identity or capability set. There is no values.yaml knob to change this. Absent verified base-image metadata and admission policy, assume both run as uid 0 with the cluster default. |
| Metrics | Prometheus endpoint on a dedicated HTTP listener (default port 8802) | `crates/rackmanagementservice/src/metrics/server.rs`, `crates/rackmanagementservice/src/metrics/`, `.../metrics/fabric_workflow.rs` | `/metrics` is served from an independent HTTP listener configured by the `[metrics]` section (`port`, default 8802). It is plaintext by default; with `[metrics] tls = true` it serves standard TLS using the API server certificate but requires no client certificate, so it sits outside the gRPC mTLS boundary in either mode. That TLS config is built once at process startup and is not covered by `cert_reload_interval_seconds`, so the listener keeps serving the startup certificate across cert-manager renewals and needs a restart to pick up new material. It exposes Prometheus metrics, fabric reconciliation timing scopes, the `rms_api_config` TLS-mode label, and build metadata such as version and Git SHA. |

RMS intentionally includes several local controls: an 8 MiB response-size
limit for NVUE JSON responses, redacted and bounded NVUE HTTP error bodies,
canonical firmware path resolution under the firmware directory, shared
non-hidden-basename validation, safe firmware object IDs, port range checks,
switch-target IP validation for ScaleUp Fabric flows, signed-URL credential
suppression in error text, password redaction in switch password-rotation
errors, `Debug` redaction of NVSSVT launch credentials, NVSSVT `run_id` and
`quallevel` shape validation, rejection of duplicate run IDs and of unknown
launcher request keys, mode-restricted per-run storage of DUT credentials off
the scanner's command line, a bounded tail on returned scanner output,
launcher run-directory retention limits, and `SecretString` storage for
endpoint credentials held in memory.

### Threat Model

The following scenarios are the primary security concerns for this project,
including auxiliary and support code. They are ordered by severity and
likelihood.

1. **Unauthenticated control-plane access through insecure gRPC**:
   If RMS is started with `[tls] insecure = true` **and** the
   `RMS_ALLOW_INSECURE=1` environment gate — which in the chart means
   `apiServer.allowInsecure: true`, the one value that renders both — any
   client that can reach port 8801 can invoke power, firmware, inventory,
   switch image, switch password-rotation, fabric layout, and
   system-validation RPCs without transport authentication. This can lead
   to service disruption, unauthorized firmware installation, credential
   changes, fabric link manipulation, or rack state manipulation. Requiring
   the environment gate in addition to the config flag is a deliberate
   defense-in-depth measure: a single stale or mis-copied config file cannot on
   its own downgrade a production API to plaintext. Setting
   `apiServer.tls.enabled: false` by itself does not reach this state either —
   it renders a `[tls]` section with no `cert`/`key` and `insecure = false`, a
   combination `TlsConfig::resolve` rejects, so RMS exits rather than binding
   plaintext. Because mTLS is the only
   access-control predicate when it *is* enabled, any client certificate that
   chains to `[tls] ca` is authorized for every RPC; the client CA is loaded
   once at bind time and RMS performs no CRL/OCSP checking, so revoking a
   client identity requires an out-of-band CA change and a restart.
   `Server::builder().accept_http1(true)` additionally means the gRPC port
   serves HTTP/1.1 requests from any peer that clears the same handshake.

2. **Abuse of the NVSSVT scan launcher**:
   `RackManagerV2.StartSystemValidation` drives `nvssvt_server.py` over
   plaintext HTTP at `127.0.0.1:8000`. The launcher implements no
   authentication, authorization, or request-origin check of its own. The
   deployment supplies that boundary instead: the launcher runs as a sidecar
   bound to loopback in the API server pod and is published on no Service, so
   pod membership is what distinguishes an authorized caller from any other.
   A workload that obtains pod reachability — an additional container in the
   pod, `kubectl exec` or `port-forward` against it, code execution in either
   container, or a deployment that rebinds the launcher off loopback — can
   start scans against production DUTs, read any run's status, and cause
   subprocesses to be spawned in the sidecar at whatever privilege the
   deployment leaves it with.
   What such a caller can choose about how the scan runs is narrow but not
   empty. The request model accepts only the DUT's addresses and credentials
   and a `quallevel`, and rejects every other key with a 422, so the NVSSVT
   options RMS does not drive are not reachable through this API. `quallevel`
   is the exception: the launcher validates only its shape, so a caller inside
   the pod can request any level matching the pattern instead of the `NICo`
   level RMS sends.
   Nor is the scan configurable from the RPC side: the proto request still carries a
   `config_override` field, but it is absent from both `StartScanFields` and
   `LaunchRequestBody`, and `StartSystemValidation` rejects a non-empty value
   rather than ignoring it. What remains is the choice of target: scans act on
   BMC and host endpoints named in the request using credentials carried in the
   request, which RMS does not tie to the caller's identity.
   The sidecar is disabled by default (`nvssvt.enabled: false`), which bounds
   this surface to deployments that opt in.

3. **Credential exposure through RPC transport, logs, or operator tooling**:
   Node credentials are passed in gRPC requests and retained in memory for BMC,
   Redfish, NVUE, SSH, SFTP, and NVSSVT calls. RMS uses `SecretString` for
   in-memory password storage and redacts password-rotation errors, signed-URL
   credentials, and NVSSVT launch structs in `Debug` output. Two paths still
   handle plaintext: `StartScanFields` and `LaunchRequestBody` hold BMC and
   host-OS passwords as plain `String` (redacted in `Debug` but not zeroized or
   wrapped in `secrecy`), and those passwords cross the pod loopback
   **unencrypted** as JSON. They do not reach the NVSSVT process's argument
   vector: the launcher writes them to a `0600` per-run `dut_config.yaml` under
   a `0700` subdirectory and passes `--dutconfig`, so they are not published in
   `/proc/<pid>/cmdline` to everything sharing the PID namespace, and the file
   is removed once the run ends. The file is still readable by anything running
   as the launcher's uid — which, on the assumption below that nothing in this
   repository constrains the sidecar's runtime identity, is root — so it
   narrows the exposure window and the audience rather than eliminating
   either. The launcher also returns up to 4 KB of raw NVSSVT stdout/stderr in
   its `error` field.
   RMS keeps that tail in memory on the job — in `result_json`, and on a failed
   run as the job's failure message too — and serves it back through
   `GetJobStatus`, so whatever the scanner wrote to its own logs becomes
   caller-visible. Nothing of it is written to PostgreSQL, but a failed job is
   not contained to the RPC either: `log_terminal` records the failure message
   at `INFO`, so the tail lands in the pod's logs at the default level and in
   OTLP trace export when tracing is configured. Callers must protect gRPC
   traffic with mTLS and avoid collecting raw request payloads or crash
   artifacts, and operators should treat RMS logs and traces as carrying
   scanner output rather than assuming only debug levels do.

4. **Malicious or tampered firmware artifact staging, including SSRF**:
   Firmware update and firmware-object flows read local files from the
   `[workflows] firmware_dir` directory and can cache artifacts from local
   paths, `file:` URLs, or HTTP(S) locations listed in firmware-object
   configuration JSON such as `AddFirmwareObjectRequest.config_json` and
   `ApplyFirmwareObjectFromJsonRequest.config_json`. The inline switch-image
   path is a further entry point of the same kind: the manifest in
   `ApplySwitchSystemImageRequest.config_json`, with its `access_token`, is
   handed to `prepare_switch_apply` and materialized by the same downloader
   under the same digest and host policies. Because the download
   target is caller-supplied, the request originates from inside the cluster,
   and `artifact_allow_private_targets` defaults to `true`, an authenticated
   caller can direct RMS at loopback, link-local, RFC1918, or metadata-service
   addresses (CWE-918). Manifest `Location` fields likewise steer which local
   artifact paths are applied. RMS canonicalizes local firmware paths under the
   firmware directory, validates artifact filenames and firmware object IDs,
   disables automatic redirects and follows at most 10 hops manually, pins
   token-bearing requests and each of their redirect hops to the original HTTPS
   origin so a JFrog token cannot leak cross-origin, and compares received size
   to `Content-Length` when present. That pinning is a credential-protection
   measure and not a general redirect control: an unauthenticated download is
   checked only for an `http`/`https` scheme, so a server can redirect it to an
   unrelated origin or downgrade it from HTTPS to HTTP. What constrains those
   hops is the hop cap plus `artifact_https_hosts` and
   `artifact_allow_private_targets`, which are screened on every hop but
   default off. Catalog SHA-256 digests are verified when
   present, and `[workflows] artifact_require_sha256` can require one, but it
   defaults to `false`. The optional `artifact_https_hosts` allow-list and
   `artifact_allow_private_targets = false` close the SSRF and unexpected-origin
   cases. Both default off for compatibility; set them to protect against
   server-side request forgery (CWE-918).
   RMS does not verify signatures at cache time, so artifact source control,
   release approval, image signing, repository access control, and device-side
   firmware verification remain critical.

5. **Compromised or spoofed management endpoints**:
   RMS communicates with BMCs and switches over Redfish/NVUE HTTP(S), SSH/SFTP,
   and NMX-C gRPC. BMC/Redfish uses HTTPS with Basic auth; with
   `[bmc] insecure_bmc = true` (historical default) RMS skips BMC server
   certificate verification because current deployments typically use
   self-signed BMC certificates. Secure NVUE validates the switch server
   certificate, but with `[switches] insecure_switch = true` NVUE remains
   encrypted while using no client certificate and authenticating no server
   certificate, so an active man-in-the-middle can intercept it, and NMX-C
   falls back to plaintext HTTP with no transport confidentiality in that mode.
   On the SSH side the posture is split:
   `crates/rackmanagementservice/src/transport/ssh/client.rs` returns
   `Ok(true)` from `check_server_key` for every host key, while
   `crates/rust_nvfwupd/src/ssh_transport.rs` implements `Strict`,
   `TrustOnFirstUse`, and `InsecureAcceptAny` host-key modes against a
   `known_hosts` file — but RMS picks the mode in code, not by configuration:
   out-of-band BMC targets get `Disabled` with no `known_hosts` file, and only
   in-band host targets get `TrustOnFirstUse`. That covers GB200 trays and the
   VR NVL72 LINKX paths, which reuse the same `compute_gb200_nvidia` host
   target config. For those, a TOFU store written into the container's
   ephemeral layer re-arms trust on restart. A malicious endpoint or
   man-in-the-middle on the management network could therefore return
   misleading inventory, job status, or action responses, or capture management
   credentials. Device-controlled response bodies are a related input surface:
   the Redfish client stack, collection fan-out, redirect handling, and
   NVUE/NVOS status and error strings all feed RMS state machines, and several
   decisions (install completion, identical-version skip, "already insecure"
   reporting) are driven by device-supplied text.

6. **Switch, fabric, and configuration-layer command abuse**:
   Switch firmware, system image, fabric manager, certificate bootstrap, and
   password-rotation flows use privileged switch host credentials to run NVUE
   actions and SSH/SFTP transfers. RMS constrains filenames, validates target
   switch IPs for some fabric flows, shell-quotes constructed remote paths, and
   reserves switch identities through `switch_scope`'s normalized `JobScope`
   aliases during fabric configuration, firmware, and credential recovery — but
   endpoint-only admission cannot identify unobserved aliases of the same
   switch, so two names for one device can in principle be driven concurrently.
   An authenticated RMS client can also request operations that intentionally
   modify switch state. The configuration layer widens this: the deployment-
   supplied fabric layout catalog in `[workflows.fabric_layout]` of
   `config.toml` decides which physical interfaces are driven
   up or down and which NMX-C controller settings are written, and the
   `hardware-profiles/v1/*.yaml` profiles decide which Redfish paths receive
   firmware, in what stage order, with which multipart `Targets` and
   `oem_parameters`, and which vendor update-service settings accompany them.
   Forced downgrade is not among the profile's decisions: it follows the
   request's `force_update` flag unless a profile or `special_json` names
   `ForceUpdate` explicitly, which no shipped profile does, so in practice an
   authenticated RPC caller makes that choice. Treat write
   access to these RPCs, to the layout catalog, and to the profile YAMLs as
   equivalent to access to the underlying switch and BMC administration planes.

7. **Excess privilege and weak isolation of the RMS workload**:
   Neither the release stage of `Dockerfile` nor `docker/nvssvt/Dockerfile`
   declares a `USER`, and `helm/templates/api-server-deployment.yaml` sets no
   `securityContext`, `runAsNonRoot`, `runAsUser`, `allowPrivilegeEscalation`,
   `readOnlyRootFilesystem`, or capability drop for either the `rms-api-server`
   container or the `nvssvt-server` sidecar, with no values.yaml knob to supply
   one. Nothing in this repository therefore constrains the runtime identity or
   capability set of either container: the effective uid is whatever the base
   images leave in place (`debian:bookworm-slim` for the release stage,
   `python:3.12-slim` for the sidecar), and the capability set and root
   filesystem mode are whatever the cluster applies by default. Unless the
   base-image metadata and any admission-time mutation have been verified for a
   given deployment, assume both containers run as uid 0 with the cluster's
   default capability set and a writable root filesystem. On that assumption,
   any memory-safety, deserialization, command-construction, or path-handling
   defect elsewhere in this threat model lands with root in the container, with
   read access to mounted TLS keys, database credentials, and switch
   certificate material, and with write access to the firmware hostPath.
   Enabling the NVSSVT sidecar adds a second container under the same
   unconstrained privilege posture in the same pod, one that spawns
   subprocesses on request from an unauthenticated loopback API, so the two
   containers' blast radii compose.

8. **Resource exhaustion through firmware downloads, scans, and job workflows**:
   Firmware-object download tasks write artifacts under the
   `[workflows] firmware_dir` directory without an RMS-level per-caller or
   aggregate disk quota. `validate_download_size` rejects zero-byte downloads
   and detects mismatches when `Content-Length` is present, but a server that
   omits `Content-Length` can still stream a large response until the request
   timeout, available memory, or backing filesystem stops it. Firmware and
   fabric jobs are serialized per rack/node and switch scope in
   `crates/rackmanagementservice/src/orchestrator/job_tracker.rs`; terminal jobs
   are retained for `[workflows] terminal_job_ttl_seconds` (default 24 hours),
   evicted by a periodic reaper, and capped by `[workflows] max_tracked_jobs`.
   NVSSVT scans add a long-lived per-DUT job plus a polling worker per node and
   a run directory in the sidecar, bounded only by the launcher's own
   `NVSSVT_MAX_RETAINED_RUNS` (default 12) and `NVSSVT_MIN_RUN_AGE_SECONDS`
   (default 3600) retention, which never deletes a reserved or still-running
   directory. High-volume or long-running activity can still consume disk,
   memory, network, and worker capacity unless the deployment supplies storage
   quotas, monitoring, and operational concurrency limits.

9. **Metrics and build metadata exposure**:
   `/metrics` exposes service metrics, fabric reconciliation timing scopes, the
   `rms_api_config` TLS-mode label, and build labels including Git SHA and
   version information, on a dedicated HTTP listener (`[metrics] port`, default
   8802) that is separate from the mTLS-protected gRPC port. The listener is
   plaintext by default, and enabling `[metrics] tls = true` provides
   server-only TLS with no client authentication, so network reachability is the
   effective access control. Overly broad exposure can help attackers
   fingerprint the service, learn whether it is running in `insecure` mode, and
   enumerate active RPC methods, fabric workflow activity, or status patterns.

10. **Persistence and data-retention failures**:
    If both `[postgres] db_url` and the `DATABASE_URL` override are missing, RMS
    falls back to an in-memory backend and loses firmware-object catalog and
    apply-history state on restart. If PostgreSQL credentials or TLS
    configuration are mismanaged, metadata can be unavailable or exposed. Helm
    deployments should use managed PostgreSQL credentials from Kubernetes
    Secrets or ESO and set `database.sslMode` according to the environment's
    database security requirements. Note that `dropDatabaseOnUninstall`
    defaults to `true`.

### Critical Security Assumptions

- **`redfish_test_support` is test-only and out of production scope**: the
  workspace member provides Redfish simulator fixtures for tests and benchmarks
  and is only consumed as a dev-dependency. Findings isolated to that crate are
  not production RMS vulnerabilities unless they affect release confidence or
  the deployed binaries.
- **mTLS is the production authentication boundary and `[tls] ca` is the
  authorization boundary**: RMS does not implement application-level users,
  roles, or per-RPC authorization. Any certificate chaining to `[tls] ca` is
  trusted for every RPC, so **the CA named there is required to be dedicated to
  RMS and its clients**, with issuance from it controlled as tightly as rack
  operator access. Pointing `[tls] ca` at an organization-wide or cluster-wide
  issuer extends power, firmware, factory-reset, and credential-rotation
  authority to every workload holding a certificate from that issuer, and RMS
  cannot detect that its trust root is broader than intended. Production callers
  are assumed to be authenticated and authorized before they can reach the RMS
  gRPC listener, on a management network restricted to trusted services and
  operators. See
  [Deployment Prerequisites: The inbound CA is the authorization boundary](docs/deployment/prerequisites.md#the-inbound-ca-is-the-authorization-boundary).
- **Client-certificate revocation is handled outside RMS**: the client CA root
  is read once at bind time and never reloaded, and RMS consults no CRL or OCSP
  responder. Revoking a client identity is assumed to be an out-of-band
  operation followed by a restart; only the server's own leaf rotates in place.
- **`[tls] insecure = true` is development-only**: plaintext gRPC is assumed to
  run only on local or isolated test networks where all clients are trusted.
- **The pod boundary is the NVSSVT launcher's access control**: the launcher API
  implements no authentication, by design rather than by omission — it is
  deployed as a loopback-bound sidecar with no Service, so pod membership is the
  access-control predicate. RMS assumes nothing other than the RMS container can
  reach `127.0.0.1:8000`, that no additional containers are injected into the
  API server pod, that `kubectl exec` / `port-forward` on that pod is restricted
  to authorized operators, and that no deployment rebinds uvicorn to a
  non-loopback address or publishes port 8000. This is the management-network
  trust assumption relocated to the pod, and it is load-bearing in the same way.
  It is narrowed, not replaced, by the launcher's request model: a caller that
  does reach the port can start a scan against a DUT it names and pick the
  qualification level, but cannot select the NVSSVT behaviour RMS does not
  drive.
- **System-validation callers are entitled to the DUTs they name**: RMS does not
  verify that a `StartSystemValidation` caller owns the BMC and host endpoints
  it supplies, that the supplied credentials belong to it, or that the DUT is in
  a state where scanning is safe. Scans run against whatever endpoints the
  request names, with the credentials the request carries, at the single
  qualification profile RMS pins. Treat access to this RPC as equivalent
  to access to the DUT administration plane, in the same way switch RPC access
  is treated as equivalent to switch administration.
- **The management network is trusted and segmented**: BMC, switch, Redfish,
  NVUE, SSH/SFTP, and NMX-C endpoints are assumed reachable only from trusted
  infrastructure. SSH host-key verification is not enforced on RMS's own SSH
  transport at all, and the `rust_nvfwupd` mode is fixed in RMS code rather
  than configured — disabled for out-of-band BMC targets, trust-on-first-use
  for in-band host targets, GB200 and VR NVL72 LINKX alike — so host identity
  is assumed to come from network controls, and no deployment setting can
  substitute for them.
- **BMC endpoint identity relies on management-network controls unless verification is enabled**:
  BMC/Redfish remains HTTPS. With `[bmc] insecure_bmc = true` (historical
  default), RMS does not validate BMC server certificates. Set
  `[bmc] insecure_bmc = false` after BMC certificates are CA-verifiable. Client
  endpoint request fields cannot change this; it is an RMS-owned BMC-only policy.
- **Devices report their own state honestly**: RMS bounds and redacts NVUE
  response bodies and leaves Redfish bodies unbounded, and install completion,
  identical-version skip, readiness, fault, and "already insecure" decisions
  are derived from device-supplied status text and JSON. RMS assumes a device
  does not deliberately lie about them.
- **Firmware artifacts are approved before RMS applies them**: RMS validates
  paths, filenames, object IDs, basic transfer size, and the redirect origin of
  token-bearing downloads only, and can
  authenticate repository downloads with a caller-supplied JFrog token. Catalog
  SHA-256 digests are verified when present and can be required with
  `artifact_require_sha256` (default `false`). The HTTP(S) host allow-list and
  private-target rejection default off. RMS assumes release, signing, artifact
  repository, NVFWUPD, BMC, switch, or hardware mechanisms establish firmware
  authenticity and target compatibility, because RMS does not independently
  enforce signatures.
- **Configuration catalogs are trusted input, but not all from the same
  author**: `config.toml`, including its `[workflows.fabric_layout]` catalog, is
  assumed to be authored and reviewed by authorized operators. The hardware
  profiles are assumed to be trustworthy for a different reason: by default
  they are compiled into the binary from `hardware-profiles/v1/*.yaml`, so they
  carry the trust of the build pipeline rather than of the deployment, and they
  become deployment-supplied only when `[workflows] hardware_profiles_dir`
  overrides them. RMS validates the shape of both after parsing and rejects
  ambiguous selectors, but neither is size-bounded as read: the 2 MiB
  `MAX_CATALOG_BYTES` applies only to the fabric catalog, and only to a
  re-serialization of it after parsing. RMS does not treat the contents as
  adversarial: they determine which Redfish paths receive firmware, which
  multipart and OEM parameters are sent, and which switch interfaces are driven
  up or down.
- **The container runtime supplies the privilege boundary RMS does not**: RMS
  ships no `USER` and the chart ships no `securityContext`, so the deployment is
  assumed to impose non-root execution, capability drops, a read-only root
  filesystem, seccomp/AppArmor, and Pod Security Standards externally if those
  properties are required. The shipped manifests are not pre-adapted to them: a
  read-only root filesystem in particular needs writable volumes supplied at
  the NVSSVT sidecar's `/app/api_runs` and at the `known_hosts` path
  trust-on-first-use writes, neither of which the chart mounts.
- **Resource limits are supplied by deployment infrastructure**: RMS assumes
  Kubernetes, hostPath/storage configuration, monitoring, and operational
  process constrain firmware-cache growth, high-volume artifact downloads,
  NVSSVT run-directory growth, and long-running job volume.
- **Kubernetes Secrets and host paths are protected**: TLS keys, database
  credentials, switch certificates, client certificates, image pull secrets, and
  the `[workflows] firmware_dir`/hostPath contents are assumed accessible only to
  the RMS workload and authorized operators.
- **PostgreSQL is secured and backed up when persistence matters**: RMS assumes
  the database enforces access control, transport security, durability, and
  backup/restore policy. The in-memory backend is not a durable production
  persistence mode.
- **Container and image supply chain are controlled**: the runtime image, the
  bundled `nvfwupd` binary, `ipmitool`, the NVSSVT PyInstaller release bundle
  extracted into the sidecar image from `docker/nvssvt/libs/`, the Helm chart,
  and released build artifacts are assumed to come from trusted NVIDIA build and
  promotion pipelines.
- **Downstream devices enforce operation safety**: RMS orchestrates device
  actions, but BMCs, switches, NVUE, NMX-C, NVSSVT, Redfish services, and device
  firmware are assumed to enforce their own command semantics, package checks,
  and final safety interlocks.

## Deployment Guidance

- Keep Helm defaults that enable mTLS unless deploying to a local development
  environment. Do not expose an insecure RMS listener on shared, staging, or
  production networks.
- Treat the client CA as the sole authorization boundary for the gRPC API. Issue
  client certificates narrowly, keep them short-lived, and plan for restart-based
  revocation; `apiServer.tls.certReloadIntervalSeconds` rotates only the gRPC
  listener's own leaf.
- Leave `nvssvt.enabled: false` unless system validation is required. When it is
  enabled, restrict `exec` and `port-forward` on the API server pod, do not add
  untrusted containers to it, do not rebind the launcher off loopback or publish
  a Service for port 8000, and treat `StartSystemValidation` callers as trusted
  to name the DUTs a scan runs against and to supply their credentials. They
  cannot drive NVSSVT configuration: RMS fixes the qualification level and
  refuses a non-empty `config_override`.
  Tune `NVSSVT_MAX_RETAINED_RUNS` and `NVSSVT_MIN_RUN_AGE_SECONDS` to the
  retention the site wants for scan artifacts. The chart exposes no key for
  either; `nvssvt` carries only `enabled`, `image`, and `resources`, so
  changing them means patching the sidecar's container spec.
- Supply a pod and container `securityContext` externally (non-root UID,
  `allowPrivilegeEscalation: false`, dropped capabilities, read-only root
  filesystem) via a Pod Security Standard, admission policy, or a patched chart,
  since neither image sets a `USER`. Mount writable volumes before enforcing a
  read-only root filesystem, or it will break working paths. The NVSSVT sidecar
  derives its run root from the script location and creates run directories
  under `/app/api_runs` in its own root filesystem, and the chart gives that
  container no `volumeMounts` at all, so once the root filesystem is read-only
  `POST /runs` fails outright. The `rust_nvfwupd` trust-on-first-use mode
  writes `$HOME/.ssh/known_hosts` and creates the parent directory on first
  contact with a host. Give each an
  `emptyDir` or a PersistentVolume first; for `known_hosts`, persistent storage
  is what makes TOFU meaningful anyway.
- Store API server TLS material, database credentials, switch certificate
  material, and NMX-C client certificates in Kubernetes Secrets or an approved
  external secret manager. Use `[switches] insecure_switch` /
  `apiServer.insecureSwitch` only for lab or bootstrap cases where switch mTLS
  must be bypassed. In this mode, `ConfigureSwitchCertificate` unsets switch
  service mTLS mode over SSH instead of installing certificate material. Do not
  commit site-specific secret values in Helm overrides.
- Restrict network reachability to the gRPC port (default 8801) and the dedicated
  `/metrics` port (default 8802) to trusted clients and monitoring systems. The
  metrics listener does not require client authentication even when
  `[metrics] tls` is enabled, and it does not participate in certificate
  reload. Where `[metrics] tls = true` and certificates are renewed
  automatically, restart the pod on renewal or scrapers will fail
  verification once the startup certificate expires.
- Restrict the `[workflows] firmware_dir` directory and any hostPath backing it
  to authorized operators and the RMS workload. Treat write access to that
  directory as a firmware-update privilege.
- Treat the fabric layout catalog and the hardware profiles as privileged
  configuration, and review changes to them with the same rigor as code. They
  are protected in different places. The layout catalog is not a separate file:
  it is the `[workflows.fabric_layout]` table of `config.toml`, carried in the
  `rms-api-config` ConfigMap, so write access to that one ConfigMap is write
  access to the catalog along with every other RMS setting. The hardware
  profiles are compiled into the binary, so by default there is no ConfigMap to
  protect — the controls are code review on `hardware-profiles/v1/*.yaml` and
  the integrity of the build and image supply chain.
- Leave `[workflows] hardware_profiles_dir` unset unless a deployment genuinely
  needs profiles the shipped image does not carry. Setting it replaces the
  built-in catalog entirely and makes firmware targeting a runtime input, so
  the directory and anything backing it — ConfigMap, Secret, or hostPath — need
  the same access control as `[workflows] firmware_dir`. Profile files are read
  without a size limit, so also treat the directory as a startup-time
  availability dependency.
- Configure storage quotas, free-space monitoring, and alerting for the firmware
  cache, any hostPath that backs it, and the NVSSVT sidecar's `api_runs`
  directory. Treat artifact download volume and job count as operational
  capacity controls. `api_runs` has no chart knob beyond `nvssvt.resources`:
  with no volume mounted there it consumes the container's writable layer, so
  an `ephemeral-storage` limit is the only bound available without patching
  the sidecar spec.
- Treat firmware-object URLs and local artifact paths as trusted operator input.
  Prefer approved internal artifact repositories and restrict who can create
  firmware objects. To refuse unpinned HTTP(S) catalogs, set
  `[workflows] artifact_require_sha256 = true` (Helm:
  `apiServer.artifactRequireSha256`). To refuse unexpected HTTP(S) origins and
  close the SSRF path, enable `[workflows] artifact_https_hosts` and
  `artifact_allow_private_targets = false` (Helm: `apiServer.artifactHttpsHosts`,
  `artifactAllowPrivateTargets`). Those keys default to unrestricted downloads.
  See
  [Configuring RMS: Artifact download policy](docs/configuration/configuring-rms.md#artifact-download-policy).
- Do not plan on configuring SSH host-key verification: RMS fixes the mode in
  code for each path and exposes no key for it, so keep SSH and SFTP to a
  segmented management network. The one part a deployment does control is
  whether the trust-on-first-use store survives: in-band host targets — GB200
  trays and VR NVL72 LINKX, which share the same host target config — learn
  keys into `$HOME/.ssh/known_hosts` in the API server container, so without
  persistent storage mounted there every restart re-learns whatever key it is
  offered and the mode stops detecting substitution.
- Use PostgreSQL with TLS and managed credentials for any deployment where
  firmware object state or apply history must survive restarts, and review
  `dropDatabaseOnUninstall` before uninstalling a release.
- Treat device endpoint credentials supplied through gRPC as sensitive. Avoid
  logging raw protobuf requests or storing unredacted request captures. NVSSVT
  scan credentials do not appear on the sidecar's process command line — the
  launcher passes them in a `0600` `dut_config.yaml` through `--dutconfig` —
  but that file is readable by anything running as the launcher's uid for as
  long as the scan does.

## Out of Scope

The following are normally outside the RMS vulnerability boundary unless they
also bypass an RMS trust boundary:

- Reports that require intentionally running RMS with `insecure = true` on an
  untrusted network contrary to deployment guidance
- Attacks requiring administrator access to Kubernetes Secrets, the RMS hostPath
  firmware directory, or the PostgreSQL administrator account
- Attacks that require the attacker to already hold a valid client certificate
  chaining to `[tls] ca`, where the only impact is use of a documented RPC for
  its documented purpose
- Reports against the NVSSVT launcher API that require the reporter to place
  their own workload inside the RMS pod, or that assume the launcher is reachable
  off-loopback contrary to deployment guidance
- Malicious firmware packages that are accepted by the authorized firmware
  release/signing process and by the target device's own verification logic
- Malicious fabric layout catalogs or hardware profiles supplied by an authorized
  operator
- Compromise of BMC, switch, NMX-C, NVSSVT, PostgreSQL, NGC, or Kubernetes
  control-plane components without an RMS-specific boundary bypass
- Vulnerabilities isolated to `redfish_test_support` test fixtures unless they
  affect production release confidence or the deployed RMS / `rust_nvfwupd`
  binaries
