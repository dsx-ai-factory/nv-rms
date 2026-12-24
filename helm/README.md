# Rack Manager Helm Chart

Helm chart for deploying Rack Management Service (RMS) on Kubernetes: API server
and optional in-cluster PostgreSQL or external PostgreSQL. The API server
applies embedded sqlx database migrations automatically on startup.

## Versioning

RMS ships as this chart, so the chart version is the RMS release version
without the `v`, as a plain `MAJOR.MINOR.PATCH` in `Chart.yaml`. Published
chart versions never change.

- The API server image defaults to the chart's `appVersion`, which is set when
  the chart is published; `global.image.tag` (or per-component
  `apiServer.image.tag`) overrides it.
- Earlier charts used independent `2.x` versions. They sort above every `0.x`
  version, so install an exact version.
- Helm and Argo CD skip prereleases unless you ask for an exact version, pass
  `--devel`, or use a range ending in `-0`.
- The artifact is named `rack-manager-<version>.tgz`.

## Chart components

| Component          | Description                                                                        |
| ------------------ | ---------------------------------------------------------------------------------- |
| **RMS API Server** | gRPC API for rack management (default port 8801); runs sqlx migrations on startup. |
| **PostgreSQL**     | Optional in-cluster Postgres or external PostgreSQL.                               |
| **NVSSVT**         | Optional scan launcher (`nvssvt.enabled`), run as a sidecar in the API server pod so RMS reaches it on `127.0.0.1`. |

### NVSSVT sidecar

`StartSystemValidation` drives NVSSVT's launcher API. RMS expects it on
loopback, so the chart runs it as a second container in the API server pod
rather than as its own Deployment -- containers in a pod share a network
namespace, and no Service or cross-pod networking is involved. RMS always
targets the launcher at `127.0.0.1:8000`; there is no `config.toml` setting
for it.

It is off by default because the image is site-specific. Build the image
from the NVSSVT release bundles with `docker/nvssvt/Dockerfile` (see
[Build the NVSSVT sidecar image](../docs/deployment/kubernetes.md#build-the-nvssvt-sidecar-image)),
then enable it with an image the cluster can pull:

```yaml
nvssvt:
  enabled: true
  image:
    repository: <registry>/nvssvt-server
    tag: <tag>
```

With `nvssvt.enabled: false`, RMS starts normally and only
`StartSystemValidation` is affected: each node's scan fails to launch with
an unreachable-launcher error, reported in that node's `NodeOperationResult`
rather than failing the RPC itself.

## Prerequisites

- **Kubernetes** cluster (1.24+)
- **Helm** 3.x
- **NGC** account and API key (for pulling the chart and images from NGC)

For the default **external database** mode:

- PostgreSQL cluster reachable at `database.host`; RMS database and user provisioned on that cluster
- DB credentials: External Secrets Operator with a `ClusterSecretStore`, or a pre-created secret (see `database.credentialsSecret`)
- API server TLS: server certificate, key, and client CA for mTLS (via `apiServer.tls.existingSecret` or `--set-file`; see [Configuration](#configuration))

## Install from NGC

Replace `<NGC_TOKEN>` with your [NGC API key](https://ngc.nvidia.com/setup/api-key)
and `<CHART_VERSION>` with the chart version (e.g. `X.Y.Z`). A chart from NGC
deploys the RMS image it was published with, so it needs no image tag:

```bash
helm pull https://helm.ngc.nvidia.com/0837451325059433/rms-dev/charts/rack-manager-<CHART_VERSION>.tgz \
  --username='$oauthtoken' \
  --password='<NGC_TOKEN>'
```

This creates `rack-manager-<CHART_VERSION>.tgz` in the current directory.

> **Note:** `helm pull` is the Helm 3 command to download charts.

Install with a dedicated namespace (recommended):

```bash
helm install rack ./rack-manager-<CHART_VERSION>.tgz \
  -n rack-manager --create-namespace
```

With a custom values file:

```bash
helm install rack ./rack-manager-<CHART_VERSION>.tgz \
  -f my-values.yaml \
  -n rack-manager --create-namespace
```

Verify:

```bash
helm list -n rack-manager
kubectl get pods -n rack-manager -l app.kubernetes.io/name=rack-manager
```

To install from a local checkout of this chart instead, set `<APP_TAG>` to an
RMS image tag, because a local checkout has no `appVersion`:

```bash
cd helm
helm install rack . \
  -f my-values.yaml \
  --set global.image.tag=<APP_TAG> \
  -n rack-manager --create-namespace
```

Or from the repository root:

```bash
helm install rack ./helm \
  -f my-values.yaml \
  --set global.image.tag=<APP_TAG> \
  -n rack-manager --create-namespace
```

### Manual install on local k3s

Local **k3s** clusters often deploy RMS via ArgoCD (which supplies
`ngc-dcim-imagepullsecret`). For a **manual** `helm install`, create a short
override file locally (do not commit it unless your site standardizes on the
name). Some environments distribute **`imagepullsecret`** via ESO; the chart
default leaves `global.imagePullSecrets` empty.

`helm/examples/overrides/local-dev-values.yaml` (layer with `-f`; do not commit unless
your site standardizes on the name):

```yaml
databaseMode: memory

global:
  imagePullSecrets:
    - name: imagepullsecret

apiServer:
  environmentPath: local-dev
  allowInsecure: true
  insecureSwitch: true
  clientTlsCertificates: []
  switchCertCertificates: []
  defaultSwitchDomain: ""
  tls:
    enabled: false
```

See [INSECURE_SWITCH_TESTING.md](INSECURE_SWITCH_TESTING.md) for `insecureSwitch`
test cases. For insecure switch only, use `helm/examples/overrides/switch-insecure-values.yaml`;
for full local k3s, use [local-dev-values.yaml](./examples/overrides/local-dev-values.yaml).

Install or upgrade:

```bash
helm upgrade --install rack ./helm \
  -f helm/values.yaml \
  -f helm/examples/overrides/local-dev-values.yaml \
  --set global.image.tag=<APP_TAG> \
  -n rack-manager --create-namespace
```

Use a tag that exists in NGC. Older releases have only full git-describe tags
(e.g. `v0.8.0-rc4-0-g76cf66d`), while newer releases use the release name.
Confirm the secret exists:
`kubectl get secret -n rack-manager imagepullsecret`.

Equivalent one-liner without a file:

```bash
helm upgrade --install rack ./helm \
  -f helm/values.yaml \
  --set-json 'global.imagePullSecrets=[{"name":"imagepullsecret"}]' \
  --set global.image.tag=<APP_TAG> \
  -n rack-manager --create-namespace
```

## Upgrade

### Different application image

Each chart deploys the RMS image it was published with, so upgrade to another
build's chart to change the image. A release that sets `global.image.tag` or
`apiServer.image.tag` keeps that image instead, because Helm reuses earlier
values when you upgrade without values or with `--reuse-values`. To clear both,
pass your install values again (for example `-f my-values.yaml`) together with
`--set global.image.tag= --set apiServer.image.tag=`. An upgrade that passes any
values uses only those, so leaving out your install values resets them. To run a
different image with the same chart anyway, set `NEW_TAG` to that RMS image tag:

```bash
helm upgrade rack ./rack-manager-<CHART_VERSION>.tgz -n rack-manager \
  --set global.image.tag=$NEW_TAG
```

Per-component override remains available:

```bash
helm upgrade rack ./rack-manager-<CHART_VERSION>.tgz -n rack-manager \
  --set apiServer.image.tag=$NEW_TAG
```

### Values file

Use a file such as `upgrade-values.yaml`:

```yaml
global:
  image:
    tag: <NEW_TAG>
```

Or set the tag on the API server only:

```yaml
apiServer:
  image:
    tag: <NEW_TAG>
```

Then run:

```bash
helm upgrade rack ./rack-manager-<CHART_VERSION>.tgz -f upgrade-values.yaml -n rack-manager
```

If you already use a values file for install, pass it first so other settings are preserved:

```bash
helm upgrade rack ./rack-manager-<CHART_VERSION>.tgz -f my-values.yaml -f upgrade-values.yaml -n rack-manager
```

After upgrade, the API server rolls to the new image and applies any pending sqlx
migrations on startup. If pods do not roll automatically:

```bash
kubectl rollout restart deployment/rms-api-server -n rack-manager
```

This is a one-time step. Later upgrades can use `--reuse-values` as usual.

Helm's default five-minute wait is shorter than the chart's 330-second Pod
termination grace. Upgrades using `--wait` or `--atomic` should set
`--timeout 10m`. If `apiServer.terminationGracePeriodSeconds` is increased,
choose a timeout above that value with additional image-pull and startup
margin.

## Configuration

Key sections in `values.yaml`:

| Section                     | Purpose                                                                       |
| --------------------------- | ----------------------------------------------------------------------------- |
| `global.image`              | Shared RMS API image tag and pull policy.                                     |
| `apiServer`                 | Image, replicas, port (8801), TLS, firmware path.                             |
| `certificates`              | Opt-in cert-manager `Certificate` resources for API server and switch mTLS.   |
| `database`                  | Host, port, DB name, `credentialsSecret`, `credentialsSecretKeys`, `sslMode`. |
| `databaseMode`              | `external` (default), `standalone`, or `memory` (in-memory, dev/test).        |
| `postgres`                  | Standalone Postgres configuration (for `databaseMode: "standalone"`).         |
| `rmsPostgres`               | ExternalSecret (ESO) and optional patch for external PostgreSQL.              |
| `dropDatabaseOnUninstall`   | If `true`, a pre-delete hook drops the release DB on uninstall.               |

### Standalone Postgres credentials

`databaseMode: standalone` with `postgres.enabled: true` runs the chart's own
Postgres StatefulSet. That database is published cluster-wide on a ClusterIP
Service and the chart ships no NetworkPolicy, so it authenticates every
connection with `scram-sha-256` — the password in the credentials Secret is what
keeps other workloads out, not a network boundary.

A credential is therefore required, and rendering fails without one. Supply it
with `postgres.auth.existingSecret` (preferred — the password stays out of your
values files) or `postgres.auth.password`:

```yaml
databaseMode: standalone
postgres:
  enabled: true
  auth:
    username: rms
    existingSecret: site-postgres-credentials
```

The Secret must carry `username`, `password`, and `POSTGRES_PASSWORD` keys.

> **Note — upgrading an existing standalone install**
>
> What matters is how the data directory was initialised, not which chart
> version is installed now. The authentication method is baked into
> `pg_hba.conf` when the data directory is first initialised, and the PVC
> survives `helm uninstall`, so upgrading the chart does **not** change it for
> an existing install; that file is the only reliable way to tell. If it still
> uses `trust`, either reinitialise the volume or edit it in place:
>
> ```bash
> kubectl exec -n <namespace> <postgres-pod> -- \
>   sed -i 's/\btrust$/scram-sha-256/' /var/lib/postgresql/data/pg_hba.conf
> kubectl exec -n <namespace> <postgres-pod> -- \
>   psql -U <admin-user> -d postgres -c "SELECT pg_reload_conf();"
> ```
>
> Set the role's password first (`ALTER USER <user> PASSWORD '<password>';`) to
> match the credentials Secret, or the API server loses access on reload.

All RMS runtime configuration is delivered through a TOML file. The chart renders
it from `apiServer.*` values into a ConfigMap (`rms-api-config`) and mounts it
read-only at `/etc/rms/config.toml`; the binary reads that path by default. The
database connection string is the only runtime override: it is built from the
Secret-backed credentials and injected as the `DATABASE_URL` environment variable,
which supersedes the (empty) `[postgres] db_url` in the ConfigMap so the password
never lands in a ConfigMap. Because RMS reads the file once at startup, the
Deployment carries a `checksum/config` annotation so config changes trigger a
rollout.

Beyond the top-level `port`, the rendered `config.toml` groups keys into sections
matching the Rust config structs: `[metrics]`, `[tls]`, `[switches]`, `[bmc]`,
`[postgres]`, `[workflows]`, `[logging]`, and `[tracing]`.

By default, `apiServer.allowInsecure` is `false` and `apiServer.tls.enabled` is `true`.
The RMS binary requires mTLS (server cert/key plus client CA) unless `insecure` is set
(via `apiServer.allowInsecure: true`). A bare install therefore needs TLS material in
your values or via `--set-file`; see the site and insecure-mode examples below.

`apiServer` also supports:

- `switchCertCertificates` / `switchCertRoot` — switch-side cert material (config.toml `[switches] switch_cert_root`)
- `clientTlsCertificates` / `clientTlsRoot` - required RMS client mTLS for switch `nvue_api`, `scale_up_fabric_manager`, and secure certificate-install connectivity checks unless `insecureSwitch` is true (config.toml `[switches] client_tls_root`)
- `defaultSwitchDomain` - default when switch RPCs omit domain (config.toml `[switches] default_switch_domain`)
- `dnsDomain` - optional DNS domain used as the NVUE TLS authority and for switch gRPC server-name verification, not the NVLink domain (config.toml `[switches] dns_domain`)
- `insecureSwitch` - sets config.toml `[switches] insecure_switch = true`; `nvue_api` remains HTTPS without client mTLS or server certificate verification, `scale_up_fabric_manager` uses plaintext HTTP, and secure-only gNMI connectivity checks are skipped.
- `insecureBmc` - sets config.toml `[bmc] insecure_bmc` (historical default `true`); RMS skips BMC/Redfish HTTPS server certificate verification. Set `false` after BMC certificates are CA-verifiable.
- `nmxGatewayId` — `gateway_id` sent on NMX-C gRPC requests (config.toml `[switches] nmx_gateway_id`). Default: `rack-manager-grpc-client`.
- `dbPoolMax` — maximum Postgres connection pool size (config.toml `[postgres] db_pool_max`). Must be greater than 0. Default: `20`.
- `maxTrackedJobs` — maximum async job records retained (config.toml `[workflows] max_tracked_jobs`). Default: `10000`.
- `terminalJobTtlSeconds` — retention period for completed and failed job records (config.toml `[workflows] terminal_job_ttl_seconds`). Default: `86400`.
- `logCollection.*` — log collection with nvdebug when a firmware or switch image job fails (config.toml `[log_collection]`). Off by default. `enabled` needs `nvdebugPath`, the nvdebug executable's path inside the container, or the chart refuses to render. The RMS image does not ship nvdebug: bring it in an image of your own, or in a volume mounted at that path. `outputRoot` (default `/var/lib/rms/log-bundles`) holds one directory per bundle. `persistentVolumeClaim` mounts an existing claim there while `enabled` is true; without one, a restart loses the bundles. With `replicaCount` above 1, the claim must mount on every pod, as the firmware claim must (see Firmware PVC). `timeoutSeconds` (default `600`) bounds one nvdebug run. See `docs/configuration/configuring-rms.md`.
- `expectedInventoryProfiles` — opaque profile identifiers mapped to NVFWUPD AP
  names and optional physical Flint device counts (config.toml
  `[workflows.expected_inventory_profiles]`). Legacy list values remain
  supported; structured values use `apNames` and `flintDevices` (`cx7`, `cx8`,
  and `bf3Nic`). Nodes select a profile with
  `NodeDescriptor.attributes["inventory_profile"]`. Default: `{}`.
- `logLevel` — optional log level / filter directive replacing `RUST_LOG` (config.toml `[logging] log_level`). Empty uses the default `info` level plus dependency caps.
- `enableTimestamps` — assuming a logging collector is adding its own timestamps, so this is disabled by default to prevent duplicate timestamp fields. If no logging collector is being used, set true to output timestamps natively (config.toml `[logging] enable_timestamps`). Default: `false`.
- `tracing` — backend-neutral OTLP endpoint, transport, sampling, bounded batch,
  retry, and shutdown settings (config.toml `[tracing]`). The empty endpoint
  default keeps real local trace/span IDs without remote export. Point this at
  an OpenTelemetry Collector using HTTPS with a certificate trusted by RMS.
  Both `grpc` and `http_protobuf` use TLS, except to a Collector on a loopback
  IP address such as a sidecar (`http://127.0.0.1:4317`); plaintext to any other
  host is rejected. See [Collector configuration](../docs/configuration/configuring-rms.md#collector-configuration)
  for private-CA provisioning and migration from plaintext receivers.
- `terminationGracePeriodSeconds` — pod shutdown budget. Default `330` covers
  the five-minute RMS job drain plus trace flush and scheduling margin.
- `podAnnotations` — extra annotations on the RMS Pod, such as
  `sidecar.opentelemetry.io/inject` for an OpenTelemetry Operator sidecar
  Collector reached at a loopback `tracing.endpoint`. Values must be strings;
  the chart keeps its own `checksum/config` and, when using PostgreSQL,
  `checksum/database`. Default: `{}`.
- `firmwarePersistentVolumeClaim` — PVC name to mount at `firmwareMountPath` for firmware downloads. When `firmwarePvc.create` is `false` this must reference an existing PVC; leave empty to use the default `firmwareStoragePath` hostPath. When `firmwarePvc.create` is `true` it names the PVC the chart creates (defaults to `<fullname>-firmware` when empty).
- `firmwarePvc` — let the chart own the firmware PVC instead of a pre-created claim or a hostPath. `hostPath` is unavailable to unprivileged pods on clusters that enforce the restricted Pod Security Standard, so set `firmwarePvc.create: true` there. Sub-keys: `create` (default `false`), `keep` (default `true`, preserve the claim and its artifacts on `helm uninstall` via `helm.sh/resource-policy: keep`; `null` means unset, only an explicit `false` disables), `size` (default `20Gi`), `storageClass` (`""` = cluster default, `"-"` = disable dynamic provisioning), `accessModes` (default `[ReadWriteOnce]`; `ReadWriteOncePod` must be the sole entry). Ignored when `create` is `false`; setting the whole block to `null` is treated as `create: false`.
- `strategy` — Deployment rollout strategy (`spec.strategy`). Omit for the Kubernetes default `RollingUpdate`. Set `type: Recreate` to pair with a `ReadWriteOncePod` firmware claim (a rolling update creates the replacement pod before the old one terminates and cannot mount the claim), or `rollingUpdate.maxSurge: 0` to avoid Multi-Attach stalls with `ReadWriteOnce` claims. `rollingUpdate` is rejected with `type: Recreate`, and `maxSurge: 0` with `maxUnavailable: 0` (Kubernetes refuses both combinations).
- `sftpUploadTimeoutSeconds` — overall SFTP upload wall-clock timeout (seconds); config.toml `[workflows] sftp_upload_timeout_seconds`. Default: `3600`.
- `sftpStepTimeoutSeconds` — per-step SFTP stall timeout (seconds); config.toml `[workflows] sftp_step_timeout_seconds`. Must be <= `sftpUploadTimeoutSeconds`. Default: `30`.
- `firmwareTaskTimeoutSeconds` — upper bound (seconds) on polling one firmware task for completion; config.toml `[workflows] firmware_task_timeout_seconds`. Default: `10800`.
- `onieRecoveryTimeoutSeconds` — wait (seconds) after ONIE starts installing until NVOS SSH is ready; config.toml `[workflows] onie_recovery_timeout_seconds`. Default: `900`.
- `recoveredCredentialSaveTimeoutSeconds` — wait (seconds) for NVUE to save recovered credentials; config.toml `[workflows] recovered_credential_save_timeout_seconds`. Default: `300`.
- `passwordRecoveryTimeoutSeconds` — longest wait (seconds) for NVOS to confirm a replacement admin password during factory-default recovery over the mandatory SSH prompt; config.toml `[workflows] password_recovery_timeout_seconds`. Default: `600`.
- `firmwareTaskPollIntervalSeconds` — delay (seconds) between polls of an in-flight firmware task; config.toml `[workflows] firmware_task_poll_interval_seconds`. Each poll emits one log line. Must be <= `firmwareTaskTimeoutSeconds`. Default: `30`.
- `firmwareTaskTransientErrorTimeoutSeconds` — how long (seconds) to tolerate consecutive firmware task-status read failures before failing the update; config.toml `[workflows] firmware_task_transient_error_timeout_seconds`. Default: `900`.
- `computePowerOnTimeoutSeconds` — how long (seconds) a compute firmware update waits for the tray to report power On after the power-on that opens the flow; config.toml `[workflows] compute_power_on_timeout_seconds`. Default: `60`.
- `computePowerOnPollIntervalSeconds` — delay (seconds) between power-state reads during that wait; config.toml `[workflows] compute_power_on_poll_interval_seconds`. Must be <= `computePowerOnTimeoutSeconds`. Default: `5`. The power-on step that reads both values arrives in a following change. Until it lands, RMS validates and stores them and nothing reads them.
- `artifactRequireSha256` — when `true`, HTTP(S) firmware artifacts must include a SHA-256 digest (config.toml `[workflows] artifact_require_sha256`). Default: `false`.
- `artifactHttpsHosts` — HTTP(S) firmware artifact host allow-list (config.toml `[workflows] artifact_https_hosts`). Default: `[]` (unrestricted). Pattern and RPC scope: `docs/configuration/configuring-rms.md#artifact-download-policy`.
- `artifactAllowPrivateTargets` — when `false`, reject IANA special-purpose HTTP(S) artifact targets (loopback, private, CGNAT, NAT64, reserved), including redirects (config.toml `[workflows] artifact_allow_private_targets`). Default: `true`.

These default to unrestricted downloads. To require digests or restrict origins in a site overlay:

```yaml
apiServer:
  artifactRequireSha256: true
  artifactHttpsHosts:
    - artifactory.example.com
    - "*.jfrog.io"
  artifactAllowPrivateTargets: false
```

See [Configuring RMS: Artifact download policy](../docs/configuration/configuring-rms.md#artifact-download-policy).

See [INSECURE_SWITCH_TESTING.md](INSECURE_SWITCH_TESTING.md) for values overrides and manual test cases for `insecureSwitch: false` and `true`.

When `insecureSwitch` is true, `ConfigureSwitchCertificate` does not install
switch certificate material. It creates unset-mode jobs that use SSH to remove
switch service mTLS settings for the requested services.

### Site-specific overrides

Keep `helm/values.yaml` as the base and layer site settings with `-f` (later files win).
Create a file such as `my-site-values.yaml` beside your other overrides (do not commit
secrets; use `existingSecret` or ESO in production):

```yaml
database:
  host: my-pg-cluster.postgres.svc.cluster.local
  name: my_rms_db
  credentialsSecret: rms-api-server.rack-manager.my-pg-cluster.credentials
rmsPostgres:
  externalSecret:
    enabled: true
    sourceSecretKey: rms-api-server.rack-manager.my-pg-cluster.credentials.postgresql.acid.zalan.do
  patchExternalCluster:
    enabled: true
    postgresqlName: my-pg-cluster
    databaseName: my_rms_db
apiServer:
  environmentPath: myrack
  allowInsecure: false
  tls:
    enabled: true
    caEnabled: true
    existingSecret: rms-api-server-tls
  # Optional: restrict firmware-object HTTP(S) downloads. Defaults are unrestricted.
  # artifactHttpsHosts:
  #   - artifactory.example.com
  #   - "*.jfrog.io"
  # artifactAllowPrivateTargets: false
```

When `patchExternalCluster.enabled` is true, the pre-install job adds that
database to the Zalando PostgreSQL cluster and a `LOGIN` role that owns it.
The role flag list is empty, so the user is not `SUPERUSER` and does not have
`CREATEDB`. Migrations only create tables in the database the operator already
created. The hook does not run again on upgrade, so a cluster already patched
with `superuser` keeps that role until its PostgreSQL user flags are cleared.

When the chart reads the username and password from a credentials secret it
does not write itself — `database.credentialsSecret` (`external` mode, or
`standalone` mode with `postgres.enabled: false`), or
`postgres.auth.existingSecret` (standalone chart-managed Postgres) — it uses
the keys `username` and `password` by default (the common Zalando naming). Some
operators publish those under different keys — for example
[CrunchyData/postgres-operator](https://github.com/CrunchyData/postgres-operator)
writes the role name under `user` — so `database.credentialsSecretKeys` lets the
chart consume an operator-managed secret directly, with no re-mapping step:

```yaml
database:
  credentialsSecret: my-cluster-pguser-rms
  credentialsSecretKeys:
    username: user      # Crunchy publishes the role name under "user"
    password: password
```

`credentialsSecretKeys` is consulted whenever the chart consumes a credentials
secret it does not write itself: `external` mode, `standalone` mode with
`postgres.enabled: false`, and standalone chart-managed Postgres pointed at
`postgres.auth.existingSecret`. Only the chart-generated secret
(`standalone` mode with `postgres.enabled: true` and no `existingSecret`)
always uses the fixed `username`/`password` keys. The standalone Postgres
StatefulSet keeps the fixed `POSTGRES_PASSWORD` bootstrap key for both the
chart-generated secret and an `existingSecret`, following
`database.credentialsSecretKeys.password` only when it is set to a non-default
name — so existing installs render exactly as before and remapping stays
opt-in. Key names
must satisfy the Kubernetes Secret key syntax — non-empty, at most 253
characters, matching `[-._a-zA-Z0-9]+`, and not `.`/`..`/`..`-prefixed;
anything else fails at render time with an error naming the offending value.

Install or upgrade:

```bash
helm upgrade --install rack ./helm \
  -f helm/values.yaml \
  -f my-site-values.yaml \
  --set global.image.tag=<APP_TAG> \
  -n rack-manager --create-namespace
```

### Certificate automation

Set `certificates.enabled: true` and the chart issues the cert-manager
`Certificate` resources itself instead of requiring them to be applied by hand
before install. Requires cert-manager CRDs and a reachable issuer, so it is off
by default.

| Certificate | Group defaults | Consumed by |
| --- | --- | --- |
| API server | `certificates.apiServer` | mounted at `apiServer.tls.secretMountPath` |
| One per `apiServer.switchCertCertificates` entry | `certificates.switchServer` | switch-side material under `switchCertRoot` |
| One per `apiServer.clientTlsCertificates` entry | `certificates.switchClient` | client mTLS under `clientTlsRoot` |

Each `Certificate` is named after, and writes to, the secret its entry already
references. The API server secret resolves as `certificates.apiServer.secretName`
→ `apiServer.tls.existingSecret` → `rms-api-server-certificate`; whichever wins
is what the Deployment mounts, and the inline `apiServer.tls.cert` / `key` / `ca`
Secret is not rendered.

Fields resolve narrowest scope first — a `certificate:` map on an individual
entry, then the group, then shared `certificates.*`: `issuerRef`, `duration`,
`renewBefore`, `privateKey`, `commonName`, `subject`, `secretTemplate`,
`dnsNames`, `ipAddresses`, `uris`, `usages`, `additionalOutputFormats`, and
`enabled`. `issuerRef` and `privateKey` merge per key, so a narrower scope can
change `issuerRef.name` alone and keep the inherited `kind`.

`certificates.issuerRef.name` is required and ships empty; rendering fails until
a site sets it. `certificates.spiffe.trustDomain` also ships empty, and while it
is no URI SAN is issued.

SAN defaults:

- **API server** — the four in-cluster Service names (`rms-api-server`,
  `rms-api-server.{namespace}`, `.svc`, `.svc.cluster.local`).
- **Switch server** — `apiServer.dnsDomain`. RMS uses that value verbatim as the
  TLS authority for outbound switch connections, so the certificate is only
  usable if it carries that name.
- **`spiffe://{trustDomain}/{path}`** — added to the certificates RMS itself
  presents (API server and `switchClient`), not to `switchServer` certificates,
  which are installed on the switches and carry the switch identity.

Rendering fails if a certificate would have no `dnsNames`, `uris`, `ipAddresses`,
or `commonName`, since cert-manager rejects an identity-less certificate.

```yaml
certificates:
  enabled: true
  issuerRef:
    name: site-ca-issuer
  spiffe:
    trustDomain: example.local
apiServer:
  dnsDomain: my-site.example.com
  switchCertCertificates:
    - domain: site-wide
      secret: rms-switch-server-certificate
  clientTlsCertificates:
    - domain: site-wide
      secret: rms-switch-client-certificate
```

See [`examples/overrides/site-certificates-values.yaml`](./examples/overrides/site-certificates-values.yaml)
for a ready-made file.

Issuance is asynchronous: the API server pod stays in `ContainerCreating` until
cert-manager writes the secrets. Allow for that in `--wait` / `--timeout`;
`certificates.annotations` can carry an `argocd.argoproj.io/sync-wave` when the
resources need to be ordered ahead of the Deployment.

#### Rotation and renewal

Enabling `certificates` automates **issuance and renewal only**. cert-manager
rewrites each Secret at `renewBefore`, and the kubelet refreshes the mounted
files, but only one of the three consumers picks the new material up on its own:

| Material | On renewal | To take effect |
| --- | --- | --- |
| API server leaf certificate and key | Re-read every `apiServer.tls.certReloadIntervalSeconds` (default 300 seconds). New handshakes present the new identity. Connections already open keep the identity from their handshake. | Nothing, unless the new leaf is needed sooner than one interval |
| API server client CA | Still read once, at process startup | Restart the pod |
| Switch client mTLS | Picked up automatically, no restart | Nothing |
| Switch server material | Files update; the copy on each switch is untouched | Re-run `ConfigureSwitchCertificate` |

Two consequences follow, and both are load-bearing when choosing `duration`:

- **The API server reloads its own leaf certificate and key.** RMS reads them
  again on `[tls] cert_reload_interval_seconds` (Helm
  `apiServer.tls.certReloadIntervalSeconds`, default 300). A matching pair
  replaces the identity used for new handshakes. A read, parse, or
  key-mismatch error is logged and the previous identity stays. The client CA
  is not part of that reload; rotating it still requires a pod restart.
  Already-established connections keep the identity from their handshake.
- **Switches keep the certificate that was pushed to them.** Renewing the
  Secret changes the material inside the RMS pod, not the copy in the switch's
  NVOS store. Only `ConfigureSwitchCertificate` installs it, and each run mints
  fresh timestamped NVOS IDs, so re-pushing never collides with the previously
  installed certificate. Until it is re-run, the switch's copy ages toward the
  expiry it was issued with, and RMS rejects an expired switch certificate on
  its outbound connections.

Each re-push imports one entity certificate and one CA certificate into the
switch's NVOS certificate stores, even when the CA has not changed. NVOS limits
each store to 25 imported entries. With the 30-day default and one re-push per
renewal, an empty store would fill in about a year, and retries or
operator-created entries fill it sooner. RMS keeps superseded entries until a
store is full. A re-push into a full store first deletes that store's oldest
RMS-created entries (`rms-` IDs) that no switch service is bound to, only as
many as the import needs. RMS checks the NVUE API, gNMI server, NMX Controller,
and NMX Telemetry bindings, including services the re-push does not name, so a
service left on older material keeps it. Entries RMS did not create are never
deleted but count toward the limit.

When RMS cannot make room safely, the re-push fails at its
`reclaim_certificate_capacity` stage before it imports anything or changes a
binding. That happens when too few entries are unused RMS entries, a service
binding cannot be read, or the switch rejects a deletion, and the job error
says which. Entries left by a failed re-push are deleted by a later one once
they are unused. To recover, delete entries no service needs from the switch,
then retry. Naming more services in the re-push does not free space, because
the stage runs before any binding changes. See
[Certificate store capacity](../docs/operations/switch-management.md#certificate-store-capacity)
for the full rules and error messages.

So `certificates.duration` still sets a hard deadline for the switch
redistribution step that nothing in this chart performs. The API server leaf
no longer needs a restart to observe its own renewal. The 30-day default
(`720h0m0s`, renewing at `360h0m0s`) suits sites that re-push to switches at
least monthly; sites that do not should raise it — `8760h0m0s` for a yearly
cadence — rather than rely on renewal alone. Both are settable per group, so the
API server and the switch-side certificates can run on different clocks.

`certificates.privateKey.rotationPolicy` defaults to `Always`, so each renewal
mints a new private key. The chart sets this explicitly because cert-manager
changed its own default from `Never` to `Always` in v1.18; without it the same
values would rotate keys on one cluster and reuse them on another. Note that key
rotation reaches a consumer only where certificate rotation does — the API
server leaf is picked up on the next reload, while the client CA and the
switches stay stale until the restart or re-push happens.

### Firmware PVC

The firmware download filesystem defaults to a node `hostPath` from
`apiServer.firmwareStoragePath`. That default does not work on clusters that
deny unprivileged pods `hostPath` access (e.g. those enforcing the restricted
Pod Security Standard), so back it with a PVC there. There are two ways to do so.

Mount an existing claim you (or an operator) provisioned separately. Keep
`apiServer.firmwarePersistentVolumeClaim` empty in `helm/values.yaml`; set it
only in a site values file layered with `-f`:

```yaml
apiServer:
  firmwarePersistentVolumeClaim: rms-firmware-downloads
```

Or let the chart create and own the PVC:

```yaml
apiServer:
  firmwarePvc:
    create: true
    keep: true             # survive helm uninstall (default); false lets uninstall delete the claim
    size: 20Gi
    storageClass: ""      # "" = cluster default, "-" = disable dynamic provisioning
    accessModes:
      - ReadWriteOnce
  # Optional: name the created claim; defaults to "<fullname>-firmware".
  firmwarePersistentVolumeClaim: rms-firmware
```

When `apiServer.replicaCount` is greater than 1, use a PVC backed by storage
that supports mounting from every scheduled API server pod, such as
`ReadWriteMany`. `ReadWriteOnce` volumes from common block storage classes can
usually attach to only one node at a time, causing additional replicas on other
nodes to fail with Multi-Attach errors. `ReadWriteOncePod` must be the only
entry in `accessModes`, and the chart enforces the rest of its constraints at
render time: the claim renders only with `apiServer.replicaCount` at 1 and a
delete-before-create rollout — set `apiServer.strategy.type: Recreate` or
`apiServer.strategy.rollingUpdate.maxSurge: 0`. A surging `RollingUpdate`
creates the replacement pod before the old one terminates, and that pod cannot
mount a claim the old pod still holds, stalling the rollout.

By default the created claim carries the `helm.sh/resource-policy: keep`
annotation (`apiServer.firmwarePvc.keep`, default `true`), so downloaded
firmware artifacts survive `helm uninstall`; only an explicit `keep: false`
lets the uninstall delete the claim and free its storage — a nulled `keep`
means unset, not false. A kept claim outlives its
release: installing a release with the same name in the same namespace fails
with an already-exists error, so delete the claim
(`kubectl delete pvc <claim> -n <namespace>`) or install with
`--take-ownership` to adopt it. `storageClassName` and `accessModes` are
immutable on an existing claim; only `size` can grow, and only when the
StorageClass allows volume expansion.

Install or upgrade with a PVC override after the base values —
[`firmware-pvc-values.yaml`](./examples/overrides/firmware-pvc-values.yaml) mounts a
pre-existing claim, and
[`firmware-pvc-create-values.yaml`](./examples/overrides/firmware-pvc-create-values.yaml)
lets the chart create one:

```bash
helm upgrade --install rack ./helm \
  -f helm/values.yaml \
  -f helm/examples/overrides/firmware-pvc-create-values.yaml \
  --set global.image.tag=<APP_TAG> \
  -n rack-manager --create-namespace
```

### Insecure Mode

The chart defaults to **mTLS** (`apiServer.allowInsecure: false`, `apiServer.tls.enabled: true`).
For **local development and testing** only, you may opt into plaintext gRPC with no client
certificate verification. This avoids provisioning a PKI on a laptop or k3s cluster when you
are iterating on application logic, running `first_run.sh`-style bootstrap scripts, or
connecting tools that do not yet have client certificates. It is **not** appropriate for
shared, staging, or production clusters: any client that can reach port 8801 can invoke every
RPC (firmware flash, power control, switch password rotation) with no authentication.

Create `values-local-dev.yaml` in your environment repo (not shipped with this chart):

```yaml
apiServer:
  allowInsecure: true
  tls:
    enabled: false
```

When `allowInsecure: true`, the rendered `config.toml` sets `[tls] insecure = true` and the
Deployment injects the `RMS_ALLOW_INSECURE=1` environment gate, so the binary serves
plaintext gRPC with no client authentication. RMS requires both signals -- the config
flag and the env gate, which the chart always renders together -- as a defense-in-depth
measure so a stale ConfigMap cannot on its own downgrade the API. Dev/test only;
production MUST leave this `false`.

Install or upgrade with the override layered on the chart base:

```bash
helm upgrade --install rack ./helm \
  -f helm/values.yaml \
  -f values-local-dev.yaml \
  --set global.image.tag=<APP_TAG> \
  -n rack-manager --create-namespace
```

Equivalent one-liner without a file:

```bash
helm upgrade --install rack ./helm \
  -f helm/values.yaml \
  --set apiServer.allowInsecure=true \
  --set apiServer.tls.enabled=false \
  --set global.image.tag=<APP_TAG> \
  -n rack-manager --create-namespace
```

You can combine this with [`local-dev-values.yaml`](./examples/overrides/local-dev-values.yaml) for
`global.imagePullSecrets`, `insecureSwitch`, and in-memory DB under
[Manual install on local k3s](#manual-install-on-local-k3s).

### In-Memory Mode

Set `databaseMode: memory` to skip all database wiring. No credentials secret,
`rms-database-config` ConfigMap, or drop-database hook are created. The RMS binary
detects the absent `DATABASE_URL` and falls back to its built-in in-memory store
automatically. **Data is lost on restart** — use only for development and testing.

```bash
helm install rack ./rack-manager-<CHART_VERSION>.tgz -n rack-manager --create-namespace \
  --set apiServer.image.repository="<REGISTRY>/rms-release" \
  --set apiServer.image.tag="<APP_TAG>" \
  --set apiServer.allowInsecure=true \
  --set apiServer.tls.enabled=false \
  --set databaseMode=memory
```

Example overrides (shared tag):

```yaml
global:
  image:
    tag: <APP_TAG>

# Keep database on uninstall
dropDatabaseOnUninstall: false

apiServer:
  switchCertRoot: /var/run/secrets/switch-cert
  switchCertCertificates:
    - domain: site-wide
      secret: rms-switch-cert-material
  clientTlsRoot: /var/run/secrets/client-tls
  clientTlsCertificates:
    - domain: site-wide
      secret: rms-nmxc-client-certificate
    - domain: myrack.example.com
      secret: rms-nmxc-client-certificate-myrack
  defaultSwitchDomain: site-wide
```

Per-component image tag (overrides `global.image.tag`):

```yaml
apiServer:
  image:
    tag: <APP_TAG>
```

## Access the API in-cluster

Port-forward to the API server:

```bash
export NAMESPACE=rack-manager   # or your release namespace
kubectl port-forward -n $NAMESPACE svc/rms-api-server 8801:8801
```

Then connect to `localhost:8801` (or the port you set in `apiServer.port`).

## Uninstall

```bash
helm uninstall rack -n rack-manager
```

If `dropDatabaseOnUninstall: true`, a pre-delete hook runs a job to drop the release database. Set it to `false` in values if you want to keep the database.

> **Note — standalone Postgres reinstall after `dropDatabaseOnUninstall`**
>
> When `databaseMode: standalone`, the Postgres StatefulSet uses a PersistentVolumeClaim (PVC)
> that Helm does **not** delete on uninstall. If `dropDatabaseOnUninstall: true`, the
> `drop-database` pre-delete hook drops the release database from the live pod, but the PVC (and
> its already-initialised data directory) survives. On the next `helm install`, the Postgres
> container finds the existing data directory, skips its first-run initialisation, and
> **`POSTGRES_DB` is never consulted** — so the database is not recreated.
>
> The chart handles this automatically via the `wait-for-db` init container in the api-server
> Deployment, which waits for Postgres and idempotently runs `CREATE DATABASE` before the
> api-server starts. If you hit this state on a cluster running an older chart version, create
> the database manually:
>
> ```bash
> kubectl exec -n <namespace> <postgres-pod> -- \
>   env PGPASSWORD=<password> psql -U <admin-user> -d postgres -c "CREATE DATABASE <db_name>;"
> ```
>
> Local socket connections authenticate too, so `PGPASSWORD` is required.

## Configuration values reference

`values.yaml` (and its `values.schema.json` schema) is the exhaustive source of
truth for chart values. Key sections:

| Section | Purpose |
| --- | --- |
| `global.image` | Shared RMS API image tag and pull policy. |
| `apiServer` | Image, replicas, port (8801), TLS, switch cert material, firmware path. |
| `certificates` | Opt-in cert-manager `Certificate` resources for API server and switch mTLS. |
| `database` | Host, port, DB name, `credentialsSecret`, `credentialsSecretKeys`, `sslMode`. |
| `databaseMode` | `external` (default), `standalone`, or `memory` (in-memory, dev/test). |
| `postgres` | Standalone Postgres configuration (for `databaseMode: "standalone"`). |
| `rmsPostgres` | ExternalSecret (ESO) and optional patch for external PostgreSQL. |
| `dropDatabaseOnUninstall` | If `true`, a pre-delete hook drops the release DB on uninstall. |

All RMS runtime configuration is delivered through a TOML file that the chart
renders from `apiServer.*` values into the `rms-api-config` ConfigMap, mounted
read-only at `/etc/rms/config.toml`. The database connection string is the only
runtime override: it is built from Secret-backed credentials and injected as
`DATABASE_URL` so the password never lands in a ConfigMap. The Deployment carries
a `checksum/config` annotation so config changes trigger a rollout. See
[Configuration via Helm](../docs/configuration/via-helm.md) for the
full value → `config.toml` key mapping.

In PostgreSQL mode, the first upgrade to a chart with `checksum/database`
rolls the API Pods. Subsequent changes to `database.host`, `database.port`
or `database.name` also roll the Pods. Provision the destination and plan
for the configured update strategy before switching. Migrate data separately
and let active jobs finish before starting the rollout. On SIGTERM the API
server requests cancellation and waits up to five minutes for jobs to stop.
Jobs still running at the deadline can fail. Restart the Pods separately
after rotating credentials in an existing Secret.

`apiServer` values that map to the `config.toml` `[tls]`, `[switches]`,
`[postgres]`, `[workflows]`, `[logging]`, and `[tracing]` sections:

- `tls.certReloadIntervalSeconds` — how often the API server re-reads its leaf
  certificate and key (`[tls] cert_reload_interval_seconds`; default `300`,
  must be greater than 0). The client CA is not reloaded.
- `switchCertCertificates` / `switchCertRoot` — switch-side cert material
  (`[switches] switch_cert_root`).
- `clientTlsCertificates` / `clientTlsRoot` — RMS client mTLS for switch NVUE,
  scale-up fabric manager, and secure certificate-install checks, unless
  `insecureSwitch` is true (`[switches] client_tls_root`).
- `defaultSwitchDomain` — default when switch RPCs omit domain
  (`[switches] default_switch_domain`).
- `dnsDomain` — optional DNS domain used as the NVUE TLS authority and switch
  gRPC server-name (`[switches] dns_domain`).
- `insecureSwitch` — sets `[switches] insecure_switch = true`; NVUE stays HTTPS
  without client mTLS or server-cert verification, NMX-C uses plaintext HTTP,
  secure-only gNMI checks are skipped.
- `insecureBmc` — sets `[bmc] insecure_bmc` (historical default `true`); RMS
  skips BMC/Redfish HTTPS server certificate verification. Set `false` after
  BMC certificates are CA-verifiable.
- `nmxGatewayId` — `gateway_id` on NMX-C gRPC requests
  (`[switches] nmx_gateway_id`; default `rack-manager-grpc-client`).
- `dbPoolMax` — Postgres pool size (`[postgres] db_pool_max`; default `20`, must
  be > 0).
- `maxTrackedJobs` — retained async job records
  (`[workflows] max_tracked_jobs`; default `10000`).
- `terminalJobTtlSeconds` — retention for completed/failed jobs
  (`[workflows] terminal_job_ttl_seconds`; default `86400`).
- `expectedInventoryProfiles` — opaque expected-inventory profile map
  (`[workflows.expected_inventory_profiles]`; default `{}`).
- `artifactRequireSha256` — require catalog SHA-256 on HTTP(S) artifacts
  (`[workflows] artifact_require_sha256`; default `false`). Set `true` to refuse
  unpinned HTTP(S) catalogs. Present digests are always verified.
- `artifactHttpsHosts` — HTTP(S) firmware artifact host allow-list
  (`[workflows] artifact_https_hosts`; default `[]`, unrestricted). Pattern
  and RPC scope: `docs/configuration/configuring-rms.md#artifact-download-policy`.
- `artifactAllowPrivateTargets` — allow private/loopback/CGNAT artifact HTTP(S)
  targets (`[workflows] artifact_allow_private_targets`; default `true`). Set
  `false` to reject IANA special-purpose addresses, including after redirects.
- `logLevel` — log level / filter directive (`[logging] log_level`; empty →
  `info` plus caps).
- `tracing` — backend-neutral OTLP endpoint, transport, sampling, batching,
  retries, and flush limits (`[tracing]`; HTTPS required except to a loopback IP
  address; empty endpoint disables export).
- `terminationGracePeriodSeconds` — Kubernetes shutdown budget (default `330`).
- `podAnnotations` — extra RMS Pod annotations (default `{}`).
- `firmwarePersistentVolumeClaim` — PVC name mounted at `firmwareMountPath`
  for firmware downloads. When `firmwarePvc.create` is `false` it must
  reference an existing PVC; empty falls back to the `firmwareStoragePath`
  hostPath. When `firmwarePvc.create` is `true` it names the PVC the chart
  creates (defaults to `<fullname>-firmware` when empty).
- `firmwarePvc` — let the chart own the firmware PVC instead of a pre-created
  claim or a hostPath; set `create: true` where unprivileged pods cannot use
  `hostPath` (clusters enforcing the restricted Pod Security Standard).
  Sub-keys: `create` (default `false`), `keep` (default `true`, preserve the
  claim on `helm uninstall`; `null` = unset), `size` (default `20Gi`),
  `storageClass` (`""` = cluster default, `"-"` = disable dynamic
  provisioning), `accessModes` (default `[ReadWriteOnce]`; `ReadWriteOncePod`
  must be the sole entry). Ignored when
  `create` is `false`; `null` is treated as `create: false`.
- `strategy` — Deployment rollout strategy; `type: Recreate` pairs with a
  `ReadWriteOncePod` firmware claim and `rollingUpdate.maxSurge: 0` avoids
  Multi-Attach stalls with `ReadWriteOnce` claims (`rollingUpdate` is rejected
  with `type: Recreate`, and `maxSurge: 0` with `maxUnavailable: 0`).
  Default: omitted (Kubernetes `RollingUpdate`).
- `sftpUploadTimeoutSeconds` — overall SFTP upload timeout
  (`[workflows] sftp_upload_timeout_seconds`; default `3600`).
- `sftpStepTimeoutSeconds` — per-step SFTP stall timeout
  (`[workflows] sftp_step_timeout_seconds`; default `30`, must be ≤ upload
  timeout).
- `firmwareTaskTimeoutSeconds` — firmware task poll timeout
  (`[workflows] firmware_task_timeout_seconds`; default `10800`).
- `onieRecoveryTimeoutSeconds` — ONIE install and reboot wait
  (`[workflows] onie_recovery_timeout_seconds`; default `900`).
- `recoveredCredentialSaveTimeoutSeconds` — recovered credential save wait
  (`[workflows] recovered_credential_save_timeout_seconds`; default `300`).
- `passwordRecoveryTimeoutSeconds` — admin password recovery apply wait
  (`[workflows] password_recovery_timeout_seconds`; default `600`).
- `firmwareTaskPollIntervalSeconds` — firmware task poll interval
  (`[workflows] firmware_task_poll_interval_seconds`; default `30`, must be ≤
  the firmware task timeout).
- `firmwareTaskTransientErrorTimeoutSeconds` — firmware task-status transient
  error window (`[workflows] firmware_task_transient_error_timeout_seconds`;
  default `900`).
- `computePowerOnTimeoutSeconds` — compute tray power-on wait at the start of
  a firmware update (`[workflows] compute_power_on_timeout_seconds`; default
  `60`).
- `computePowerOnPollIntervalSeconds` — power-state read interval during that
  wait (`[workflows] compute_power_on_poll_interval_seconds`; default `5`,
  must be ≤ the compute power-on timeout). The power-on step that reads both
  values arrives in a following change. Until it lands, RMS validates and
  stores them and nothing reads them.

The chart defaults to **mTLS** (`apiServer.allowInsecure: false`,
`apiServer.tls.enabled: true`). See
[INSECURE_SWITCH_TESTING.md](INSECURE_SWITCH_TESTING.md) for `insecureSwitch` test
cases and `helm/examples/overrides/` for ready-made override files.

## Chart layout

```text
.
├── Chart.yaml
├── INSECURE_SWITCH_TESTING.md
├── README.md
├── examples/
│   └── overrides/
│       ├── firmware-pvc-create-values.yaml
│       ├── firmware-pvc-values.yaml
│       ├── local-dev-values.yaml
│       ├── site-certificates-values.yaml
│       ├── switch-insecure-values.yaml
│       └── switch-mtls-values.yaml
├── scripts/
│   ├── bump-chart-version.sh
│   ├── pre-commit-bump-chart.sh
│   ├── suggest-chart-bump.sh
│   └── test-chart.sh
├── tests/
│   ├── api-server-config_test.yaml
│   ├── api-server-firmware-pvc_test.yaml
│   ├── api-server-firmware-storage_test.yaml
│   ├── api-server-insecure-gate_test.yaml
│   ├── api-server-pod-annotations_test.yaml
│   ├── api-server-strategy_test.yaml
│   ├── api-server-tls-secret_test.yaml
│   ├── api-server-tracing_test.yaml
│   ├── certificates_test.yaml
│   ├── nvssvt-sidecar_test.yaml
│   └── rms-postgres-patch-job_test.yaml
├── values.yaml
├── values.schema.json
└── templates/
    ├── _helpers.tpl
    ├── namespace.yaml
    ├── api-server-config.yaml
    ├── api-server-configmap.yaml
    ├── api-server-deployment.yaml
    ├── api-server-firmware-pvc.yaml
    ├── api-server-servicemonitor.yaml
    ├── api-server-tls-secret.yaml
    ├── certificates.yaml
    ├── grafana-dashboard.yaml
    ├── postgres.yaml
    ├── postgres-credentials-secret.yaml
    ├── rms-postgres-external-secret.yaml
    ├── rms-postgres-patch-job.yaml
    ├── drop-database-job.yaml
    └── NOTES.txt
```

## Chart Tests

Chart unit tests use the `helm-unittest` test format. Run them with:

```bash
bash helm/scripts/test-chart.sh
```

The script uses a local `helm unittest` plugin when installed. If the plugin is
missing and Docker is available, it runs the same tests with the
`helmunittest/helm-unittest` container image.
