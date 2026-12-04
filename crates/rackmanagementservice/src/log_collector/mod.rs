// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The log collector a job calls at each of its collection points.

use std::fmt::Display;
use std::num::NonZeroU16;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use async_trait::async_trait;
use nvdebug_cli::{
    Bmc, BmcTls, CollectRequest, CollectorId, Error, Executable, Exit, Host, Login, Target,
};

use crate::config::RmsLogCollectionConfig;
use crate::domain::log_collection::{
    BundleId, LogCollectionAttempt, LogCollectionFailure, LogCollectionNotRun,
    LogCollectionNotRunReason, LogCollectionRun, LogCollectionStatus, LogCollectionTrigger,
};
use crate::domain::node::{LogCollector, NodeType};
use crate::domain::rack::{EndpointConfig, EndpointCredentials};
use crate::orchestrator::job_tracker::RmsJobHandle;
use crate::utilities::error::{Result, RmsError};

/// nvdebug, as the `[log_collection]` section sets it up. One per RMS
/// process. The default is collection switched off, as it ships.
#[derive(Clone, Debug, Default)]
pub enum NvDebug {
    /// `enabled = false`.
    #[default]
    Disabled,

    Enabled {
        executable: Executable,
        output_root: PathBuf,
        timeout: Duration,
    },
}

impl NvDebug {
    /// Refuses `enabled = true` without `nvdebug_path`, and a path
    /// nvdebug_cli refuses, so RMS does not start with collection it cannot
    /// run.
    pub fn new(config: &RmsLogCollectionConfig) -> Result<Self> {
        if !config.enabled {
            return Ok(Self::Disabled);
        }
        let Some(path) = &config.nvdebug_path else {
            return Err(RmsError::invalid_argument(
                "log_collection.enabled needs log_collection.nvdebug_path",
            ));
        };
        let executable = Executable::new(path.as_path()).map_err(|error| {
            RmsError::invalid_argument(format!("log_collection.nvdebug_path: {error}"))
        })?;

        Ok(Self::Enabled {
            executable,
            output_root: config.output_root.as_path().to_owned(),
            timeout: Duration::from_secs(config.timeout_seconds.get()),
        })
    }

    /// One nvdebug run for `job`, at a collection point of `trigger`.
    pub(crate) fn collector_for<'a>(
        &'a self,
        job: &'a RmsJobHandle,
        trigger: LogCollectionTrigger,
    ) -> NvDebugCollector<'a> {
        // A failed recovery collects twice in one job, so the collection
        // before the recovery names a bundle of its own.
        let bundle = match trigger {
            LogCollectionTrigger::StepFailed => job.id().to_string(),
            LogCollectionTrigger::ComponentInRecovery => format!("{}-before-recovery", job.id()),
        };

        NvDebugCollector {
            nvdebug: self,
            job,
            trigger,
            bundle,
        }
    }
}

/// One nvdebug run: nvdebug's settings, the job it collects for, and the
/// bundle name it asks for. A node collects its logs through it.
pub(crate) struct NvDebugCollector<'a> {
    nvdebug: &'a NvDebug,
    job: &'a RmsJobHandle,
    trigger: LogCollectionTrigger,
    bundle: String,
}

impl NvDebugCollector<'_> {
    /// This collection's run, ended with `status`.
    fn ran(&self, status: LogCollectionStatus) -> LogCollectionAttempt {
        LogCollectionAttempt::Ran(LogCollectionRun::new(self.trigger, status))
    }

    /// A collection that stopped before nvdebug started, so no bundle
    /// exists. The detail goes to the log: the job keeps only the reason.
    fn not_run(
        &self,
        reason: LogCollectionNotRunReason,
        detail: impl Display,
    ) -> LogCollectionAttempt {
        tracing::warn!(bundle = %self.bundle, ?reason, %detail, "log collection did not run");
        LogCollectionAttempt::NotRun(LogCollectionNotRun::new(self.trigger, reason))
    }
}

#[async_trait]
impl LogCollector for NvDebugCollector<'_> {
    async fn collect(
        &self,
        node_type: NodeType,
        bmc: Option<&EndpointConfig>,
    ) -> LogCollectionAttempt {
        let NvDebug::Enabled {
            executable,
            output_root,
            timeout,
        } = self.nvdebug
        else {
            return LogCollectionAttempt::Disabled;
        };

        let Some(profile) = nvdebug_profile(node_type) else {
            return LogCollectionAttempt::Unsupported;
        };

        let Some(bmc) = bmc else {
            return self.not_run(
                LogCollectionNotRunReason::Unavailable,
                "the node offers no BMC endpoint",
            );
        };

        let bmc = match nvdebug_bmc(bmc) {
            Ok(bmc) => bmc,
            Err(reason) => {
                return self.not_run(LogCollectionNotRunReason::Unavailable, reason);
            }
        };

        let (Some(bundle), Some(dir)) = (
            BundleId::new(self.bundle.as_str()),
            bundle_dir(output_root, &self.bundle),
        ) else {
            let reason = format!("bundle name {:?} is not one directory name", self.bundle);
            return self.not_run(LogCollectionNotRunReason::Internal, reason);
        };

        let request = match collect_request(bmc, profile, &dir, *timeout) {
            Ok(request) => request,
            Err(error) => {
                return self.not_run(LogCollectionNotRunReason::Internal, error);
            }
        };

        let cancel = self.job.cancellation_token();
        if cancel.is_cancelled() {
            return self.not_run(
                LogCollectionNotRunReason::Cancelled,
                "the job was cancelled",
            );
        }

        // The bundle is owner-only, as nvdebug_cli's DUT directory is: it
        // holds what the BMC told nvdebug. The root is made when missing; a
        // bundle directory that exists already is not this run's.
        let created = async {
            tokio::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(output_root)
                .await?;
            tokio::fs::DirBuilder::new().mode(0o700).create(&dir).await
        };

        if let Err(error) = created.await {
            let reason = format!("{}: {error}", dir.display());
            return self.not_run(LogCollectionNotRunReason::Internal, reason);
        }

        self.job.progress("Collecting logs");

        // The directory comes last, right before the run. What fails after
        // this is nvdebug_cli's to say: the bundle stays, maybe empty, and
        // the run says how it ended.
        let status = match executable.collect(&request, &cancel).await {
            Ok(_) => LogCollectionStatus::Complete(bundle),
            Err(error) => run_status(&error, bundle),
        };

        self.ran(status)
    }
}

/// What nvdebug collects on one node type.
struct NvdebugProfile {
    /// nvdebug's name for the platform, as `nvdebug list-baseboards` prints it.
    baseboard: &'static str,
    /// Collector ids from nvdebug's catalog. The letter says how nvdebug
    /// reaches the node: R through the BMC's Redfish, I through IPMI, S
    /// through SSH to the BMC, H through the host, C for its health checks.
    /// The number picks one collector, and the comment after each id gives
    /// its catalog name. `nvdebug list-collectors -b <baseboard>` prints the
    /// ids a platform supports.
    collectors: &'static [&'static str],
}

/// A GB200 compute tray's read-only set: the collectors the GB200 firmware
/// update procedures name for firmware update triage, without
/// their three on-demand dumps, R3, R5 and R6. The procedures ask for every
/// L1 collector and at least these. RMS runs these only, as L1 holds the
/// dumps too.
//
// TODO: the dumps. They need a timeout of their own. R3's and R5's dumps
// can also push the oldest dumps out of full rings on the BMC, so the dumps
// must come after the existing dumps are read. The options:
//
// - An opt-in second run after this set, with its own timeout and its own
//   bundle ("<job id>-dumps"). This set always lands, and R2 reads the
//   existing dumps first. The job holds the node longer.
// - One run with a longer timeout per node type. The least code, but a
//   timeout loses this set too, and nvdebug decides whether R2 runs before
//   the dumps.
// - The dumps detached from the job, attached to its bundle later. The job
//   ends fast, but the work outlives it, and the next job on the node
//   meets a BMC still busy with dump tasks.
const GB200_COMPUTE: NvdebugProfile = NvdebugProfile {
    baseboard: "GB200 NVL",
    collectors: &[
        "R1",  // system_event_log
        "R2",  // manager_existing_log_dump
        "R9",  // firmware_inventory_expand_query
        "R10", // chassis_info
        "R11", // chassis_expand_query
        "R15", // manager_expand_query
        "R20", // firmware_inventory_table
        "R22", // task_details
    ],
};

/// A VR NVL72 compute tray's set: the collectors the VR NVL72 firmware
/// update procedures name, without R3 and R6, the on-demand dumps that the
/// GB200 set leaves out (see `GB200_COMPUTE`). R39 and R47 take dumps too.
/// As for GB200, the procedures ask for every L1 collector and at least
/// these.
//
// TODO: R3 and R6, as the GB200 dumps go (see `GB200_COMPUTE`'s TODO).
const VRNVL72_COMPUTE: NvdebugProfile = NvdebugProfile {
    baseboard: "Vera Rubin NVL72",
    collectors: &[
        "R1",  // system_event_log
        "R2",  // manager_existing_log_dump
        "R9",  // firmware_inventory_expand_query
        "R10", // chassis_info
        "R11", // chassis_expand_query
        "R15", // manager_expand_query
        "R20", // firmware_inventory_table
        "R22", // task_details
        "R39", // sma_debug_dump
        "R47", // manager_cpld_register_dump
        "R51", // firmware_inventory_slot_status
        "R56", // dot_actions
    ],
};

/// A GB200 switch tray's set: its BMC's Redfish logs, RMS's own. The
/// firmware update procedures name one collector for a switch tray, NVOS's
/// tech-support dump (H14).
//
// TODO: H14. It runs on the switch's NVOS host, not its BMC, so nvdebug
// needs the host login, which RMS does not pass yet. It builds an archive
// on the host and copies it back.
const GB200_SWITCH: NvdebugProfile = NvdebugProfile {
    baseboard: "GB200 NVL NvswitchTray",
    collectors: &[
        "R1",  // system_event_log
        "R2",  // manager_existing_log_dump
        "R8",  // firmware_inventory
        "R22", // task_details
    ],
};

/// A GB200 power shelf's set: the power shelf controller rows a LITE-ON
/// shelf supports. With R2, R4, R33, R34 or R59 a run ends `incomplete`.
/// The firmware update procedures ask for compute tray logs only, so this
/// set is RMS's own.
const GB200_POWERSHELF: NvdebugProfile = NvdebugProfile {
    baseboard: "PowerShelfController",
    collectors: &[
        "R8",  // firmware_inventory
        "R9",  // firmware_inventory_expand_query
        "R10", // chassis_info
        "R11", // chassis_expand_query
        "R14", // manager_info
        "R15", // manager_expand_query
        "R20", // firmware_inventory_table
        "R22", // task_details
        "R50", // chassis_serial_number
    ],
};

/// What RMS asks nvdebug for on a node type. `None`: the type collects
/// nothing yet. A VR NVL72 switch tray or power shelf has no row: the
/// procedures ask H14 of a switch tray and nothing of a shelf, and RMS's
/// own sets cover GB200 only.
fn nvdebug_profile(node_type: NodeType) -> Option<&'static NvdebugProfile> {
    match node_type {
        NodeType::ComputeGb200Nvidia => Some(&GB200_COMPUTE),
        NodeType::ComputeVrnvl72Nvidia => Some(&VRNVL72_COMPUTE),
        NodeType::SwitchGb200Nvidia => Some(&GB200_SWITCH),
        NodeType::PowershelfGb200Liteon | NodeType::PowershelfGb200Delta => Some(&GB200_POWERSHELF),

        // Listed, not `_`: a new node type fails to compile here, so whoever
        // adds it decides whether it collects.
        NodeType::ComputeGb200Wiwynn
        | NodeType::ComputeGb200Dell
        | NodeType::ComputeGb300Nvidia
        | NodeType::ComputeGb300Lenovo
        | NodeType::ComputeGb300Supermicro
        | NodeType::ComputeLp30Nvidia
        | NodeType::SwitchGb300Nvidia
        | NodeType::SwitchVrnvl72Nvidia
        | NodeType::PowershelfGb300Liteon
        | NodeType::PowershelfGb300Delta
        | NodeType::PowershelfVrnvl72Liteon
        | NodeType::PowershelfVrnvl72Delta => None,
    }
}

/// nvdebug's login for a BMC endpoint, with the TLS policy RMS applied to
/// the endpoint. The error says which part nvdebug cannot use.
fn nvdebug_bmc(endpoint: &EndpointConfig) -> std::result::Result<Bmc, String> {
    let host = Host::parse(&endpoint.endpoint.ip_address).map_err(|error| error.to_string())?;
    let port = NonZeroU16::new(endpoint.endpoint.port).ok_or("the BMC port is 0")?;
    let (user, password) = endpoint
        .credentials
        .as_ref()
        .and_then(EndpointCredentials::user_pass_secret)
        .ok_or("the BMC login is not a user and a password")?;
    let tls = if endpoint.dangerously_accept_invalid_certs {
        BmcTls::Insecure
    } else {
        BmcTls::SystemCa
    };

    let login = Login::new(host, port, user.to_owned(), password.clone())
        .map_err(|error| error.to_string())?;

    Ok(Bmc::new(login, tls))
}

/// The bundle's directory: `name` under `root`, when `name` is one plain
/// path component. Any other name would put the bundle somewhere else.
fn bundle_dir(root: &Path, name: &str) -> Option<PathBuf> {
    let mut components = Path::new(name).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(_)), None) => Some(root.join(name)),
        _ => None,
    }
}

/// The one-target request nvdebug runs for `profile`, into `dir`.
fn collect_request(
    bmc: Bmc,
    profile: &NvdebugProfile,
    dir: &Path,
    timeout: Duration,
) -> std::result::Result<CollectRequest, Error> {
    // A run has one target, so its name only has to be valid.
    let target = Target::new("node", bmc, profile.baseboard)?;
    let collectors = profile
        .collectors
        .iter()
        .map(|id| CollectorId::new(*id))
        .collect::<std::result::Result<Vec<_>, _>>()?;

    CollectRequest::new(vec![target], collectors, dir, timeout)
}

/// How a run that did not complete ended, in RMS's words. The bundle
/// exists, maybe empty. The job keeps only the status, so the error and
/// its cause go to the log.
fn run_status(error: &Error, bundle: BundleId) -> LogCollectionStatus {
    let failure = match error {
        Error::Exited(Exit::CollectionFailed) => None,
        Error::Timeout(_) => Some(LogCollectionFailure::TimedOut),
        Error::Cancelled => Some(LogCollectionFailure::Cancelled),
        Error::Unavailable(_) => Some(LogCollectionFailure::Unavailable),
        Error::Exited(_) | Error::Invalid { .. } | Error::Failed(_) => {
            Some(LogCollectionFailure::Internal)
        }
    };
    tracing::warn!(
        ?failure,
        error = error as &dyn std::error::Error,
        "log collection did not complete"
    );

    match failure {
        None => LogCollectionStatus::Incomplete(bundle),
        Some(failure) => LogCollectionStatus::Failed { failure, bundle },
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;
    use crate::domain::node::Node;
    use crate::domain::rack::{Endpoint, NodeConfig};
    use crate::nodes::NodeInstance;
    use crate::orchestrator::job_tracker::{JobTracker, JobType};

    fn bmc() -> EndpointConfig {
        EndpointConfig::with_credentials(
            Endpoint {
                ip_address: "192.0.2.10".to_owned(),
                mac_address: "00:11:22:33:44:55".to_owned(),
                port: 443,
                host_name: None,
            },
            Some(EndpointCredentials::new("admin", "password")),
            false,
        )
    }

    fn node(node_type: NodeType) -> NodeInstance {
        NodeInstance::from_config(
            &NodeConfig {
                id: "node-1".to_owned(),
                node_type,
                bmc_endpoint: Some(bmc()),
                host_endpoint: None,
                expected_inventory: None,
                recovery: None,
                runtime_config: None,
            },
            "rack",
        )
        .unwrap()
    }

    /// A stand-in for nvdebug that exits with `code`.
    fn nvdebug_exiting(dir: &Path, code: i32) -> Executable {
        let path = dir.join(format!("nvdebug-{code}"));
        std::fs::write(&path, format!("#!/bin/sh\nexit {code}\n")).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
        Executable::new(path).unwrap()
    }

    fn switched_on(executable: Executable, output_root: &Path) -> NvDebug {
        NvDebug::Enabled {
            executable,
            output_root: output_root.to_owned(),
            timeout: Duration::from_secs(30),
        }
    }

    #[tokio::test]
    async fn a_gb200_compute_tray_collects_into_the_jobs_bundle() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("bundles");
        let tracker = JobTracker::default();
        let node = node(NodeType::ComputeGb200Nvidia);

        for code in [0, 3, 1] {
            let job = tracker
                .create_job("rack", "compute-1", JobType::FirmwareUpdate)
                .unwrap();
            let nvdebug = switched_on(nvdebug_exiting(dir.path(), code), &root);
            let collector = nvdebug.collector_for(&job, LogCollectionTrigger::StepFailed);
            let bundle = BundleId::new(job.id().to_string()).unwrap();
            let status = match code {
                0 => LogCollectionStatus::Complete(bundle),
                3 => LogCollectionStatus::Incomplete(bundle),
                _ => LogCollectionStatus::Failed {
                    failure: LogCollectionFailure::Internal,
                    bundle,
                },
            };

            assert_eq!(
                node.collect_logs(&collector).await,
                LogCollectionAttempt::Ran(LogCollectionRun::new(
                    LogCollectionTrigger::StepFailed,
                    status
                )),
                "exit {code}"
            );
            let bundle = std::fs::metadata(root.join(job.id().to_string())).unwrap();
            assert_eq!(bundle.permissions().mode() & 0o777, 0o700, "exit {code}");
            let status = tracker.get_job(job.id().as_ref()).unwrap();
            assert_eq!(status.state_description, "Collecting logs", "exit {code}");
        }
    }

    #[tokio::test]
    async fn the_other_collecting_types_pass_their_bmc() {
        let dir = tempfile::tempdir().unwrap();
        let tracker = JobTracker::default();
        let nvdebug = switched_on(nvdebug_exiting(dir.path(), 0), dir.path());

        for node_type in [
            NodeType::ComputeVrnvl72Nvidia,
            NodeType::SwitchGb200Nvidia,
            NodeType::PowershelfGb200Liteon,
            NodeType::PowershelfGb200Delta,
        ] {
            let job = tracker
                .create_job("rack", "node-1", JobType::FirmwareUpdate)
                .unwrap();
            let collector = nvdebug.collector_for(&job, LogCollectionTrigger::StepFailed);

            assert_eq!(
                node(node_type).collect_logs(&collector).await,
                LogCollectionAttempt::Ran(LogCollectionRun::new(
                    LogCollectionTrigger::StepFailed,
                    LogCollectionStatus::Complete(BundleId::new(job.id().to_string()).unwrap())
                )),
                "{node_type:?}"
            );
        }
    }

    /// The GB300 and VR shelves wrap a GB200 shelf built with the GB200
    /// type, so a forward to it would run the GB200 row on them.
    #[tokio::test]
    async fn the_gb300_and_vr_shelves_collect_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let tracker = JobTracker::default();
        let job = tracker
            .create_job("rack", "node-1", JobType::FirmwareUpdate)
            .unwrap();
        let nvdebug = switched_on(nvdebug_exiting(dir.path(), 0), dir.path());
        let collector = nvdebug.collector_for(&job, LogCollectionTrigger::StepFailed);

        for node_type in [
            NodeType::PowershelfGb300Liteon,
            NodeType::PowershelfGb300Delta,
            NodeType::PowershelfVrnvl72Liteon,
            NodeType::PowershelfVrnvl72Delta,
        ] {
            assert_eq!(
                node(node_type).collect_logs(&collector).await,
                LogCollectionAttempt::Unsupported,
                "{node_type:?}"
            );
        }
    }

    /// The VR switch passes the call to the GB200 switch it wraps, which
    /// keeps the VR type. With the GB200 type it would run the GB200 row.
    #[tokio::test]
    async fn the_vr_switch_collects_under_its_own_type() {
        let dir = tempfile::tempdir().unwrap();
        let tracker = JobTracker::default();
        let job = tracker
            .create_job("rack", "node-1", JobType::FirmwareUpdate)
            .unwrap();
        let nvdebug = switched_on(nvdebug_exiting(dir.path(), 0), dir.path());
        let collector = nvdebug.collector_for(&job, LogCollectionTrigger::StepFailed);

        assert_eq!(
            node(NodeType::SwitchVrnvl72Nvidia)
                .collect_logs(&collector)
                .await,
            LogCollectionAttempt::Unsupported
        );
    }

    #[tokio::test]
    async fn nothing_runs_when_off_cancelled_without_a_login_or_not_a_collecting_type() {
        let dir = tempfile::tempdir().unwrap();
        let tracker = JobTracker::default();
        let job = tracker
            .create_job("rack", "compute-1", JobType::FirmwareUpdate)
            .unwrap();
        let cancelled = tracker
            .create_job("rack", "compute-2", JobType::FirmwareUpdate)
            .unwrap();
        cancelled.cancellation_token().cancel();
        let bmc = bmc();

        let not_run = |reason| {
            LogCollectionAttempt::NotRun(LogCollectionNotRun::new(
                LogCollectionTrigger::StepFailed,
                reason,
            ))
        };
        let off = NvDebug::default();
        let ready = switched_on(nvdebug_exiting(dir.path(), 0), dir.path());
        let cases = [
            (
                &off,
                &job,
                NodeType::ComputeGb200Nvidia,
                Some(&bmc),
                LogCollectionAttempt::Disabled,
            ),
            (
                &ready,
                &job,
                NodeType::ComputeGb300Nvidia,
                Some(&bmc),
                LogCollectionAttempt::Unsupported,
            ),
            (
                &ready,
                &job,
                NodeType::ComputeGb200Nvidia,
                None,
                not_run(LogCollectionNotRunReason::Unavailable),
            ),
            (
                &ready,
                &cancelled,
                NodeType::ComputeGb200Nvidia,
                Some(&bmc),
                not_run(LogCollectionNotRunReason::Cancelled),
            ),
        ];
        for (nvdebug, job, node_type, bmc, attempt) in cases {
            let collector = nvdebug.collector_for(job, LogCollectionTrigger::StepFailed);

            assert_eq!(
                collector.collect(node_type, bmc).await,
                attempt,
                "{node_type:?} {attempt:?}"
            );
        }
        // No run started, so no bundle directory either.
        assert!(!dir.path().join(cancelled.id().to_string()).exists());
    }

    #[test]
    fn switched_on_without_an_nvdebug_path_rms_does_not_start() {
        let config = |enabled, path: Option<&str>| RmsLogCollectionConfig {
            enabled,
            nvdebug_path: path.map(|path| PathBuf::from(path).try_into().unwrap()),
            ..Default::default()
        };

        assert!(NvDebug::new(&config(true, None)).is_err());
        assert!(matches!(
            NvDebug::new(&config(false, None)).unwrap(),
            NvDebug::Disabled
        ));
        assert!(matches!(
            NvDebug::new(&config(true, Some("/opt/nvdebug/nvdebug"))).unwrap(),
            NvDebug::Enabled { .. }
        ));
    }

    #[test]
    fn the_collection_before_a_recovery_names_its_own_bundle() {
        let tracker = JobTracker::default();
        let job = tracker
            .create_job("rack", "compute-1", JobType::FirmwareUpdate)
            .unwrap();
        let nvdebug = NvDebug::default();

        assert_eq!(
            nvdebug
                .collector_for(&job, LogCollectionTrigger::StepFailed)
                .bundle,
            job.id().to_string()
        );
        assert_eq!(
            nvdebug
                .collector_for(&job, LogCollectionTrigger::ComponentInRecovery)
                .bundle,
            format!("{}-before-recovery", job.id())
        );
    }

    #[test]
    fn a_bundle_name_must_be_one_directory_name() {
        let root = Path::new("/var/lib/rms/log-bundles");

        assert_eq!(bundle_dir(root, "job-1"), Some(root.join("job-1")));
        for name in ["", ".", "..", "a/b", "/etc"] {
            assert_eq!(bundle_dir(root, name), None, "{name:?}");
        }
    }
}
