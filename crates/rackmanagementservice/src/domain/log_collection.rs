// SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! A job's log collections, as the job status reports them.
//!
//! A job collects logs at a collection point: a failed step, or a component
//! found in recovery state. Each collection adds one [`LogCollectionRun`] to
//! the job.
//!
//! These types, and the API they map to, are RMS's own and stay with RMS.
//! The collector behind them is not: it is nvdebug's command line, launched
//! through `nvdebug_cli`. So the statuses here describe a collection in RMS's
//! terms, and do not mirror the command line's exit codes. Mapping those
//! codes is the launcher's concern (`nvdebug_cli::Exit`).

/// A job's log collections.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum LogCollection {
    /// No collection point reached, or the node type collects nothing.
    #[default]
    NotCollected,

    /// A collection point was reached with collection switched off in the
    /// configuration, so no collection ran.
    Disabled,

    /// One entry per collection, in the order the collections ended.
    /// Never empty when built through [`LogCollection::record`].
    Enabled(Vec<LogCollectionEntry>),
}

impl LogCollection {
    /// Adds what one collection point gave. A switched-off collection marks
    /// the job disabled. A run makes the job's collections enabled, unless
    /// the job is disabled: then the run is dropped with a warning.
    pub fn record(&mut self, attempt: LogCollectionAttempt) {
        // The job's record does not see the configuration, only the
        // collector does. So the attempt is what tells the record that
        // collection is switched off.
        if matches!(attempt, LogCollectionAttempt::Disabled) {
            *self = Self::Disabled;
            return;
        }

        let entry = match attempt {
            LogCollectionAttempt::Disabled | LogCollectionAttempt::Unsupported => return,
            LogCollectionAttempt::Ran(run) => LogCollectionEntry::Ran(run),
            LogCollectionAttempt::NotRun(not_run) => LogCollectionEntry::NotRun(not_run),
        };

        match self {
            Self::Disabled => {
                // TODO: constrain the types, so that a job whose collection
                // is switched off cannot get a run, and this arm goes.
                tracing::warn!(
                    "log collection run dropped; collection is switched off for this job"
                );
            }
            Self::Enabled(entries) => entries.push(entry),
            Self::NotCollected => *self = Self::Enabled(vec![entry]),
        }
    }
}

/// What one collection point gave the job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogCollectionAttempt {
    /// Collection is switched off in the configuration, so none ran.
    Disabled,

    /// The node type has nothing to collect, so none ran.
    Unsupported,

    /// The collector started and ended.
    Ran(LogCollectionRun),

    /// Collection applies to the node, and the collector did not start.
    NotRun(LogCollectionNotRun),
}

/// One collection a job recorded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogCollectionEntry {
    Ran(LogCollectionRun),
    NotRun(LogCollectionNotRun),
}

/// One collection of a job that started: what made the job collect, and
/// how it ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogCollectionRun {
    trigger: LogCollectionTrigger,
    status: LogCollectionStatus,
}

impl LogCollectionRun {
    pub fn new(trigger: LogCollectionTrigger, status: LogCollectionStatus) -> Self {
        Self { trigger, status }
    }

    pub fn trigger(&self) -> LogCollectionTrigger {
        self.trigger
    }

    pub fn status(&self) -> &LogCollectionStatus {
        &self.status
    }

    /// A collection that started always made a bundle, maybe empty.
    pub fn bundle_id(&self) -> &BundleId {
        match &self.status {
            LogCollectionStatus::Complete(bundle)
            | LogCollectionStatus::Incomplete(bundle)
            | LogCollectionStatus::Failed { bundle, .. } => bundle,
        }
    }
}

/// One collection of a job that did not start: what made the job collect,
/// and what kept the collector from starting. No bundle exists.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogCollectionNotRun {
    trigger: LogCollectionTrigger,
    reason: LogCollectionNotRunReason,
}

impl LogCollectionNotRun {
    pub fn new(trigger: LogCollectionTrigger, reason: LogCollectionNotRunReason) -> Self {
        Self { trigger, reason }
    }

    pub fn trigger(&self) -> LogCollectionTrigger {
        self.trigger
    }

    pub fn reason(&self) -> LogCollectionNotRunReason {
        self.reason
    }
}

/// What made a job collect logs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogCollectionTrigger {
    /// A step of the job failed; taken at the failure.
    StepFailed,

    /// A component was in recovery state; taken before its recovery.
    ComponentInRecovery,
}

/// How a collection that started ended. Each status names the bundle the
/// collection made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogCollectionStatus {
    /// Every requested log was collected.
    Complete(BundleId),

    /// The collection ran to its end with some logs, or none.
    Incomplete(BundleId),

    /// The collection did not end as planned. The bundle holds what came
    /// before the failure.
    Failed {
        failure: LogCollectionFailure,
        bundle: BundleId,
    },
}

/// Why a collection that started failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogCollectionFailure {
    /// Stopped at its time limit; the bundle holds what came before.
    TimedOut,

    /// The job was cancelled while the collection ran.
    Cancelled,

    /// The collector's executable could not be used.
    Unavailable,

    /// RMS stopped while the collection ran.
    Interrupted,

    /// The collector failed.
    Internal,
}

/// Why a collection did not start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogCollectionNotRunReason {
    /// The job was cancelled before the collection started.
    Cancelled,

    /// The node offers no usable BMC endpoint or login.
    Unavailable,

    /// RMS failed to prepare the collection, for example create the bundle's
    /// directory.
    Internal,
}

/// A log bundle's id: an opaque, non-empty string.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BundleId(String);

impl BundleId {
    /// None for an empty id: a bundle always has a name.
    pub fn new(id: impl Into<String>) -> Option<Self> {
        let id = id.into();
        (!id.is_empty()).then_some(Self(id))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bundle_id_is_never_empty() {
        assert_eq!(BundleId::new(""), None);
        assert_eq!(
            BundleId::new("job-1").map(|id| id.as_str().to_owned()),
            Some("job-1".to_owned())
        );
    }

    #[test]
    fn recording_moves_a_job_from_not_collected_to_disabled_or_enabled() {
        // SAFETY: the literal is not empty.
        let bundle = BundleId::new("job-1").expect("not empty");
        let run = LogCollectionRun::new(
            LogCollectionTrigger::StepFailed,
            LogCollectionStatus::Complete(bundle),
        );

        let mut unsupported = LogCollection::default();
        unsupported.record(LogCollectionAttempt::Unsupported);
        assert_eq!(unsupported, LogCollection::NotCollected);

        let mut disabled = LogCollection::default();
        disabled.record(LogCollectionAttempt::Disabled);
        disabled.record(LogCollectionAttempt::Unsupported);
        disabled.record(LogCollectionAttempt::Ran(run.clone()));
        assert_eq!(disabled, LogCollection::Disabled);

        let not_run = LogCollectionNotRun::new(
            LogCollectionTrigger::StepFailed,
            LogCollectionNotRunReason::Unavailable,
        );
        let mut enabled = LogCollection::default();
        enabled.record(LogCollectionAttempt::Ran(run.clone()));
        enabled.record(LogCollectionAttempt::Unsupported);
        enabled.record(LogCollectionAttempt::NotRun(not_run.clone()));
        assert_eq!(
            enabled,
            LogCollection::Enabled(vec![
                LogCollectionEntry::Ran(run),
                LogCollectionEntry::NotRun(not_run),
            ])
        );
    }

    #[test]
    fn a_run_names_its_bundle_however_it_ended() {
        // SAFETY: the literal is not empty.
        let bundle = BundleId::new("job-1").expect("not empty");
        let run = |status| LogCollectionRun::new(LogCollectionTrigger::StepFailed, status);

        assert_eq!(
            run(LogCollectionStatus::Incomplete(bundle.clone())).bundle_id(),
            &bundle
        );
        assert_eq!(
            run(LogCollectionStatus::Failed {
                failure: LogCollectionFailure::TimedOut,
                bundle: bundle.clone(),
            })
            .bundle_id(),
            &bundle
        );
    }
}
