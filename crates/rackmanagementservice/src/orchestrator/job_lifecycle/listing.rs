/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! Keyset-paged views of pollable workflows in the live job registry.

use chrono::{DateTime, Utc};

use super::{JobId, JobSnapshot, JobState, JobType};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JobListKind {
    Active,
    History,
}

#[derive(Default, Clone, Copy)]
pub(crate) struct JobListScope<'a> {
    pub rack_id: &'a str,
    pub node_id: &'a str,
    pub workflow_type: Option<JobType>,
}

impl JobListScope<'_> {
    pub(super) fn matches(self, job: &JobSnapshot) -> bool {
        (self.rack_id.is_empty() || self.rack_id == job.rack_id)
            && (self.node_id.is_empty() || self.node_id == job.node_id)
            && self
                .workflow_type
                .is_none_or(|ty| job.workflow_type == Some(ty))
    }
}

pub(crate) struct JobListQuery<'a> {
    pub scope: JobListScope<'a>,
    pub kind: JobListKind,
    /// Exclusive boundary in descending (creation time, job ID) order.
    pub before: Option<(DateTime<Utc>, &'a str)>,
    /// Includes the caller's lookahead row to determine whether another page exists.
    pub limit: usize,
}

pub(crate) struct JobSummary {
    pub job_id: JobId,
    pub parent_job_id: Option<JobId>,
    pub workflow_type: JobType,
    pub state: JobState,
    pub description: String,
    pub rack_id: String,
    pub node_id: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

pub(super) fn select_page<'a>(
    snapshots: impl Iterator<Item = &'a JobSnapshot>,
    query: &JobListQuery<'_>,
) -> Vec<JobSummary> {
    let mut matches: Vec<_> = snapshots
        .filter(|job| {
            job.state.is_terminal() == (query.kind == JobListKind::History)
                && query.scope.matches(job)
                && query
                    .before
                    .is_none_or(|before| (job.created_at, job.job_id.as_ref()) < before)
        })
        // Untyped records are internal, e.g. cold-reboot holds or cache-cleanup supervisors.
        .filter_map(|job| Some((job, job.workflow_type?)))
        .collect();

    // Partition borrowed records before sorting: only page-sized summaries are copied.
    let newest_first = |a: &(&JobSnapshot, JobType), b: &(&JobSnapshot, JobType)| {
        (b.0.created_at, b.0.job_id.as_ref()).cmp(&(a.0.created_at, a.0.job_id.as_ref()))
    };
    if matches.len() > query.limit {
        matches.select_nth_unstable_by(query.limit, newest_first);
        matches.truncate(query.limit);
    }
    matches.sort_unstable_by(newest_first);
    matches
        .into_iter()
        .map(|(job, workflow_type)| JobSummary {
            job_id: job.job_id.clone(),
            parent_job_id: job.parent_job_id.clone(),
            workflow_type,
            state: job.state.execution_state(),
            description: job.status_description(),
            rack_id: job.rack_id.clone(),
            node_id: job.node_id.clone(),
            created_at: job.created_at,
            updated_at: job.updated_at,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::job_tracker::JobTracker;

    #[test]
    fn equal_timestamps_page_by_descending_job_id_without_duplicates() {
        let tracker = JobTracker::new();
        let handle = tracker
            .create_visible_workflow_job_if_node_idle("r", "n", JobType::FirmwareUpdate)
            .unwrap();
        let snapshot = tracker.registry().get(handle.id()).unwrap();
        let rows = ["a", "c", "b"].map(|id| JobSnapshot {
            job_id: JobId::from(id),
            ..snapshot.clone()
        });
        let mut query = JobListQuery {
            kind: JobListKind::Active,
            scope: JobListScope::default(),
            before: None,
            limit: 2,
        };
        let first = select_page(rows.iter(), &query);
        assert_eq!(
            first.iter().map(|j| j.job_id.as_ref()).collect::<Vec<_>>(),
            ["c", "b"]
        );
        query.before = Some((snapshot.created_at, "b"));
        let next = select_page(rows.iter(), &query);
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].job_id.as_ref(), "a");
    }
}
