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

//! gRPC adapter for discovering jobs without a job ID.

use chrono::{DateTime, Utc};
use librms::protos::rack_manager as rm;
use sha2::{Digest, Sha256};
use tonic::Status;
use uuid::Uuid;

use super::conversions::{timestamp_from_datetime, workflow_type_filter};
use crate::orchestrator::job_lifecycle::listing::{
    JobListKind, JobListQuery, JobListScope, JobSummary,
};
use crate::orchestrator::job_tracker::JobTracker;

const DEFAULT_PAGE_SIZE: u32 = 100;
const MAX_PAGE_SIZE: u32 = 500;

pub(super) fn list_jobs(
    tracker: &JobTracker,
    kind: JobListKind,
    request: rm::ListJobsRequest,
) -> Result<rm::ListJobsResponse, Status> {
    let page_size = match request.page_size {
        0 => DEFAULT_PAGE_SIZE,
        n => n.min(MAX_PAGE_SIZE),
    } as usize;
    let workflow = rm::WorkflowType::try_from(request.workflow_type)
        .map_err(|_| Status::invalid_argument("unknown workflow_type"))?;
    let scope = JobListScope {
        rack_id: &request.rack_id,
        node_id: &request.node_id,
        workflow_type: workflow_type_filter(workflow),
    };
    let scope_key = cursor_scope(kind, scope);
    let before = decode_cursor(&request.page_token, &scope_key)?;
    let mut rows = tracker.list_jobs(&JobListQuery {
        scope,
        kind,
        before,
        limit: page_size + 1,
    });
    let mut next_page_token = String::new();
    if rows.len() > page_size {
        rows.truncate(page_size);
        let last = &rows[page_size - 1];
        next_page_token = format!(
            "{scope_key}/{}/{}",
            last.created_at.to_rfc3339(),
            last.job_id
        );
    }
    Ok(rm::ListJobsResponse {
        jobs: rows.into_iter().map(Into::into).collect(),
        next_page_token,
    })
}

// Bind the position to the RPC and its exact filters without echoing arbitrary-length IDs.
// The token is a seek key, not an authorization credential.
fn cursor_scope(kind: JobListKind, scope: JobListScope<'_>) -> String {
    let mut hash = Sha256::new();
    for field in [
        match kind {
            JobListKind::Active => "active",
            JobListKind::History => "history",
        },
        scope.rack_id,
        scope.node_id,
    ] {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field.as_bytes());
    }
    if let Some(workflow) = scope.workflow_type {
        let value = rm::WorkflowType::from(workflow) as i32;
        hash.update(value.to_be_bytes());
    }
    format!("v1/{:x}", hash.finalize())
}

fn decode_cursor<'a>(
    token: &'a str,
    scope_key: &str,
) -> Result<Option<(DateTime<Utc>, &'a str)>, Status> {
    if token.is_empty() {
        return Ok(None);
    }
    let invalid = || Status::invalid_argument("invalid page_token for this RPC and filters");
    if token.len() > 160 {
        return Err(invalid());
    }
    let (timestamp, id) = token
        .strip_prefix(scope_key)
        .and_then(|s| s.strip_prefix('/'))
        .and_then(|s| s.split_once('/'))
        .ok_or_else(invalid)?;
    let created_at = timestamp.parse::<DateTime<Utc>>().map_err(|_| invalid())?;
    Uuid::try_parse(id).map_err(|_| invalid())?;
    Ok(Some((created_at, id)))
}

impl From<JobSummary> for rm::JobSummary {
    fn from(job: JobSummary) -> Self {
        Self {
            job_id: job.job_id.into(),
            parent_job_id: job.parent_job_id.map(Into::into),
            workflow_type: rm::WorkflowType::from(job.workflow_type).into(),
            execution_state: rm::JobExecutionState::from(job.state).into(),
            state_description: job.description,
            rack_id: job.rack_id,
            node_id: job.node_id,
            created_at: Some(timestamp_from_datetime(job.created_at)),
            updated_at: Some(timestamp_from_datetime(job.updated_at)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::job_lifecycle::{JobError, JobFailure, JobScope, JobType};
    use std::time::Duration;

    fn request(rack_id: &str, node_id: &str) -> rm::ListJobsRequest {
        rm::ListJobsRequest {
            rack_id: rack_id.into(),
            node_id: node_id.into(),
            ..Default::default()
        }
    }

    #[test]
    fn lists_workflows_and_children_by_own_ids_but_not_internal_holds() {
        let tracker = JobTracker::new();
        let parent = tracker
            .create_parent_job("r1", JobType::FirmwareUpdate)
            .unwrap();
        let a = tracker
            .create_child_job(&parent, "r1", "n1", JobType::FirmwareUpdate)
            .unwrap();
        let b = tracker
            .create_child_job(&parent, "r1", "n2", JobType::FirmwareUpdate)
            .unwrap();
        let other = tracker
            .create_visible_workflow_job_if_node_idle("r2", "n1", JobType::SwitchCertificate)
            .unwrap();
        other.progress("Installing certificate");
        let _hold = tracker
            .create_job_if_node_idle("r2", "held", JobType::ColdRebootSequence)
            .unwrap();
        let _guard = tracker
            .reserve_mutation(vec![JobScope::LogicalNode {
                rack_id: "r1".into(),
                node_id: "reserved".into(),
            }])
            .unwrap();

        let active = |rack, node| {
            list_jobs(&tracker, JobListKind::Active, request(rack, node))
                .unwrap()
                .jobs
        };
        assert_eq!(active("", "").len(), 4);
        assert_eq!(active("r1", "").len(), 3);
        // An unchanged parent isn't touched just because a client lists again.
        assert_eq!(active("r1", ""), active("r1", ""));
        assert_eq!(active("", "n1").len(), 2);
        assert!(active("R1", "n1").is_empty());
        assert!(active("r1", "reserved").is_empty());
        let jobs = active("r1", "n1");
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].job_id, a.id().as_ref());
        assert_eq!(jobs[0].parent_job_id.as_deref(), Some(parent.as_str()));
        assert_eq!(jobs[0].workflow_type(), rm::WorkflowType::FirmwareUpdate);
        assert_eq!(jobs[0].execution_state(), rm::JobExecutionState::Queued);
        let jobs = active("r2", "n1");
        assert_eq!(jobs[0].workflow_type(), rm::WorkflowType::SwitchCertificate);
        assert_eq!(jobs[0].execution_state(), rm::JobExecutionState::Running);
        assert_eq!(jobs[0].state_description, "Installing certificate");
        assert!(jobs[0].parent_job_id.is_none());
        assert!(jobs[0].created_at.is_some() && jobs[0].updated_at.is_some());

        a.complete("Updated", "{}");
        let listed_parent = active("r1", "")
            .into_iter()
            .find(|job| job.job_id == parent)
            .unwrap();
        assert_eq!(
            listed_parent.state_description,
            "Batch firmware update in progress (1/2 complete, 1 queued)"
        );
        b.fail(JobFailure::new(JobError::Other, "Failed to upload"));
        // No GetJobStatus poll. Listing must classify the batch as failed on its own.
        let history = list_jobs(&tracker, JobListKind::History, request("r1", ""))
            .unwrap()
            .jobs;
        assert_eq!(history.len(), 3);
        assert!(history.iter().any(|j| j.job_id == parent && j.execution_state() == rm::JobExecutionState::Failed));
        assert!(
            history
                .iter()
                .any(|j| j.node_id == "n1"
                    && j.execution_state() == rm::JobExecutionState::Completed)
        );
        assert!(
            history
                .iter()
                .any(|j| j.node_id == "n2" && j.execution_state() == rm::JobExecutionState::Failed)
        );
        assert!(active("r1", "").is_empty());
    }

    #[test]
    fn workflow_filter_applies_before_pagination_in_active_jobs_and_history() {
        let tracker = JobTracker::new();
        let firmware = tracker
            .create_visible_workflow_job_if_node_idle("r", "compute", JobType::FirmwareUpdate)
            .unwrap();
        let certificate = tracker
            .create_visible_workflow_job_if_node_idle("r", "switch", JobType::SwitchCertificate)
            .unwrap();
        let firmware_id = firmware.id().to_string();
        let certificate_id = certificate.id().to_string();
        let request = rm::ListJobsRequest {
            workflow_type: rm::WorkflowType::FirmwareUpdate.into(),
            page_size: 1,
            ..request("r", "")
        };
        let active = list_jobs(&tracker, JobListKind::Active, request.clone()).unwrap();
        assert_eq!(active.jobs.len(), 1);
        assert_eq!(active.jobs[0].job_id, firmware_id);
        assert!(active.next_page_token.is_empty());

        firmware.complete("Updated", "");
        certificate.complete("Configured", "");
        let history = list_jobs(
            &tracker,
            JobListKind::History,
            rm::ListJobsRequest {
                workflow_type: rm::WorkflowType::SwitchCertificate.into(),
                ..request
            },
        )
        .unwrap();
        assert_eq!(history.jobs.len(), 1);
        assert_eq!(history.jobs[0].job_id, certificate_id);
        assert!(history.next_page_token.is_empty());
    }

    #[test]
    fn unknown_workflow_filter_is_invalid() {
        let error = list_jobs(
            &JobTracker::new(),
            JobListKind::Active,
            rm::ListJobsRequest {
                workflow_type: i32::MAX,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn cursor_survives_a_moved_job_and_rejects_different_filters_or_rpc() {
        let tracker = JobTracker::new();
        let mut handles: Vec<_> = (0..4)
            .map(|i| {
                tracker
                    .create_visible_workflow_job_if_node_idle(
                        "r",
                        &i.to_string(),
                        JobType::FirmwareUpdate,
                    )
                    .unwrap()
            })
            .collect();
        let full = list_jobs(&tracker, JobListKind::Active, request("r", ""))
            .unwrap()
            .jobs;
        let req = rm::ListJobsRequest {
            page_size: 2,
            workflow_type: rm::WorkflowType::FirmwareUpdate.into(),
            ..request("r", "")
        };
        let first = list_jobs(&tracker, JobListKind::Active, req.clone()).unwrap();
        assert_eq!(first.jobs, full[..2]);
        assert!(!first.next_page_token.is_empty());
        let cursor_id = &first.jobs[1].job_id;
        let idx = handles
            .iter()
            .position(|h| h.id().as_ref() == cursor_id)
            .unwrap();
        handles.swap_remove(idx).complete("Done", "");

        let next = rm::ListJobsRequest {
            page_token: first.next_page_token,
            ..req
        };
        let second = list_jobs(&tracker, JobListKind::Active, next.clone()).unwrap();
        assert_eq!(second.jobs, full[2..]);
        assert!(second.next_page_token.is_empty());
        assert_eq!(
            list_jobs(&tracker, JobListKind::History, next.clone())
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );
        for bad in [
            rm::ListJobsRequest {
                node_id: "other".into(),
                ..next.clone()
            },
            rm::ListJobsRequest {
                rack_id: String::new(),
                ..next.clone()
            },
            rm::ListJobsRequest {
                page_token: "malformed".into(),
                ..next.clone()
            },
            rm::ListJobsRequest {
                workflow_type: rm::WorkflowType::SwitchCertificate.into(),
                ..next.clone()
            },
            rm::ListJobsRequest {
                workflow_type: rm::WorkflowType::Unspecified.into(),
                ..next
            },
        ] {
            assert_eq!(
                list_jobs(&tracker, JobListKind::Active, bad)
                    .unwrap_err()
                    .code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[test]
    fn default_page_has_one_hundred_jobs_and_large_requests_are_capped_at_five_hundred() {
        let tracker = JobTracker::new();
        let _jobs: Vec<_> = (0..501)
            .map(|i| {
                tracker
                    .create_visible_workflow_job_if_node_idle(
                        "r",
                        &i.to_string(),
                        JobType::FirmwareUpdate,
                    )
                    .unwrap()
            })
            .collect();
        let first = list_jobs(&tracker, JobListKind::Active, request("", "")).unwrap();
        assert_eq!(first.jobs.len(), 100);
        assert!(!first.next_page_token.is_empty());
        let second = list_jobs(
            &tracker,
            JobListKind::Active,
            rm::ListJobsRequest {
                page_token: first.next_page_token,
                ..request("", "")
            },
        )
        .unwrap();
        assert_eq!(second.jobs.len(), 100);
        assert_ne!(first.jobs[99].job_id, second.jobs[0].job_id);

        for size in [500, 501, u32::MAX] {
            let full = list_jobs(
                &tracker,
                JobListKind::Active,
                rm::ListJobsRequest {
                    page_size: size,
                    ..request("", "")
                },
            )
            .unwrap();
            assert_eq!(full.jobs.len(), 500);
            assert!(!full.next_page_token.is_empty());
            let next = list_jobs(
                &tracker,
                JobListKind::Active,
                rm::ListJobsRequest {
                    page_token: full.next_page_token,
                    ..request("", "")
                },
            )
            .unwrap();
            assert_eq!(next.jobs.len(), 1);
            assert!(next.next_page_token.is_empty());
        }
    }

    #[test]
    fn history_disappears_on_eviction_or_process_restart() {
        let tracker = JobTracker::with_retention_limits(Duration::from_secs(60), 10);
        let j = tracker
            .create_visible_workflow_job_if_node_idle("r", "n", JobType::FirmwareUpdate)
            .unwrap();
        let id = j.id().clone();
        j.complete("Done", "{}");
        let history = |t: &JobTracker| {
            list_jobs(t, JobListKind::History, request("", ""))
                .unwrap()
                .jobs
        };
        assert_eq!(history(&tracker).len(), 1);
        assert!(history(&JobTracker::new()).is_empty());
        tracker
            .registry()
            .age_job_for_test(&id, Duration::from_secs(61));
        tracker.registry().cleanup_expired();
        assert!(history(&tracker).is_empty());
    }
}
