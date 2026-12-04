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

//! Recovery when an ApplyStoredFirmwareObject response is lost.

use super::*;

async fn connect(server: &E2eServer) -> RackManagerClient<tonic::transport::Channel> {
    RackManagerClient::connect(format!("http://127.0.0.1:{}", server.port))
        .await
        .unwrap()
}

// Consume the original client so tests cannot reuse its connection or the apply response IDs.
async fn submit_and_disconnect(server: &E2eServer, mut client: E2eClient, nodes: Vec<NodeInfo>) {
    let package = server.make_synthetic_compute_fwpkg("compute-bmc.fwpkg");
    let object_id = client
        .add_firmware_object(AddFirmwareObjectRequest {
            config_json: apply_firmware_object_file_config_json(package.to_str().unwrap()),
            hardware_type: "gb200".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .object
        .unwrap()
        .id;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if client
                .get_firmware_object(GetFirmwareObjectRequest {
                    id: object_id.clone(),
                })
                .await
                .unwrap()
                .into_inner()
                .object
                .unwrap()
                .available
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("stored package must be ready");
    drop(
        client
            .apply_stored_firmware_object(ApplyStoredFirmwareObjectRequest {
                object_id,
                rack_id: "rack-01".into(),
                firmware_type: "prod".into(),
                nodes: Some(NodeSet { nodes }),
                ..Default::default()
            })
            .await
            .unwrap(),
    );
}

fn filter(node: &str, workflow_type: WorkflowType) -> ListJobsRequest {
    ListJobsRequest {
        rack_id: "rack-01".into(),
        node_id: node.into(),
        workflow_type: workflow_type.into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn reconnect_finds_active_stored_apply_and_polls_parent() {
    // Hold the BMC handshake open until discovery finishes; no sleep/race with firmware completion.
    let bmc = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (mut server, client) = start_server_with_fast_compute_firmware().await;
    let node = compute_node("c-01", "rack-01", bmc.local_addr().unwrap().port());
    submit_and_disconnect(&server, client, vec![node]).await;

    let mut fresh = connect(&server).await;
    assert!(
        fresh
            .list_active_jobs(filter("c-01", WorkflowType::SwitchCertificate))
            .await
            .unwrap()
            .into_inner()
            .jobs
            .is_empty()
    );
    let page = fresh
        .list_active_jobs(filter("c-01", WorkflowType::FirmwareUpdate))
        .await
        .unwrap()
        .into_inner();
    let [child] = page.jobs.as_slice() else {
        panic!("expected one active node job: {page:?}")
    };
    assert_eq!(child.workflow_type(), WorkflowType::FirmwareUpdate);
    assert!(matches!(
        child.execution_state(),
        JobExecutionState::Running | JobExecutionState::Queued
    ));
    let states = fresh
        .get_job_status(GetJobStatusRequest {
            job_id: child.parent_job_id.clone().unwrap(),
            include_child_job_states: true,
        })
        .await
        .unwrap()
        .into_inner()
        .job_states;
    assert_eq!(states.len(), 2);
    assert_eq!(states[0].execution_state(), JobExecutionState::Running);
    assert_eq!(states[1].job_id, child.job_id);
    server.stop();
}

#[tokio::test]
async fn reconnect_after_stored_apply_finds_success_and_failure_by_node() {
    let good = RedfishSimulator::builder()
        .add_gb200_compute(0)
        .start()
        .await;
    let bad = RedfishSimulator::builder()
        .add_gb200_compute(0)
        .with_firmware_failure_rate(1.0)
        .start()
        .await;
    let (mut server, client) = start_server_with_fast_compute_firmware().await;
    submit_and_disconnect(
        &server,
        client,
        vec![
            compute_node("good", "rack-01", good.ports()[0]),
            compute_node("bad", "rack-01", bad.ports()[0]),
        ],
    )
    .await;

    // Synchronize with actual completion before reconnecting. No client has polled a job by ID.
    let mut observer = connect(&server).await;
    tokio::time::timeout(SIMULATED_FIRMWARE_OBJECT_APPLY_TIMEOUT, async {
        while observer
            .list_job_history(filter("", WorkflowType::Unspecified))
            .await
            .unwrap()
            .into_inner()
            .jobs
            .len()
            != 3
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("batch and both node jobs should finish");
    drop(observer);

    let mut fresh = connect(&server).await;
    assert!(
        fresh
            .list_active_jobs(filter("", WorkflowType::Unspecified))
            .await
            .unwrap()
            .into_inner()
            .jobs
            .is_empty()
    );
    assert!(
        fresh
            .list_job_history(filter("", WorkflowType::SwitchCertificate))
            .await
            .unwrap()
            .into_inner()
            .jobs
            .is_empty()
    );
    for (node, outcome) in [
        ("good", JobExecutionState::Completed),
        ("bad", JobExecutionState::Failed),
    ] {
        let page = fresh
            .list_job_history(filter(node, WorkflowType::FirmwareUpdate))
            .await
            .unwrap()
            .into_inner();
        let [child] = page.jobs.as_slice() else {
            panic!("expected one terminal node job: {page:?}")
        };
        assert_eq!(child.workflow_type(), WorkflowType::FirmwareUpdate);
        assert_eq!(child.execution_state(), outcome);
        let states = fresh
            .get_job_status(GetJobStatusRequest {
                job_id: child.parent_job_id.clone().unwrap(),
                include_child_job_states: true,
            })
            .await
            .unwrap()
            .into_inner()
            .job_states;
        assert_eq!(states[0].execution_state(), JobExecutionState::Failed);
        let detail = states.iter().find(|j| j.job_id == child.job_id).unwrap();
        assert_eq!(detail.execution_state(), outcome);
        assert!(!detail.result_json.is_empty());
    }
    server.stop();
}
