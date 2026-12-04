/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 */

//! Exercises the link read RPC using mocked NVUE HTTPS.

use super::*;

use librms::protos::rack_manager::rack_manager_server::RackManager as _;

#[tokio::test]
async fn batch_link_get_rejects_empty_and_duplicate_nodes() {
    let service = insecure_fabric_service();
    let node = vrnvl72_switch("switch-a", "192.0.2.1".parse().unwrap(), 443);

    for nodes in [vec![], vec![node.clone(), node]] {
        let error = service
            .batch_get_scale_up_fabric_link_config(tonic::Request::new(
                rm::BatchGetScaleUpFabricLinkConfigRequest {
                    nodes: Some(rm::NodeSet { nodes }),
                    domain: None,
                },
            ))
            .await
            .unwrap_err();

        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
}

#[tokio::test]
async fn batch_link_get_reports_all_links_unknown_states_and_independent_failures() {
    let logs = tempfile::NamedTempFile::new().unwrap();

    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(Arc::new(logs.reopen().unwrap()))
        .finish();

    let _guard = tracing::subscriber::set_default(subscriber);
    let server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/nvue_v1/interface"))
        .and(query_param("rev", "applied"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "acp1": {"link": {"state": {"up": {}}}},
            "acp2": {"link": {"state": {"down": {}}}},
            "acp3": {"link": {"state": {"up": {}, "down": {}}}},
            "acp4": {},
            "fnm1": {"link": {"state": {"diag": {}}}},
            "eth0": {"link": null},
        })))
        .mount(&server)
        .await;

    let ip = non_loopback_local_ip();
    let proxy = WiremockHttpsProxy::start(ip, *server.address()).await;
    let malformed_server = MockServer::start().await;

    Mock::given(method("GET"))
        .and(path("/nvue_v1/interface"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "acp1": {"link": "not-a-link-object"},
        })))
        .expect(1)
        .mount(&malformed_server)
        .await;

    let malformed_proxy = WiremockHttpsProxy::start(ip, *malformed_server.address()).await;
    let service = insecure_fabric_service();
    let mut healthy = vrnvl72_switch("switch-a", ip, proxy.port);
    healthy
        .host_endpoint
        .as_mut()
        .unwrap()
        .interface
        .as_mut()
        .unwrap()
        .host_name = Some("localhost".into());

    let broken = rm::NodeInfo {
        node_id: "switch-b".into(),
        r#type: Some(rm::NodeType::SwitchGb200Nvidia as i32),
        ..Default::default()
    };

    let malformed = vrnvl72_switch("switch-c", ip, malformed_proxy.port);

    let response = service
        .batch_get_scale_up_fabric_link_config(tonic::Request::new(
            rm::BatchGetScaleUpFabricLinkConfigRequest {
                nodes: Some(rm::NodeSet {
                    nodes: vec![healthy, broken, malformed],
                }),
                domain: None,
            },
        ))
        .await
        .unwrap()
        .into_inner();

    let batch = response.response.unwrap();

    assert_eq!(batch.status, rm::ReturnCode::Failure as i32);
    assert!(batch.job_id.is_empty());

    assert_eq!(
        batch.stats.unwrap(),
        rm::NodeOperationStats {
            total_nodes: 3,
            successful_nodes: 1,
            failed_nodes: 2
        },
        "{:?}",
        batch.node_results
    );

    assert_eq!(batch.node_results.len(), 3);

    let malformed_result = batch
        .node_results
        .iter()
        .find(|result| result.node_id == "switch-c")
        .unwrap();

    assert_eq!(malformed_result.status, rm::ReturnCode::Failure as i32);

    assert_eq!(
        malformed_result.error_message,
        "invalid NVUE fabric link configuration"
    );

    assert_eq!(response.switch_statuses.len(), 1);
    assert_eq!(response.switch_statuses[0].node_id, "switch-a");

    assert_eq!(
        response.switch_statuses[0]
            .links
            .iter()
            .map(|link| (link.interface_id.as_str(), link.state))
            .collect::<Vec<_>>(),
        vec![
            ("acp1", rm::ScaleUpFabricLinkState::Up as i32),
            ("acp2", rm::ScaleUpFabricLinkState::Down as i32),
            ("acp3", rm::ScaleUpFabricLinkState::Unspecified as i32),
            ("acp4", rm::ScaleUpFabricLinkState::Unspecified as i32),
            ("fnm1", rm::ScaleUpFabricLinkState::Unspecified as i32),
        ]
    );

    assert!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .all(|request| request.method == wiremock::http::Method::Get)
    );

    let logged = std::fs::read_to_string(logs.path()).unwrap();

    assert_eq!(logged.matches("fabric link request failed").count(), 2);
    assert!(logged.contains("node_id=switch-b"), "{logged}");
    assert!(logged.contains("node_id=switch-c"), "{logged}");
    assert!(!logged.contains("not-a-link-object"), "{logged}");
}
