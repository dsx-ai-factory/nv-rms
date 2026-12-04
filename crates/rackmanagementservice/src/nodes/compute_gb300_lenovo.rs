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

use std::collections::HashMap;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::domain::node::{
    FirmwareActivationMode, FirmwareActivationRequest, FirmwareActivationSummary, FirmwareInfo,
    FirmwareTarget, FirmwareTaskStatus, FirmwareUpdateOptions, FirmwareUpdateOutcome, Node,
    NodeType, PowerOp, PowerState, PowerTargetType,
};
use crate::domain::rack::NodeConfig;
use crate::nodes::compute_gb300_nvidia::NvidiaGb300Compute;
use crate::transport::http_client::{HttpClient, REDFISH_V1_ROOT};
use crate::transport::redfish_client::NvidiaMnnvlinkTopology;
use crate::utilities::error::{Result, RmsError};

/// Lenovo GB300 compute node.
///
/// Lenovo GB300 compute currently shares the NVIDIA GB300/GB200-backed Redfish,
/// power, and NVFWUPD behavior. This wrapper keeps the concrete node type
/// distinct for API routing and inventory.
pub struct LenovoGb300Compute {
    inner: NvidiaGb300Compute,
    bmc_http: HttpClient,
}

impl LenovoGb300Compute {
    pub fn from_config(config: &NodeConfig, rack_id: &str) -> Result<Self> {
        if config.node_type != NodeType::ComputeGb300Lenovo {
            return Err(RmsError::unimplemented(
                "create_node",
                config.node_type.as_str(),
            ));
        }

        let mut nvidia_config = config.clone();
        nvidia_config.node_type = NodeType::ComputeGb300Nvidia;
        let inner = NvidiaGb300Compute::from_config(&nvidia_config, rack_id)?;
        let bmc_http = lenovo_bmc_http_from_config(config)?;
        Ok(Self { inner, bmc_http })
    }

    pub async fn get_mnnvlink_topology(&self) -> Result<NvidiaMnnvlinkTopology> {
        self.inner.get_mnnvlink_topology().await
    }

    async fn preserve_bmc_update_configuration(&self) -> Result<()> {
        apply_lenovo_bmc_preserve_config(&self.bmc_http, self.id()).await
    }
}

const LENOVO_UPDATE_SERVICE_ENDPOINT: &str = "/redfish/v1/UpdateService";
const LENOVO_AMI_UPDATE_SERVICE_TYPE: &str = "#AMIUpdateService.v1_0_0.AMIUpdateService";
const LENOVO_BMC_INVENTORY_TARGET: &str = "/redfish/v1/UpdateService/FirmwareInventory/BMC";
const LENOVO_BMC_PRESERVE_VERIFY_ATTEMPTS: usize = 5;
#[cfg(not(test))]
const LENOVO_BMC_PRESERVE_VERIFY_RETRY_DELAY: Duration = Duration::from_secs(10);
#[cfg(test)]
const LENOVO_BMC_PRESERVE_VERIFY_RETRY_DELAY: Duration = Duration::from_secs(0);
#[cfg(not(test))]
const LENOVO_BMC_PRESERVE_VERIFY_READBACK_DELAY: Duration = Duration::from_secs(1);
#[cfg(test)]
const LENOVO_BMC_PRESERVE_VERIFY_READBACK_DELAY: Duration = Duration::from_secs(0);

const LENOVO_BMC_FULL_RETAIN_CONFIG: &[(&str, bool)] = &[
    ("Syslog", true),
    ("NTP", true),
    ("Network", true),
    ("Authentication", true),
    ("EXTLOG", true),
    ("FRU", true),
    ("IPMI", true),
    ("KVM", true),
    ("REDFISH", true),
    ("SDR", false),
    ("SEL", true),
    ("SNMP", true),
    ("SSH", true),
    ("WEB", true),
];

fn lenovo_bmc_http_from_config(config: &NodeConfig) -> Result<HttpClient> {
    let Some(bmc_endpoint) = config.bmc_endpoint.as_ref() else {
        return Err(RmsError::invalid_argument(
            "bmc_endpoint is required for Lenovo GB300 compute nodes",
        ));
    };

    Ok(HttpClient::new_with_endpoint_credentials(
        &bmc_endpoint.endpoint.ip_address,
        bmc_endpoint.endpoint.port,
        bmc_endpoint.credentials.clone(),
        bmc_endpoint.dangerously_accept_invalid_certs,
        true,
    )?
    .require_path_prefix(REDFISH_V1_ROOT))
}

async fn apply_lenovo_bmc_preserve_config(http: &HttpClient, node_id: &str) -> Result<()> {
    tracing::info!(node = %node_id, "preserving Lenovo BMC update configuration");
    for attempt in 1..=LENOVO_BMC_PRESERVE_VERIFY_ATTEMPTS {
        match patch_and_verify_lenovo_bmc_preserve_config(http, node_id).await {
            Ok(()) => {
                tracing::info!(
                    node = %node_id,
                    attempt,
                    "verified Lenovo BMC update configuration preservation"
                );
                return Ok(());
            }
            Err(error) if attempt < LENOVO_BMC_PRESERVE_VERIFY_ATTEMPTS => {
                tracing::warn!(
                    node = %node_id,
                    attempt,
                    attempts = LENOVO_BMC_PRESERVE_VERIFY_ATTEMPTS,
                    retry_delay_secs = LENOVO_BMC_PRESERVE_VERIFY_RETRY_DELAY.as_secs(),
                    error = %error,
                    "Lenovo BMC preserve configuration did not verify; retrying"
                );
                tokio::time::sleep(LENOVO_BMC_PRESERVE_VERIFY_RETRY_DELAY).await;
            }
            Err(error) => return Err(error),
        }
    }

    Err(RmsError::internal(
        "Lenovo BMC preserve configuration did not verify",
    ))
}

async fn patch_and_verify_lenovo_bmc_preserve_config(
    http: &HttpClient,
    node_id: &str,
) -> Result<()> {
    let update_service = http
        .get(LENOVO_UPDATE_SERVICE_ENDPOINT, HttpClient::DEFAULT_TIMEOUT)
        .await?;

    let mut preserve_config = update_service
        .pointer("/Oem/AMIUpdateService/PreserveConfiguration")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();

    for (key, retain) in LENOVO_BMC_FULL_RETAIN_CONFIG {
        preserve_config.insert((*key).to_owned(), Value::Bool(*retain));
    }

    let payload = json!({
        "Oem": {
            "AMIUpdateService": {
                "@odata.type": LENOVO_AMI_UPDATE_SERVICE_TYPE,
                "PreserveConfiguration": preserve_config,
            }
        }
    });

    http.patch_with_if_match(
        LENOVO_UPDATE_SERVICE_ENDPOINT,
        &payload,
        "*",
        HttpClient::DEFAULT_TIMEOUT,
    )
    .await?;

    tokio::time::sleep(LENOVO_BMC_PRESERVE_VERIFY_READBACK_DELAY).await;
    let verified_update_service = http
        .get(LENOVO_UPDATE_SERVICE_ENDPOINT, HttpClient::DEFAULT_TIMEOUT)
        .await?;
    if let Some(mismatch) = lenovo_bmc_preserve_config_mismatch(&verified_update_service) {
        return Err(RmsError::internal(format!(
            "Lenovo BMC preserve configuration did not verify for {node_id}: {mismatch}"
        )));
    }

    Ok(())
}

fn lenovo_bmc_preserve_config_mismatch(update_service: &Value) -> Option<String> {
    let Some(preserve_config) = update_service
        .pointer("/Oem/AMIUpdateService/PreserveConfiguration")
        .and_then(Value::as_object)
    else {
        return Some("missing Oem.AMIUpdateService.PreserveConfiguration".to_owned());
    };

    for (key, expected) in LENOVO_BMC_FULL_RETAIN_CONFIG {
        match preserve_config.get(*key).and_then(Value::as_bool) {
            Some(actual) if actual == *expected => {}
            Some(actual) => return Some(format!("{key}={actual}, expected {expected}")),
            None => return Some(format!("{key} missing, expected {expected}")),
        }
    }

    None
}

/// Apply embedded multipart defaults only when planning did not select a profile.
fn lenovo_update_options_for_target(
    target: &FirmwareTarget,
    options: FirmwareUpdateOptions,
) -> Result<FirmwareUpdateOptions> {
    if target.resolution.is_some() {
        Ok(options)
    } else if is_lenovo_hgx_target(target) {
        super::nvfwupd_adapter::default_update_options(NodeType::ComputeGb300Lenovo, "HMC", options)
    } else if is_lenovo_bmc_target(target) {
        super::nvfwupd_adapter::default_update_options(NodeType::ComputeGb300Lenovo, "BMC", options)
    } else {
        Ok(options)
    }
}

fn lenovo_version_check_targets(targets: &[FirmwareTarget]) -> Vec<FirmwareTarget> {
    targets
        .iter()
        .cloned()
        .map(|mut target| {
            if target.resolution.is_some() {
                return target;
            }
            if is_lenovo_bmc_target(&target) {
                target.component = LENOVO_BMC_INVENTORY_TARGET.to_owned();
                target.resolution = None;
            } else if is_lenovo_hgx_target(&target) {
                target.component.clear();
                target.resolution = None;
            }
            target
        })
        .collect()
}

fn is_lenovo_hgx_target(target: &FirmwareTarget) -> bool {
    // Firmware-object apply resolves logical HMC to this shared HGX target URI.
    const HGX_HMC_TARGET: &str = "/redfish/v1/Chassis/HGX_Chassis_0";

    let component = target.component.trim();
    component.eq_ignore_ascii_case("HMC") || component.eq_ignore_ascii_case(HGX_HMC_TARGET)
}

fn is_lenovo_bmc_target(target: &FirmwareTarget) -> bool {
    let component = target.component.trim();
    component.eq_ignore_ascii_case("BMC")
        || component.eq_ignore_ascii_case(LENOVO_BMC_INVENTORY_TARGET)
        || (component.is_empty() && firmware_file_is_bmc_image(&target.firmware_file))
}

fn firmware_file_is_bmc_image(firmware_file: &str) -> bool {
    let lower = firmware_file.to_ascii_lowercase();
    lower.ends_with(".ima") || lower.ends_with(".hpm")
}

#[async_trait]
impl Node for LenovoGb300Compute {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn rack_id(&self) -> &str {
        self.inner.rack_id()
    }

    fn node_type(&self) -> NodeType {
        NodeType::ComputeGb300Lenovo
    }

    fn get_info(&self) -> HashMap<String, String> {
        let mut info = self.inner.get_info();
        info.insert(
            "type".to_owned(),
            NodeType::ComputeGb300Lenovo.as_str().to_owned(),
        );
        info
    }

    fn expected_inventory_policy(&self) -> Option<&crate::domain::node::ExpectedInventoryPolicy> {
        self.inner.expected_inventory_policy()
    }

    async fn get_power_state(&self) -> Result<PowerState> {
        self.inner.get_power_state().await
    }

    async fn set_power_state(&self, op: PowerOp, target: PowerTargetType) -> Result<()> {
        self.inner.set_power_state(op, target).await
    }

    async fn compare_firmware_packages(
        &self,
        firmware_files: &[String],
    ) -> Result<crate::domain::node::FirmwareVersionCheckSummary> {
        self.inner.compare_firmware_packages(firmware_files).await
    }

    async fn compare_firmware_metadata(
        &self,
        metadata: &[crate::domain::node::FirmwareVersionMetadata],
    ) -> Result<Vec<crate::domain::node::FirmwareMetadataComparison>> {
        self.inner.compare_firmware_metadata(metadata).await
    }

    async fn get_firmware_inventory(&self) -> Result<Vec<FirmwareInfo>> {
        self.inner.get_firmware_inventory().await
    }

    async fn verify_firmware_package_versions(
        &self,
        targets: &[FirmwareTarget],
    ) -> Result<crate::domain::node::FirmwareVersionCheckSummary> {
        let targets = lenovo_version_check_targets(targets);
        self.inner.verify_firmware_package_versions(&targets).await
    }

    async fn update_firmware(
        &self,
        target: &FirmwareTarget,
        force_update: bool,
        options: FirmwareUpdateOptions,
    ) -> Result<FirmwareUpdateOutcome> {
        let should_preserve_bmc_config = is_lenovo_bmc_target(target);
        let options = lenovo_update_options_for_target(target, options)?;

        if should_preserve_bmc_config {
            return self
                .inner
                .update_firmware_with_preparation(
                    target,
                    force_update,
                    options,
                    self.preserve_bmc_update_configuration(),
                )
                .await;
        }

        self.inner
            .update_firmware(target, force_update, options)
            .await
    }

    async fn start_firmware_upload(
        &self,
        target: &FirmwareTarget,
        force_update: bool,
    ) -> Result<String> {
        match self
            .update_firmware(target, force_update, FirmwareUpdateOptions::default())
            .await?
        {
            FirmwareUpdateOutcome::Started(handle) => Ok(handle.task_id),
            FirmwareUpdateOutcome::Completed(summary) => Err(RmsError::internal(format!(
                "GB300 Lenovo firmware update completed without task id: {}",
                summary.message
            ))),
            FirmwareUpdateOutcome::Skipped { reason } => Err(RmsError::already_exists(reason)),
        }
    }

    async fn poll_firmware_task(&self, task_id: &str) -> Result<FirmwareTaskStatus> {
        self.inner.poll_firmware_task(task_id).await
    }

    async fn activate_firmware_with(
        &self,
        request: FirmwareActivationRequest,
    ) -> Result<FirmwareActivationSummary> {
        self.inner.activate_firmware_with(request).await
    }

    async fn activate_firmware(&self) -> Result<()> {
        self.activate_firmware_with(FirmwareActivationRequest {
            mode: FirmwareActivationMode::FullGb200Compute,
            cancellation: None,
        })
        .await
        .map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::rack::{Endpoint, EndpointConfig, EndpointCredentials};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wiremock::matchers::{body_json, header, method, path};
    use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

    struct SequentialResponder {
        count: Arc<AtomicUsize>,
        responses: Vec<ResponseTemplate>,
    }

    impl SequentialResponder {
        fn json(count: Arc<AtomicUsize>, bodies: Vec<Value>) -> Self {
            let responses = bodies
                .into_iter()
                .map(|body| ResponseTemplate::new(200).set_body_json(body))
                .collect();

            Self { count, responses }
        }
    }

    impl Respond for SequentialResponder {
        fn respond(&self, _request: &Request) -> ResponseTemplate {
            let index = self.count.fetch_add(1, Ordering::SeqCst);
            self.responses
                .get(index)
                .or_else(|| self.responses.last())
                .cloned()
                .unwrap_or_else(|| ResponseTemplate::new(500))
        }
    }

    #[tokio::test]
    async fn resolved_renamed_bmc_keeps_preservation_and_oem_parameters() {
        let catalog = crate::config::hardware_profiles::HardwareProfileCatalog::built_in().unwrap();
        let profile = catalog
            .resolve_request(NodeType::ComputeGb300Lenovo)
            .unwrap();
        let bmc = profile
            .stages()
            .iter()
            .flat_map(|stage| stage.targets())
            .find(|target| target.component_key() == "BMC")
            .unwrap();
        for selector in ["BMC", "bmc"] {
            let server = MockServer::start().await;
            let retained: serde_json::Map<String, Value> = LENOVO_BMC_FULL_RETAIN_CONFIG
                .iter()
                .map(|(key, value)| ((*key).to_owned(), json!(value)))
                .collect();
            let readback = json!({"Oem":{"AMIUpdateService":{"PreserveConfiguration":retained}}});
            Mock::given(method("GET"))
                .and(path(LENOVO_UPDATE_SERVICE_ENDPOINT))
                .respond_with(SequentialResponder::json(
                    Arc::new(AtomicUsize::new(0)),
                    vec![json!({}), readback],
                ))
                .expect(2)
                .mount(&server)
                .await;
            Mock::given(method("PATCH"))
                .and(path(LENOVO_UPDATE_SERVICE_ENDPOINT))
                .and(header("If-Match", "*"))
                .and(body_json(json!({"Oem":{"AMIUpdateService":{
                    "@odata.type":LENOVO_AMI_UPDATE_SERVICE_TYPE, "PreserveConfiguration":retained
                }}})))
                .respond_with(ResponseTemplate::new(204))
                .expect(1)
                .mount(&server)
                .await;
            let directory = tempfile::tempdir().unwrap();
            // Test only preparation against local mocks. Bound the subsequent
            // NVFWUPD setup; the deliberately missing package cannot be uploaded.
            let target = bmc
                .resolve(&FirmwareTarget {
                    component: selector.into(),
                    firmware_file: directory
                        .path()
                        .join("renamed-bmc.bin")
                        .to_string_lossy()
                        .into_owned(),
                    ..FirmwareTarget::default()
                })
                .unwrap();
            assert_eq!(target.component, "BMC");
            assert!(is_lenovo_bmc_target(&target));
            let options =
                lenovo_update_options_for_target(&target, FirmwareUpdateOptions::default())
                    .unwrap();
            let request = crate::nodes::nvfwupd_adapter::to_update_request(&target, true, options);
            assert_eq!(request.component, LENOVO_BMC_INVENTORY_TARGET);
            assert_eq!(
                request.options.special_json,
                Some(json!({"Targets":[LENOVO_BMC_INVENTORY_TARGET]}))
            );
            assert_eq!(
                request.options.oem_parameters,
                Some(json!({"ImageType":"BMC"}))
            );
            let config = NodeConfig {
                recovery: None,
                id: "lenovo-test".into(),
                node_type: NodeType::ComputeGb300Lenovo,
                bmc_endpoint: Some(EndpointConfig::with_credentials(
                    Endpoint {
                        ip_address: "127.0.0.1".into(),
                        host_name: None,
                        port: server.address().port(),
                        mac_address: String::new(),
                    },
                    Some(EndpointCredentials::new("test", "test")),
                    true,
                )),
                host_endpoint: None,
                expected_inventory: None,
                runtime_config: None,
            };
            let mut node = LenovoGb300Compute::from_config(&config, "rack").unwrap();
            node.bmc_http = HttpClient::for_test(&server.uri());
            let outcome = tokio::time::timeout(
                Duration::from_secs(2),
                node.update_firmware(&target, true, FirmwareUpdateOptions::default()),
            )
            .await;
            assert!(!matches!(outcome, Ok(Ok(_))));
            server.verify().await;
        }
    }

    #[test]
    fn from_config_reports_lenovo_type() {
        let config = NodeConfig {
            id: "c-01".into(),
            node_type: NodeType::ComputeGb300Lenovo,
            bmc_endpoint: Some(EndpointConfig::with_credentials(
                Endpoint {
                    ip_address: "10.0.0.1".into(),
                    mac_address: "aa:bb:cc:dd:ee:ff".into(),
                    port: 8443,
                    host_name: None,
                },
                Some(EndpointCredentials::new("admin", "secret")),
                true,
            )),
            host_endpoint: None,
            expected_inventory: None,
            recovery: None,
            runtime_config: None,
        };

        let compute = LenovoGb300Compute::from_config(&config, "rack-01").unwrap();

        assert_eq!(compute.node_type(), NodeType::ComputeGb300Lenovo);
        assert_eq!(
            compute.get_info()["type"],
            NodeType::ComputeGb300Lenovo.as_str()
        );
    }

    #[test]
    fn lenovo_hgx_target_uses_empty_targets_and_oem_parameters() {
        let target = FirmwareTarget {
            component: "/redfish/v1/Chassis/HGX_Chassis_0".to_owned(),
            firmware_file: "nosbios.fwpkg".to_owned(),
            expected_version: None,
            resolution: None,
            linkx_policy: None,
        };
        let options =
            lenovo_update_options_for_target(&target, FirmwareUpdateOptions::default()).unwrap();

        assert_eq!(options.special_json, Some(json!({"Targets": []})));
        assert_eq!(
            options.oem_parameters,
            Some(json!({"ImageType": "PLDM", "Platform": "HGX"}))
        );
    }

    #[test]
    fn lenovo_bmc_ima_target_uses_bmc_oem_parameters() {
        let target = FirmwareTarget {
            component: "BMC".to_owned(),
            firmware_file: "bmc.ima".to_owned(),
            expected_version: None,
            resolution: None,
            linkx_policy: None,
        };
        let options =
            lenovo_update_options_for_target(&target, FirmwareUpdateOptions::default()).unwrap();

        assert_eq!(
            options.special_json,
            Some(json!({"Targets": [LENOVO_BMC_INVENTORY_TARGET]}))
        );
        assert_eq!(options.oem_parameters, Some(json!({"ImageType": "BMC"})));
    }

    #[test]
    fn lenovo_bmc_hpm_target_uses_configured_default_image_type() {
        let target = FirmwareTarget {
            component: "BMC".to_owned(),
            firmware_file: "bmc.hpm".to_owned(),
            expected_version: None,
            resolution: None,
            linkx_policy: None,
        };
        let options =
            lenovo_update_options_for_target(&target, FirmwareUpdateOptions::default()).unwrap();

        assert_eq!(
            options.special_json,
            Some(json!({"Targets": [LENOVO_BMC_INVENTORY_TARGET]}))
        );
        assert_eq!(options.oem_parameters, Some(json!({"ImageType": "BMC"})));
    }

    #[test]
    fn lenovo_empty_bmc_image_target_uses_bmc_oem_parameters() {
        let target = FirmwareTarget {
            component: String::new(),
            firmware_file: "/tmp/Lenovo_NapaC_BMC_v03.03.0_signed.ima".to_owned(),
            expected_version: None,
            resolution: None,
            linkx_policy: None,
        };
        let options =
            lenovo_update_options_for_target(&target, FirmwareUpdateOptions::default()).unwrap();

        assert_eq!(
            options.special_json,
            Some(json!({"Targets": [LENOVO_BMC_INVENTORY_TARGET]}))
        );
        assert_eq!(options.oem_parameters, Some(json!({"ImageType": "BMC"})));
    }

    #[test]
    fn lenovo_empty_non_bmc_image_target_keeps_default_options() {
        let target = FirmwareTarget {
            component: String::new(),
            firmware_file: "/tmp/platform.bin".to_owned(),
            expected_version: None,
            resolution: None,
            linkx_policy: None,
        };
        let options =
            lenovo_update_options_for_target(&target, FirmwareUpdateOptions::default()).unwrap();

        assert_eq!(options.special_json, None);
        assert_eq!(options.oem_parameters, None);
    }

    #[test]
    fn lenovo_version_check_uses_the_actual_update_scope() {
        let targets = vec![
            FirmwareTarget {
                component: "BMC".to_owned(),
                firmware_file: "bmc.ima".to_owned(),
                expected_version: None,
                resolution: None,
                linkx_policy: None,
            },
            FirmwareTarget {
                component: "HMC".to_owned(),
                firmware_file: "hgx.fwpkg".to_owned(),
                expected_version: None,
                resolution: None,
                linkx_policy: None,
            },
        ];

        let targets = lenovo_version_check_targets(&targets);

        assert_eq!(targets[0].component, LENOVO_BMC_INVENTORY_TARGET);
        assert!(targets[1].component.is_empty());
    }

    #[tokio::test]
    async fn lenovo_bmc_preserve_config_merges_full_retain_and_uses_if_match() {
        let server = MockServer::start().await;
        let get_count = Arc::new(AtomicUsize::new(0));
        let update_service = json!({
            "Oem": {
                "AMIUpdateService": {
                    "PreserveConfiguration": {
                        "Authentication": false,
                        "Network": false,
                        "CustomRetainKey": true
                    }
                }
            }
        });
        let expected_payload = json!({
            "Oem": {
                "AMIUpdateService": {
                    "@odata.type": LENOVO_AMI_UPDATE_SERVICE_TYPE,
                    "PreserveConfiguration": {
                        "Syslog": true,
                        "NTP": true,
                        "Network": true,
                        "Authentication": true,
                        "EXTLOG": true,
                        "FRU": true,
                        "IPMI": true,
                        "KVM": true,
                        "REDFISH": true,
                        "SDR": false,
                        "SEL": true,
                        "SNMP": true,
                        "SSH": true,
                        "WEB": true,
                        "CustomRetainKey": true
                    }
                }
            }
        });
        let verified_update_service = expected_payload.clone();

        Mock::given(method("GET"))
            .and(path(LENOVO_UPDATE_SERVICE_ENDPOINT))
            .respond_with(SequentialResponder::json(
                get_count.clone(),
                vec![update_service, verified_update_service],
            ))
            .expect(2)
            .mount(&server)
            .await;
        Mock::given(method("PATCH"))
            .and(path(LENOVO_UPDATE_SERVICE_ENDPOINT))
            .and(header("If-Match", "*"))
            .and(body_json(&expected_payload))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        let http = HttpClient::for_test(&server.uri());
        apply_lenovo_bmc_preserve_config(&http, "compute-01")
            .await
            .unwrap();
        assert_eq!(get_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn lenovo_bmc_preserve_config_retries_until_readback_matches() {
        let server = MockServer::start().await;
        let get_count = Arc::new(AtomicUsize::new(0));
        let update_service = json!({
            "Oem": {
                "AMIUpdateService": {
                    "PreserveConfiguration": {
                        "Authentication": false,
                        "Network": false
                    }
                }
            }
        });
        let expected_payload = json!({
            "Oem": {
                "AMIUpdateService": {
                    "@odata.type": LENOVO_AMI_UPDATE_SERVICE_TYPE,
                    "PreserveConfiguration": {
                        "Syslog": true,
                        "NTP": true,
                        "Network": true,
                        "Authentication": true,
                        "EXTLOG": true,
                        "FRU": true,
                        "IPMI": true,
                        "KVM": true,
                        "REDFISH": true,
                        "SDR": false,
                        "SEL": true,
                        "SNMP": true,
                        "SSH": true,
                        "WEB": true
                    }
                }
            }
        });
        let stale_readback = json!({
            "Oem": {
                "AMIUpdateService": {
                    "PreserveConfiguration": {
                        "Authentication": false,
                        "Network": false
                    }
                }
            }
        });

        Mock::given(method("GET"))
            .and(path(LENOVO_UPDATE_SERVICE_ENDPOINT))
            .respond_with(SequentialResponder::json(
                get_count.clone(),
                vec![
                    update_service.clone(),
                    stale_readback,
                    update_service,
                    expected_payload.clone(),
                ],
            ))
            .expect(4)
            .mount(&server)
            .await;
        Mock::given(method("PATCH"))
            .and(path(LENOVO_UPDATE_SERVICE_ENDPOINT))
            .and(header("If-Match", "*"))
            .and(body_json(&expected_payload))
            .respond_with(ResponseTemplate::new(204))
            .expect(2)
            .mount(&server)
            .await;

        let http = HttpClient::for_test(&server.uri());
        apply_lenovo_bmc_preserve_config(&http, "compute-01")
            .await
            .unwrap();
        assert_eq!(get_count.load(Ordering::SeqCst), 4);
    }
}
