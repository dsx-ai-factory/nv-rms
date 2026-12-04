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

use std::time::Duration;

use crate::libnmxc::nmxc_model::nmx_controller_client::NmxControllerClient;
use crate::libnmxc::response::check_server_header_success;
use crate::libnmxc::{Nmxc, NmxcError, managed_config, nmxc_model};

use tonic::transport::Channel;

pub struct NmxcApi {
    client: NmxControllerClient<Channel>,
    timeout: Duration,
}

impl NmxcApi {
    pub fn new(channel: Channel, timeout: Duration) -> Self {
        Self {
            client: NmxControllerClient::new(channel),
            timeout,
        }
    }
}

// Bound both the generated client's readiness wait and the RPC itself.
async fn rpc_response<T>(
    timeout: Duration,
    operation: &'static str,
    call: impl std::future::Future<Output = Result<tonic::Response<T>, tonic::Status>>,
) -> Result<T, NmxcError> {
    let response = tokio::time::timeout(timeout, call).await.map_err(|_| {
        tracing::warn!(
            operation,
            timeout_secs = timeout.as_secs(),
            "NMX-C RPC timed out"
        );

        NmxcError::Status(tonic::Status::deadline_exceeded(format!(
            "NMX-C RPC {operation} timed out after {} seconds",
            timeout.as_secs()
        )))
    })??;

    Ok(response.into_inner())
}

#[async_trait::async_trait]
impl Nmxc for NmxcApi {
    async fn get_domain_state_info(
        &mut self,
        gateway_id: &str,
    ) -> Result<nmxc_model::DomainStateInfo, NmxcError> {
        let request = nmxc_model::GetDomainStateInfoRequest {
            context: None,
            gateway_id: gateway_id.to_owned(),
        };

        let response = rpc_response(
            self.timeout,
            "GetDomainStateInfo",
            self.client.get_domain_state_info(request),
        )
        .await?;

        check_server_header_success(response.server_header.as_ref(), "GetDomainStateInfo")?;
        Ok(response)
    }

    async fn get_topology_info(
        &mut self,
        gateway_id: &str,
    ) -> Result<nmxc_model::FmTopologyInfo, NmxcError> {
        let request = nmxc_model::GetTopologyInfoRequest {
            context: None,
            gateway_id: gateway_id.to_owned(),
        };

        let response = rpc_response(
            self.timeout,
            "GetTopologyInfo",
            self.client.get_topology_info(request),
        )
        .await?;

        check_server_header_success(response.server_header.as_ref(), "GetTopologyInfo")?;
        Ok(response)
    }

    async fn get_switch_node_info_list(
        &mut self,
        gateway_id: &str,
    ) -> Result<nmxc_model::GetSwitchNodeInfoListResponse, NmxcError> {
        let request = nmxc_model::GetSwitchNodeInfoListRequest {
            context: None,
            loc_list: Vec::new(),
            gateway_id: gateway_id.to_owned(),
        };

        let response = rpc_response(
            self.timeout,
            "GetSwitchNodeInfoList",
            self.client.get_switch_node_info_list(request),
        )
        .await?;

        check_server_header_success(response.server_header.as_ref(), "GetSwitchNodeInfoList")?;
        Ok(response)
    }

    async fn get_compute_node_info_list(
        &mut self,
        gateway_id: &str,
    ) -> Result<nmxc_model::GetComputeNodeInfoListResponse, NmxcError> {
        let request = nmxc_model::GetComputeNodeInfoListRequest {
            context: None,
            loc_list: Vec::new(),
            gateway_id: gateway_id.to_owned(),
        };

        let response = rpc_response(
            self.timeout,
            "GetComputeNodeInfoList",
            self.client.get_compute_node_info_list(request),
        )
        .await?;

        check_server_header_success(response.server_header.as_ref(), "GetComputeNodeInfoList")?;
        Ok(response)
    }

    async fn hello(&mut self, gateway_id: &str) -> Result<nmxc_model::ServerHello, NmxcError> {
        let major_version = nmxc_model::ProtoMsgMajorVersion::ProtoMsgMajorVersion as i32;
        let minor_version = nmxc_model::ProtoMsgMinorVersion::ProtoMsgMinorVersion as i32;

        let req = nmxc_model::ClientHello {
            gateway_id: gateway_id.to_owned(),
            major_version,
            minor_version,
        };

        let response = rpc_response(self.timeout, "Hello", self.client.hello(req)).await?;

        check_server_header_success(response.server_header.as_ref(), "Hello").map_err(|error| {
            match error {
                NmxcError::NmxReturnCode { return_code, .. }
                    if return_code == nmxc_model::StReturnCode::NmxStVersionMismatch as i32 =>
                {
                    NmxcError::HelloVersionMismatch {
                        major_version,
                        minor_version,
                    }
                }
                error => error,
            }
        })?;

        Ok(response)
    }

    async fn get_static_config(
        &mut self,
        config_file_name: &str,
        key: &str,
        gateway_id: &str,
    ) -> Result<nmxc_model::StaticConfigResponse, NmxcError> {
        let req = nmxc_model::GetStaticConfigRequest {
            context: None,
            config_request: Some(
                nmxc_model::get_static_config_request::ConfigRequest::ConfigKeys(
                    nmxc_model::ConfigKeys {
                        config_key: vec![nmxc_model::ConfigKey {
                            config_file_name: config_file_name.to_owned(),
                            key: key.to_owned(),
                        }],
                    },
                ),
            ),
            gateway_id: gateway_id.to_owned(),
        };

        let response = rpc_response(
            self.timeout,
            "GetStaticConfig",
            self.client.get_static_config(req),
        )
        .await?;

        check_server_header_success(response.server_header.as_ref(), "GetStaticConfig")?;
        Ok(response)
    }

    async fn get_static_config_files(
        &mut self,
        config_file_names: &[&str],
        gateway_id: &str,
    ) -> Result<nmxc_model::StaticConfigResponse, NmxcError> {
        let req = nmxc_model::GetStaticConfigRequest {
            context: None,
            config_request: Some(
                nmxc_model::get_static_config_request::ConfigRequest::ConfigFiles(
                    nmxc_model::ConfigFiles {
                        config_file: config_file_names
                            .iter()
                            .map(|config_file_name| nmxc_model::ConfigFile {
                                config_file_name: (*config_file_name).to_owned(),
                            })
                            .collect(),
                    },
                ),
            ),
            gateway_id: gateway_id.to_owned(),
        };

        let response = rpc_response(
            self.timeout,
            "GetStaticConfig",
            self.client.get_static_config(req),
        )
        .await?;

        check_server_header_success(response.server_header.as_ref(), "GetStaticConfig")?;
        Ok(response)
    }

    async fn set_static_config(
        &mut self,
        entry: &managed_config::StaticConfigEntry,
        gateway_id: &str,
    ) -> Result<nmxc_model::ReturnCode, NmxcError> {
        let req = nmxc_model::SetStaticConfigRequest {
            gateway_id: gateway_id.to_owned(),
            static_config: Some(nmxc_model::StaticConfig {
                context: Some(nmxc_model::Context {
                    context: String::new(),
                }),
                config: Some(nmxc_model::static_config::Config::ConfigKeyVals(
                    nmxc_model::ConfigKeyVals {
                        config_key_val: vec![nmxc_model::ConfigKeyVal {
                            config_file_name: entry.config_file_name().to_owned(),
                            key: entry.key().to_owned(),
                            value: entry.value().to_owned(),
                        }],
                    },
                )),
            }),
        };

        let response = rpc_response(
            self.timeout,
            "SetStaticConfig",
            self.client.set_static_config(req),
        )
        .await?;

        check_server_header_success(response.server_header.as_ref(), "SetStaticConfig")?;
        Ok(response)
    }

    async fn set_static_config_file(
        &mut self,
        config_file_name: &str,
        content: &str,
        gateway_id: &str,
    ) -> Result<nmxc_model::ReturnCode, NmxcError> {
        let request = nmxc_model::SetStaticConfigRequest {
            gateway_id: gateway_id.to_owned(),
            static_config: Some(nmxc_model::StaticConfig {
                context: Some(nmxc_model::Context {
                    context: String::new(),
                }),
                config: Some(nmxc_model::static_config::Config::ConfigFileContents(
                    nmxc_model::ConfigFileContents {
                        config_file_content: vec![nmxc_model::ConfigFileContent {
                            config_file_name: config_file_name.to_owned(),
                            config_file_content: content.to_owned(),
                        }],
                    },
                )),
            }),
        };

        let response = rpc_response(
            self.timeout,
            "SetStaticConfig",
            self.client.set_static_config(request),
        )
        .await?;

        check_server_header_success(response.server_header.as_ref(), "SetStaticConfig")?;
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    use nmxc_model::get_static_config_request::ConfigRequest;
    use nmxc_model::nmx_controller_server::{NmxController, NmxControllerServer};
    use nmxc_model::static_config::Config;

    use prost::Message;
    use tokio_stream::wrappers::TcpListenerStream;
    use tonic::{Request, Response, Status};
    use tower::util::MapRequestLayer;

    #[derive(Debug, PartialEq)]
    enum Call {
        Hello(nmxc_model::ClientHello),
        GetStaticConfig(nmxc_model::GetStaticConfigRequest),
        SetStaticConfig(nmxc_model::SetStaticConfigRequest),
        Domain(nmxc_model::GetDomainStateInfoRequest),
        Topology(nmxc_model::GetTopologyInfoRequest),
        Switches(nmxc_model::GetSwitchNodeInfoListRequest),
        Computes(nmxc_model::GetComputeNodeInfoListRequest),
    }

    struct Controller {
        header: Option<nmxc_model::ServerHeader>,
        calls: Arc<Mutex<Vec<Call>>>,
        hang: bool,
    }

    #[tonic::async_trait]
    impl NmxController for Controller {
        async fn hello(
            &self,
            request: Request<nmxc_model::ClientHello>,
        ) -> Result<Response<nmxc_model::ServerHello>, Status> {
            self.calls
                .lock()
                .unwrap()
                .push(Call::Hello(request.into_inner()));

            if self.hang {
                std::future::pending::<()>().await;
            }

            Ok(Response::new(nmxc_model::ServerHello {
                server_header: self.header.clone(),
                ..Default::default()
            }))
        }

        async fn get_static_config(
            &self,
            request: Request<nmxc_model::GetStaticConfigRequest>,
        ) -> Result<Response<nmxc_model::StaticConfigResponse>, Status> {
            self.calls
                .lock()
                .unwrap()
                .push(Call::GetStaticConfig(request.into_inner()));

            Ok(Response::new(nmxc_model::StaticConfigResponse {
                server_header: self.header.clone(),
                static_config: None,
            }))
        }

        async fn set_static_config(
            &self,
            request: Request<nmxc_model::SetStaticConfigRequest>,
        ) -> Result<Response<nmxc_model::ReturnCode>, Status> {
            self.calls
                .lock()
                .unwrap()
                .push(Call::SetStaticConfig(request.into_inner()));

            Ok(Response::new(nmxc_model::ReturnCode {
                server_header: self.header.clone(),
            }))
        }

        async fn get_domain_state_info(
            &self,
            request: Request<nmxc_model::GetDomainStateInfoRequest>,
        ) -> Result<Response<nmxc_model::DomainStateInfo>, Status> {
            self.calls
                .lock()
                .unwrap()
                .push(Call::Domain(request.into_inner()));

            Ok(Response::new(nmxc_model::DomainStateInfo {
                server_header: self.header.clone(),
                ..Default::default()
            }))
        }

        async fn get_topology_info(
            &self,
            request: Request<nmxc_model::GetTopologyInfoRequest>,
        ) -> Result<Response<nmxc_model::FmTopologyInfo>, Status> {
            self.calls
                .lock()
                .unwrap()
                .push(Call::Topology(request.into_inner()));

            Ok(Response::new(nmxc_model::FmTopologyInfo {
                server_header: self.header.clone(),
                ..Default::default()
            }))
        }

        async fn get_switch_node_info_list(
            &self,
            request: Request<nmxc_model::GetSwitchNodeInfoListRequest>,
        ) -> Result<Response<nmxc_model::GetSwitchNodeInfoListResponse>, Status> {
            self.calls
                .lock()
                .unwrap()
                .push(Call::Switches(request.into_inner()));

            Ok(Response::new(nmxc_model::GetSwitchNodeInfoListResponse {
                server_header: self.header.clone(),
                ..Default::default()
            }))
        }

        async fn get_compute_node_info_list(
            &self,
            request: Request<nmxc_model::GetComputeNodeInfoListRequest>,
        ) -> Result<Response<nmxc_model::GetComputeNodeInfoListResponse>, Status> {
            self.calls
                .lock()
                .unwrap()
                .push(Call::Computes(request.into_inner()));

            Ok(Response::new(nmxc_model::GetComputeNodeInfoListResponse {
                server_header: self.header.clone(),
                ..Default::default()
            }))
        }
    }

    /// Owns the generated server and stops outstanding requests when a test ends.
    struct TestServer {
        client: NmxcApi,
        calls: Arc<Mutex<Vec<Call>>>,
        paths: Arc<Mutex<Vec<String>>>,
        task: tokio::task::JoinHandle<()>,
    }

    impl TestServer {
        async fn start(return_code: Option<i32>, timeout: Duration, hang: bool) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let calls = Arc::new(Mutex::new(Vec::new()));
            let paths = Arc::new(Mutex::new(Vec::new()));
            let received_paths = Arc::clone(&paths);

            let controller = Controller {
                header: return_code.map(|return_code| nmxc_model::ServerHeader {
                    return_code,
                    ..Default::default()
                }),
                calls: calls.clone(),
                hang,
            };

            let capture_path = MapRequestLayer::new(move |request: http::Request<_>| {
                received_paths
                    .lock()
                    .unwrap()
                    .push(request.uri().path().to_owned());

                request
            });

            let task = tokio::spawn(async move {
                tonic::transport::Server::builder()
                    .layer(capture_path)
                    .add_service(NmxControllerServer::new(controller))
                    .serve_with_incoming(TcpListenerStream::new(listener))
                    .await
                    .unwrap();
            });

            let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
                .unwrap()
                .connect()
                .await
                .unwrap();

            Self {
                client: NmxcApi::new(channel, timeout),
                calls,
                paths,
                task,
            }
        }
    }

    impl Drop for TestServer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    #[tokio::test]
    async fn generated_rpcs_preserve_requests_and_validate_every_response_header() {
        for return_code in [Some(1), Some(503), None] {
            let mut server = TestServer::start(return_code, Duration::from_secs(2), false).await;
            let client = &mut server.client;
            let entry = managed_config::StaticConfigEntry::new("fm_config", "MODE", "enabled")
                .expect("valid static config entry");

            let results = [
                client.hello("gateway").await.map(|_| ()),
                client
                    .get_static_config("fm_config", "MODE", "gateway")
                    .await
                    .map(|_| ()),
                client
                    .get_static_config_files(&["fm_config", "sm_config"], "gateway")
                    .await
                    .map(|_| ()),
                client
                    .set_static_config(&entry, "gateway")
                    .await
                    .map(|_| ()),
                client.get_domain_state_info("gateway").await.map(|_| ()),
                client.get_topology_info("gateway").await.map(|_| ()),
                client
                    .get_switch_node_info_list("gateway")
                    .await
                    .map(|_| ()),
                client
                    .get_compute_node_info_list("gateway")
                    .await
                    .map(|_| ()),
            ];

            for result in results {
                match return_code {
                    Some(1) => result.unwrap(),
                    Some(code) => assert_eq!(result.unwrap_err().nmx_return_code(), Some(code)),
                    None => assert!(matches!(result, Err(NmxcError::MissingServerHeader { .. }))),
                }
            }

            assert_eq!(
                *server.paths.lock().unwrap(),
                [
                    "/nmx_c.NMX_Controller/Hello",
                    "/nmx_c.NMX_Controller/GetStaticConfig",
                    "/nmx_c.NMX_Controller/GetStaticConfig",
                    "/nmx_c.NMX_Controller/SetStaticConfig",
                    "/nmx_c.NMX_Controller/GetDomainStateInfo",
                    "/nmx_c.NMX_Controller/GetTopologyInfo",
                    "/nmx_c.NMX_Controller/GetSwitchNodeInfoList",
                    "/nmx_c.NMX_Controller/GetComputeNodeInfoList",
                ]
            );

            assert_eq!(
                *server.calls.lock().unwrap(),
                [
                    Call::Hello(nmxc_model::ClientHello {
                        gateway_id: "gateway".into(),
                        major_version: 2,
                        minor_version: 60,
                    }),
                    Call::GetStaticConfig(nmxc_model::GetStaticConfigRequest {
                        context: None,
                        config_request: Some(ConfigRequest::ConfigKeys(nmxc_model::ConfigKeys {
                            config_key: vec![nmxc_model::ConfigKey {
                                config_file_name: "fm_config".into(),
                                key: "MODE".into()
                            }],
                        })),
                        gateway_id: "gateway".into(),
                    }),
                    Call::GetStaticConfig(nmxc_model::GetStaticConfigRequest {
                        context: None,
                        config_request: Some(ConfigRequest::ConfigFiles(nmxc_model::ConfigFiles {
                            config_file: ["fm_config", "sm_config"]
                                .map(|file| nmxc_model::ConfigFile {
                                    config_file_name: file.into()
                                })
                                .into(),
                        })),
                        gateway_id: "gateway".into(),
                    }),
                    Call::SetStaticConfig(nmxc_model::SetStaticConfigRequest {
                        gateway_id: "gateway".into(),
                        static_config: Some(nmxc_model::StaticConfig {
                            context: Some(nmxc_model::Context::default()),
                            config: Some(Config::ConfigKeyVals(nmxc_model::ConfigKeyVals {
                                config_key_val: vec![nmxc_model::ConfigKeyVal {
                                    config_file_name: "fm_config".into(),
                                    key: "MODE".into(),
                                    value: "enabled".into()
                                }],
                            })),
                        }),
                    }),
                    Call::Domain(nmxc_model::GetDomainStateInfoRequest {
                        context: None,
                        gateway_id: "gateway".into()
                    }),
                    Call::Topology(nmxc_model::GetTopologyInfoRequest {
                        context: None,
                        gateway_id: "gateway".into()
                    }),
                    Call::Switches(nmxc_model::GetSwitchNodeInfoListRequest {
                        context: None,
                        loc_list: vec![],
                        gateway_id: "gateway".into()
                    }),
                    Call::Computes(nmxc_model::GetComputeNodeInfoListRequest {
                        context: None,
                        loc_list: vec![],
                        gateway_id: "gateway".into()
                    }),
                ]
            );
        }
    }

    #[tokio::test]
    async fn hello_version_mismatch_reports_attempted_version_and_preserves_return_code() {
        let mut server = TestServer::start(Some(7), Duration::from_secs(2), false).await;

        let hello = server.client.hello("g").await;

        let write = server
            .client
            .set_static_config_file("fm_config", "MODE=enabled", "g")
            .await;

        let error = hello.unwrap_err();

        assert!(matches!(
            error,
            NmxcError::HelloVersionMismatch {
                major_version: 2,
                minor_version: 60,
            }
        ));

        assert_eq!(error.nmx_return_code(), Some(7));

        assert_eq!(
            error.to_string(),
            "NMX-C Hello version mismatch (sent 2.60)"
        );

        assert!(matches!(
            write,
            Err(NmxcError::NmxReturnCode {
                return_code: 7,
                operation: "SetStaticConfig",
            })
        ));

        let calls = server.calls.lock().unwrap();

        let [Call::Hello(request), Call::SetStaticConfig(_)] = calls.as_slice() else {
            panic!("expected Hello followed by SetStaticConfig");
        };

        // Gateway tag 1, major version tag 2, and minor version tag 3.
        assert_eq!(request.encode_to_vec(), b"\x0a\x01g\x10\x02\x18\x3c");
    }

    #[tokio::test]
    async fn generated_file_write_preserves_content_and_validates_acknowledgement() {
        for content in [
            "",
            "# Retained settings\r\nCUSTOM = keep\nCUSTOM_UNICODE = \u{03bb}\n",
        ] {
            for return_code in [Some(1), Some(3), None] {
                let mut server =
                    TestServer::start(return_code, Duration::from_secs(2), false).await;

                let result = server
                    .client
                    .set_static_config_file("fm_config", content, "gateway")
                    .await;

                match return_code {
                    Some(1) => assert_eq!(result.unwrap().server_header.unwrap().return_code, 1),
                    Some(code) => assert_eq!(result.unwrap_err().nmx_return_code(), Some(code)),
                    None => assert!(matches!(
                        result,
                        Err(NmxcError::MissingServerHeader {
                            operation: "SetStaticConfig"
                        })
                    )),
                }

                assert_eq!(
                    *server.calls.lock().unwrap(),
                    [Call::SetStaticConfig(nmxc_model::SetStaticConfigRequest {
                        gateway_id: "gateway".into(),
                        static_config: Some(nmxc_model::StaticConfig {
                            context: Some(nmxc_model::Context::default()),
                            config: Some(Config::ConfigFileContents(
                                nmxc_model::ConfigFileContents {
                                    config_file_content: vec![nmxc_model::ConfigFileContent {
                                        config_file_name: "fm_config".into(),
                                        config_file_content: content.into()
                                    }],
                                }
                            )),
                        }),
                    })]
                );
            }
        }
    }

    #[tokio::test]
    async fn generated_file_write_preserves_wire_field_numbers() {
        let mut server = TestServer::start(Some(1), Duration::from_secs(2), false).await;

        server
            .client
            .set_static_config_file("f", "text", "g")
            .await
            .unwrap();

        assert_eq!(
            *server.paths.lock().unwrap(),
            ["/nmx_c.NMX_Controller/SetStaticConfig"]
        );

        let calls = server.calls.lock().unwrap();

        let [Call::SetStaticConfig(request)] = calls.as_slice() else {
            panic!("expected one SetStaticConfig request");
        };

        // Gateway tag 1 and static config tag 2. The nested message carries
        // the empty context at tag 1 and the file-content variant at tag 3.
        let wire = b"\x0a\x01g\x12\x0f\x0a\x00\x1a\x0b\x0a\x09\x0a\x01f\x12\x04text";

        assert_eq!(request.encode_to_vec(), wire.as_slice());
    }

    #[tokio::test]
    async fn generated_rpc_deadline_bounds_an_unresponsive_controller() {
        let mut server = TestServer::start(Some(1), Duration::from_millis(100), true).await;

        let result = tokio::time::timeout(Duration::from_secs(2), server.client.hello("gateway"))
            .await
            .expect("the client deadline must finish the RPC");

        let NmxcError::Status(status) = result.unwrap_err() else {
            panic!("expected a gRPC deadline status");
        };

        assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
    }
}
