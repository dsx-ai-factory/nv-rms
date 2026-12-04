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

pub(crate) mod managed_config;
mod nmxc_api;
mod response;
mod switch_tls_store;
#[cfg(test)]
pub(crate) mod test_support;

use std::path::PathBuf;
use std::time::Duration;

use http::Uri;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};

use crate::libnmxc::nmxc_api::NmxcApi;

pub use switch_tls_store::{
    TlsMaterialStore, normalize_domain, normalize_tls_server_name, validate_domain,
};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Default `gateway_id` sent on NMX-C gRPC requests from RMS. Used as the serde
/// default for the `nmx_gateway_id` configuration field.
pub const DEFAULT_NMX_C_GATEWAY_ID: &str = "rack-manager-grpc-client";
pub const NMX_C_FM_CONFIG_FILE: &str = "fm_config";
pub const NMX_C_SM_CONFIG_FILE: &str = "sm_config";
pub const NMX_C_TOPOLOGY_KEY: &str = "MNNVL_TOPOLOGY";

/// Generated protobuf types from `nmx_c.proto`.
pub use crate::api::grpc::proto::nmx_c as nmxc_model;

pub use response::find_static_config_value;
pub(crate) use response::static_config_file_values;

#[derive(thiserror::Error, Debug)]
pub enum NmxcError {
    #[error("Invalid endpoint URL: {0}")]
    InvalidEndpoint(String),

    #[error("Transport error: {0}")]
    Transport(#[from] tonic::transport::Error),

    #[error("gRPC status: {0}")]
    Status(#[from] tonic::Status),

    #[error("NMX-C {operation} response missing server_header")]
    MissingServerHeader { operation: &'static str },

    #[error("NMX-C {operation} returned application level status code {return_code}")]
    NmxReturnCode {
        return_code: i32,
        operation: &'static str,
    },

    /// The controller rejected the protocol version sent in Hello.
    #[error("NMX-C Hello version mismatch (sent {major_version}.{minor_version})")]
    HelloVersionMismatch {
        major_version: i32,
        minor_version: i32,
    },
}

impl NmxcError {
    /// Creates an error for an invalid or missing response from the server.
    pub fn invalid_response(msg: impl Into<String>) -> Self {
        Self::Status(tonic::Status::unknown(msg.into()))
    }

    /// Returns the NMX-C `server_header.return_code` for an application error.
    pub fn nmx_return_code(&self) -> Option<i32> {
        match self {
            Self::NmxReturnCode { return_code, .. } => Some(*return_code),
            Self::HelloVersionMismatch { .. } => {
                Some(nmxc_model::StReturnCode::NmxStVersionMismatch as i32)
            }
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoint {
    /// Base URI for the NMX-C gRPC service, for example `https://10.0.0.2:9370`.
    pub uri: Uri,
}

impl Endpoint {
    pub fn new(url: impl AsRef<str>) -> Result<Self, NmxcError> {
        let url = url.as_ref();
        let uri = url
            .parse::<Uri>()
            .map_err(|e| NmxcError::InvalidEndpoint(format!("{url}: {e}")))?;
        Ok(Self { uri })
    }
}

/// Optional client mTLS paths for HTTPS connections to NMX-C.
///
/// When both `client_cert_path` and `client_key_path` are set, the client presents a certificate
/// for mutual TLS. `ca_cert_path` adds an extra CA bundle for verifying the server.
///
/// `authority` sets the TLS server name. If unset, the host portion of the gRPC endpoint URL is
/// used.
///
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NmxcTlsConfig {
    pub ca_cert_path: Option<PathBuf>,
    pub client_cert_path: Option<PathBuf>,
    pub client_key_path: Option<PathBuf>,
    pub authority: Option<String>,
}

#[derive(Clone, Debug)]
pub struct NmxcClientPoolBuilder {
    pub timeout: Duration,
}

impl Default for NmxcClientPoolBuilder {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_TIMEOUT,
        }
    }
}

impl NmxcClientPoolBuilder {
    pub fn build(self) -> Result<NmxcClientPool, NmxcError> {
        Ok(NmxcClientPool {
            timeout: self.timeout,
        })
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }
}

#[derive(Clone, Debug)]
pub struct NmxcClientPool {
    timeout: Duration,
}

impl NmxcClientPool {
    pub fn builder() -> NmxcClientPoolBuilder {
        NmxcClientPoolBuilder::default()
    }

    pub async fn create_client(
        &self,
        endpoint: Endpoint,
        tls: Option<&NmxcTlsConfig>,
    ) -> Result<Box<dyn Nmxc>, NmxcError> {
        let channel = self.create_channel(endpoint, tls).await?;
        Ok(Box::new(NmxcApi::new(channel, self.timeout)))
    }

    pub(crate) async fn create_channel(
        &self,
        endpoint: Endpoint,
        tls: Option<&NmxcTlsConfig>,
    ) -> Result<Channel, NmxcError> {
        self.connect(&endpoint, tls).await
    }

    async fn build_https_tls_config(
        &self,
        uri: &Uri,
        tls: &NmxcTlsConfig,
    ) -> Result<ClientTlsConfig, NmxcError> {
        let mut config = ClientTlsConfig::new();

        if let Some(ref path) = tls.ca_cert_path {
            let pem = tokio::fs::read(path).await.map_err(|e| {
                NmxcError::InvalidEndpoint(format!("read gRPC TLS CA cert {}: {e}", path.display()))
            })?;
            config = config.ca_certificate(Certificate::from_pem(pem));
        }

        match (&tls.client_cert_path, &tls.client_key_path) {
            (Some(cert_path), Some(key_path)) => {
                let cert = tokio::fs::read(cert_path).await.map_err(|e| {
                    NmxcError::InvalidEndpoint(format!(
                        "read gRPC TLS client cert {}: {e}",
                        cert_path.display()
                    ))
                })?;
                let key = tokio::fs::read(key_path).await.map_err(|e| {
                    NmxcError::InvalidEndpoint(format!(
                        "read gRPC TLS client key {}: {e}",
                        key_path.display()
                    ))
                })?;
                config = config.identity(Identity::from_pem(cert, key));
            }
            (None, None) => {}
            _ => {
                return Err(NmxcError::InvalidEndpoint(
                    "gRPC TLS client cert path and key path must both be set for mTLS".to_owned(),
                ));
            }
        }

        let domain = tls
            .authority
            .clone()
            .or_else(|| uri.host().map(str::to_owned))
            .filter(|s| !s.is_empty());
        if let Some(domain) = domain {
            config = config.domain_name(domain);
        }

        Ok(config)
    }

    async fn connect(
        &self,
        endpoint: &Endpoint,
        tls: Option<&NmxcTlsConfig>,
    ) -> Result<Channel, NmxcError> {
        let uri = &endpoint.uri;
        let use_tls = uri
            .scheme_str()
            .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https"));

        let tls_authority = tls.and_then(|config| config.authority.as_deref());

        tracing::info!(
            uri = %uri,
            use_tls,
            tls_authority = tls_authority.unwrap_or("(endpoint host)"),
            "connecting to gRPC service"
        );

        // Bound the whole connection attempt with a single deadline. Unlike
        // tonic's `connect_timeout` (which only covers the TCP connect), this
        // caps TCP + TLS + HTTP/2 handshake together, so a stall anywhere in
        // that sequence can't hang here indefinitely.
        let connect = async {
            if use_tls {
                let endpoint_builder = tonic::transport::Endpoint::from_shared(uri.to_string())
                    .map_err(|e| NmxcError::InvalidEndpoint(e.to_string()))?;

                let tls_config = match tls {
                    Some(tls) => self.build_https_tls_config(uri, tls).await?,
                    None => ClientTlsConfig::new(),
                };

                endpoint_builder
                    .tls_config(tls_config)
                    .map_err(|e| NmxcError::InvalidEndpoint(e.to_string()))?
                    .connect()
                    .await
                    .map_err(|e| {
                        tracing::warn!(
                            uri = %uri,
                            tls_authority = tls_authority.unwrap_or("(endpoint host)"),
                            error = %e,
                            "gRPC transport connect failed"
                        );
                        NmxcError::from(e)
                    })
            } else {
                tonic::transport::Channel::from_shared(uri.to_string())
                    .map_err(|e| NmxcError::InvalidEndpoint(e.to_string()))?
                    .connect()
                    .await
                    .map_err(|e| {
                        tracing::warn!(uri = %uri, error = %e, "gRPC transport connect failed");
                        NmxcError::from(e)
                    })
            }
        };

        let channel = tokio::time::timeout(self.timeout, connect)
            .await
            .map_err(|_| {
                tracing::warn!(uri = %uri, timeout_secs = self.timeout.as_secs(), "gRPC transport connect timed out");
                NmxcError::Status(tonic::Status::deadline_exceeded(format!(
                    "connect to NMX-C at {uri} timed out after {} seconds",
                    self.timeout.as_secs()
                )))
            })??;

        tracing::info!(uri = %uri, "connected to gRPC service");
        Ok(channel)
    }
}

/// Abstraction over [`NmxcClientPool`] and test doubles.
#[async_trait::async_trait]
pub trait NmxcPool: Send + Sync + 'static {
    async fn create_client(
        &self,
        endpoint: Endpoint,
        tls: Option<&NmxcTlsConfig>,
    ) -> Result<Box<dyn Nmxc>, NmxcError>;
}

#[async_trait::async_trait]
impl NmxcPool for NmxcClientPool {
    async fn create_client(
        &self,
        endpoint: Endpoint,
        tls: Option<&NmxcTlsConfig>,
    ) -> Result<Box<dyn Nmxc>, NmxcError> {
        NmxcClientPool::create_client(self, endpoint, tls).await
    }
}

/// NMX controller observations and static configuration operations.
/// Optional capability defaults return `Unimplemented` when a client lacks support.
#[async_trait::async_trait]
pub trait Nmxc: Send + Sync + 'static {
    /// Perform a Hello handshake with the protocol version defined by RMS's
    /// vendored NMX-C schema.
    ///
    /// # Errors
    ///
    /// Returns [`NmxcError::HelloVersionMismatch`] with the sent version when the
    /// controller reports a version mismatch.
    async fn hello(&mut self, gateway_id: &str) -> Result<nmxc_model::ServerHello, NmxcError>;

    /// Read control-plane state and independent controller health.
    async fn get_domain_state_info(
        &mut self,
        _gateway_id: &str,
    ) -> Result<nmxc_model::DomainStateInfo, NmxcError> {
        Err(NmxcError::Status(tonic::Status::unimplemented(
            "GetDomainStateInfo is not supported by this NMX client",
        )))
    }

    /// Read device identities, device health, and observed port states.
    async fn get_topology_info(
        &mut self,
        _gateway_id: &str,
    ) -> Result<nmxc_model::FmTopologyInfo, NmxcError> {
        Err(NmxcError::Status(tonic::Status::unimplemented(
            "GetTopologyInfo is not supported by this NMX client",
        )))
    }

    /// Read all discovered switch nodes and their reported health.
    async fn get_switch_node_info_list(
        &mut self,
        _gateway_id: &str,
    ) -> Result<nmxc_model::GetSwitchNodeInfoListResponse, NmxcError> {
        Err(NmxcError::Status(tonic::Status::unimplemented(
            "GetSwitchNodeInfoList is not supported by this NMX client",
        )))
    }

    /// Read all discovered compute nodes and their reported health.
    async fn get_compute_node_info_list(
        &mut self,
        _gateway_id: &str,
    ) -> Result<nmxc_model::GetComputeNodeInfoListResponse, NmxcError> {
        Err(NmxcError::Status(tonic::Status::unimplemented(
            "GetComputeNodeInfoList is not supported by this NMX client",
        )))
    }

    /// Read one NMX-C static configuration value.
    async fn get_static_config(
        &mut self,
        config_file_name: &str,
        key: &str,
        gateway_id: &str,
    ) -> Result<nmxc_model::StaticConfigResponse, NmxcError>;

    /// Read complete NMX-C static configuration files.
    async fn get_static_config_files(
        &mut self,
        config_file_names: &[&str],
        gateway_id: &str,
    ) -> Result<nmxc_model::StaticConfigResponse, NmxcError>;

    /// Writes one validated static-configuration entry.
    ///
    /// Taking `managed_config::StaticConfigEntry` rather than loose strings
    /// keeps RMS's name and literal-syntax rules on every path that reaches a
    /// controller, including paths added later.
    async fn set_static_config(
        &mut self,
        entry: &managed_config::StaticConfigEntry,
        gateway_id: &str,
    ) -> Result<nmxc_model::ReturnCode, NmxcError>;

    /// Writes the supplied complete static configuration file without altering its content.
    ///
    /// Clients without file-content write support return `Unimplemented`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn example(client: &mut dyn rackmanagementservice::libnmxc::Nmxc)
    /// # -> Result<(), rackmanagementservice::libnmxc::NmxcError> {
    /// client
    ///     .set_static_config_file("fm_config", "SETTING = value\n", "gateway")
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    async fn set_static_config_file(
        &mut self,
        _config_file_name: &str,
        _content: &str,
        _gateway_id: &str,
    ) -> Result<nmxc_model::ReturnCode, NmxcError> {
        Err(NmxcError::Status(tonic::Status::unimplemented(
            "SetStaticConfig file-content writes are not supported by this NMX client",
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct LegacyNmxc(test_support::FakeNmxc);

    #[async_trait::async_trait]
    impl Nmxc for LegacyNmxc {
        async fn hello(&mut self, gateway_id: &str) -> Result<nmxc_model::ServerHello, NmxcError> {
            self.0.hello(gateway_id).await
        }

        async fn get_static_config(
            &mut self,
            config_file_name: &str,
            key: &str,
            gateway_id: &str,
        ) -> Result<nmxc_model::StaticConfigResponse, NmxcError> {
            self.0
                .get_static_config(config_file_name, key, gateway_id)
                .await
        }

        async fn get_static_config_files(
            &mut self,
            config_file_names: &[&str],
            gateway_id: &str,
        ) -> Result<nmxc_model::StaticConfigResponse, NmxcError> {
            self.0
                .get_static_config_files(config_file_names, gateway_id)
                .await
        }

        async fn set_static_config(
            &mut self,
            entry: &managed_config::StaticConfigEntry,
            gateway_id: &str,
        ) -> Result<nmxc_model::ReturnCode, NmxcError> {
            self.0.set_static_config(entry, gateway_id).await
        }
    }

    #[tokio::test]
    async fn legacy_client_retains_key_writes_and_rejects_file_writes() {
        let success = test_support::FakeNmxc::success_return_code();

        let mut client = LegacyNmxc(test_support::FakeNmxc {
            set_results: std::collections::VecDeque::from([Ok(success.clone())]),
            ..Default::default()
        });

        let entry = managed_config::StaticConfigEntry::new("fm_config", "SETTING", "value")
            .expect("valid static config entry");

        let response = client.set_static_config(&entry, "gateway").await.unwrap();

        assert_eq!(response, success);

        let error = client
            .set_static_config_file("fm_config", "SETTING = value\n", "gateway")
            .await
            .unwrap_err();

        let NmxcError::Status(status) = error else {
            panic!("expected an unsupported-capability status");
        };

        assert_eq!(status.code(), tonic::Code::Unimplemented);

        assert_eq!(
            status.message(),
            "SetStaticConfig file-content writes are not supported by this NMX client"
        );

        assert!(client.0.set_file_calls.is_empty());
    }

    #[test]
    fn endpoint_new_accepts_valid_uri() {
        let endpoint = Endpoint::new("https://10.0.0.2:9370").unwrap();

        assert_eq!(endpoint.uri.scheme_str(), Some("https"));
        assert_eq!(endpoint.uri.host(), Some("10.0.0.2"));
    }

    #[test]
    fn endpoint_new_rejects_invalid_uri() {
        let err = Endpoint::new("http://[::1").unwrap_err();

        assert!(matches!(err, NmxcError::InvalidEndpoint(_)));
    }

    #[test]
    fn nmx_return_code_returns_code_for_return_code_errors() {
        let err = NmxcError::NmxReturnCode {
            return_code: 3,
            operation: "SetStaticConfig",
        };

        assert_eq!(err.nmx_return_code(), Some(3));
    }
}
