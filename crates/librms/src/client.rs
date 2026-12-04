/*
 * SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * SPDX-License-Identifier: Apache-2.0
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use eyre::Result;
use hyper::body::Incoming;
use hyper_timeout::TimeoutConnector;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, ConfigBuilder, DigitallySignedStruct, SignatureScheme, WantsVerifier};
use tonic::body::Body;
use tonic::transport::Uri;
use tower::ServiceExt;
use tower::util::BoxCloneService;
use tryhard::backoff_strategies::FixedBackoff;
use tryhard::{NoOnRetry, RetryFutureConfig};

pub use crate::client_config::RmsClientConfig;
use crate::protos::rack_manager::rack_manager_client::RackManagerClient;
use crate::protos::rack_manager_v2::rack_manager_v2_client::RackManagerV2Client;
use crate::{ConfigurationError, RmsTlsClientError};

/// Cloneable RMS HTTP transport, exposed for caller-supplied layers.
pub type TransportService = BoxCloneService<
    hyper::Request<Body>,
    hyper::Response<Incoming>,
    hyper_util::client::legacy::Error,
>;

/// Caller-owned transport layer, reapplied whenever a connection is rebuilt.
/// Implementations must preserve the HTTP/2 request/response and error contract.
pub trait RmsTransportLayer: Send + Sync + std::fmt::Debug {
    /// Wraps the shared transport before either V1 or V2 tonic client is constructed.
    fn layer(&self, transport: TransportService) -> TransportService;
}

pub type RackManagerClientT = RackManagerClient<TransportService>;

/// Transport-backed client type exposed for RackManagerV2 connection providers.
pub type RackManagerV2ClientT = RackManagerV2Client<TransportService>;

pub type RmsTlsClientResult<T> = std::result::Result<T, RmsTlsClientError>;
pub type RmsHttpsClientResult<T> = std::result::Result<T, RmsTlsClientError>;

#[derive(Debug)]
pub struct DummyTlsVerifier {
    print_warning: bool,
}

impl Default for DummyTlsVerifier {
    fn default() -> Self {
        Self::new()
    }
}

impl DummyTlsVerifier {
    #[cfg(not(test))]
    pub fn new() -> Self {
        Self {
            // Warnings are suppressed if this is running in a unit-test
            print_warning: std::env::var_os("CARGO_MANIFEST_DIR").is_none(),
        }
    }

    #[cfg(test)]
    pub fn new() -> Self {
        Self {
            // Warnings are suppressed if this is running in a unit-test
            print_warning: false,
        }
    }
}

pub const DEFAULT_DOMAIN: &str = "localhost.localdomain";

impl ServerCertVerifier for DummyTlsVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        if self.print_warning {
            eprintln!(
                "IGNORING SERVER CERT, Please ensure that I am removed to actually validate TLS."
            );
        }
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        if self.print_warning {
            eprintln!(
                "IGNORING SERVER CERT, Please ensure that I am removed to actually validate TLS."
            );
        }
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        if self.print_warning {
            eprintln!(
                "IGNORING SERVER CERT, Please ensure that I am removed to actually validate TLS."
            );
        }
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA1,
            SignatureScheme::ECDSA_SHA1_Legacy,
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP521_SHA512,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA512,
            SignatureScheme::ED25519,
            SignatureScheme::ED448,
        ]
    }
}

// RetryConfig is intended to be a generic
// set of parameters used for defining retries.
#[derive(Debug, Clone, Copy)]
pub struct RetryConfig {
    pub retries: u32,
    pub interval: Duration,
}

impl Default for RetryConfig {
    // default returns the default retry configuration,
    // which is 10 second intervals up to 60 times.
    fn default() -> Self {
        Self {
            retries: 60,
            interval: Duration::from_secs(10),
        }
    }
}

// RmsApiConfig holds configuration used to connect
// to a given RMS API URL, including the client
// configuration itself, as well as retry config.
#[derive(Debug, Clone, Copy)]
pub struct RmsApiConfig<'a> {
    pub url: &'a str,
    pub client_config: &'a RmsClientConfig,
    pub retry_config: RetryConfig,
}

impl<'a> RmsApiConfig<'a> {
    // new creates a new RmsApiConfig, for the given
    // RMS API URL and RmsClientConfig, with
    // a default retry configuration.
    pub fn new(url: &'a str, client_config: &'a RmsClientConfig) -> Self {
        Self {
            url,
            client_config,
            retry_config: RetryConfig::default(),
        }
    }

    // with_retry_config allows a caller to set their
    // own RetryConfig beyond the default.
    pub fn with_retry_config(self, retry_config: RetryConfig) -> Self {
        Self {
            retry_config,
            ..self
        }
    }

    fn retry_config(&self) -> RetryFutureConfig<FixedBackoff, NoOnRetry> {
        RetryFutureConfig::new(self.retry_config.retries).fixed_backoff(self.retry_config.interval)
    }
}

fn rustls_client_builder() -> ConfigBuilder<ClientConfig, WantsVerifier> {
    ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        // unwrap safety: the error only comes if the configured protocol versions are
        // invalid, which should never happen with the safe defaults.
        .unwrap()
}

#[derive(Clone, Debug)]
pub struct RmsTlsClient<'a> {
    rms_client_config: &'a RmsClientConfig,
}

impl<'a> RmsTlsClient<'a> {
    pub fn new(rms_client_config: &'a RmsClientConfig) -> Self {
        Self { rms_client_config }
    }

    /// Builds the rustls configuration `build_transport` connects with.
    ///
    /// Server verification is given up only where there is nothing to verify
    /// against: the URL is plain HTTP, or the root CA could not be read. A
    /// client certificate that is missing or rejected costs client
    /// authentication alone, and `enforce_tls` turns every fallback into an
    /// error instead.
    fn tls_client_config(&self, uri: &Uri, url: &str) -> RmsTlsClientResult<rustls::ClientConfig> {
        // check for certs if the uri given is HTTPS
        // then check if enforce_(m)tls is set
        let config = if let Some(scheme) = uri.scheme()
            && scheme == &tonic::codegen::http::uri::Scheme::HTTPS
        {
            // since its https, look for certs
            match self.rms_client_config.read_root_ca() {
                Ok(root_ca) => match self.rms_client_config.read_client_cert() {
                    Ok((client_cert, client_key)) => {
                        match rustls_client_builder()
                            .with_root_certificates(root_ca.clone())
                            .with_client_auth_cert(client_cert, client_key)
                        {
                            Ok(x) => x,
                            Err(e) => {
                                if self.rms_client_config.enforce_tls {
                                    return Err(RmsTlsClientError::RustTLS(e));
                                }
                                // Only client authentication is given up here. The
                                // roots were loaded, so the server is still verified.
                                tracing::warn!(
                                    error = %e,
                                    "Client certificate rejected, connecting without client auth"
                                );
                                rustls_client_builder()
                                    .with_root_certificates(root_ca)
                                    .with_no_client_auth()
                            }
                        }
                    }
                    Err(e) => {
                        // no mtls
                        if self.rms_client_config.enforce_tls {
                            return Err(e);
                        }
                        rustls_client_builder()
                            .with_root_certificates(root_ca)
                            .with_no_client_auth()
                    }
                },
                Err(e) => {
                    // no tls
                    if self.rms_client_config.enforce_tls {
                        return Err(e);
                    }
                    rustls_client_builder()
                        .dangerous()
                        .with_custom_certificate_verifier(std::sync::Arc::new(
                            DummyTlsVerifier::new(),
                        ))
                        .with_no_client_auth()
                }
            }
        } else {
            // url was HTTP
            if self.rms_client_config.enforce_tls {
                return Err(RmsTlsClientError::Configuration(
                    ConfigurationError::InvalidHTTPURL {
                        url: url.to_string(),
                    },
                ));
            }
            rustls_client_builder()
                .dangerous()
                .with_custom_certificate_verifier(std::sync::Arc::new(DummyTlsVerifier::new()))
                .with_no_client_auth()
        };

        Ok(config)
    }

    fn build_transport<S: AsRef<str>>(
        &self,
        url: S,
    ) -> RmsTlsClientResult<(TransportService, Uri)> {
        let uri = Uri::from_str(url.as_ref()).map_err(|e| ConfigurationError::InvalidUri {
            uri_string: url.as_ref().to_string(),
            error: e,
        })?;

        let config = self.tls_client_config(&uri, url.as_ref())?;

        let mut https_connector = TimeoutConnector::new(
            hyper_rustls::HttpsConnectorBuilder::new()
                .with_tls_config(config)
                .https_or_http()
                .enable_http2()
                .build(),
        );

        https_connector.set_connect_timeout(self.rms_client_config.connect_timeout);

        let hyper_client = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
            .http2_only(true)
            // Send a PING frame every this
            .http2_keep_alive_interval(Some(Duration::from_secs(10)))
            // The server will have this much time to respond with a PONG
            .http2_keep_alive_timeout(Duration::from_secs(15))
            // Send PING even when no active http2 streams
            .http2_keep_alive_while_idle(true)
            // How many connections will be kept open, per host.
            .pool_max_idle_per_host(2)
            .timer(TokioTimer::new())
            .pool_timer(TokioTimer::new())
            .build(https_connector)
            .boxed_clone();

        let transport = match &self.rms_client_config.transport_layer {
            Some(layer) => layer.layer(hyper_client),
            None => hyper_client,
        };
        Ok((transport, uri))
    }

    /// Builds a new Client for the Rack Manager API which uses a HTTPS/TLS connector
    /// and appropriate certificates for connecting to the Rack Manager service.
    pub fn build_rms_client<S: AsRef<str>>(
        &self,
        url: S,
    ) -> RmsTlsClientResult<RackManagerClientT> {
        let (transport, uri) = self.build_transport(url)?;
        let mut rms_client = RackManagerClient::with_origin(transport, uri);

        if let Some(max_decoding_message_size) = self.rms_client_config.max_decoding_message_size {
            rms_client = rms_client.max_decoding_message_size(max_decoding_message_size);
        }

        Ok(rms_client)
    }

    /// Builds a new Client for the RackManagerV2 service.
    pub fn build_rms_client_v2<S: AsRef<str>>(
        &self,
        url: S,
    ) -> RmsTlsClientResult<RackManagerV2ClientT> {
        let (transport, uri) = self.build_transport(url)?;
        let mut client_v2 = RackManagerV2Client::with_origin(transport, uri);

        if let Some(max_decoding_message_size) = self.rms_client_config.max_decoding_message_size {
            client_v2 = client_v2.max_decoding_message_size(max_decoding_message_size);
        }

        Ok(client_v2)
    }

    /// Builds a client and retries failed `GetVersion` readiness probes.
    /// Each probe uses `client_config.connect_timeout`, including connection establishment.
    /// `None` leaves probes without a deadline.
    pub async fn retry_build_rms(
        api_config: &RmsApiConfig<'a>,
    ) -> RmsTlsClientResult<RackManagerClientT> {
        // In the retrying function, if the RmsTlsClient just fails to even build, return _that_
        // error early by putting it in the Ok(Err(e)) variant, so that tryhard doesn't keep
        // retrying a configuration error.
        let result: Result<Result<RackManagerClientT, RmsTlsClientError>, RmsTlsClientError> =
            tryhard::retry_fn(|| async move {
                let mut client = match RmsTlsClient::new(api_config.client_config)
                    .build_rms_client(api_config.url)
                {
                    Ok(client) => client,
                    // Don't let tryhard retry this, just push the error into the Ok variant
                    Err(e) => return Ok(Err(e)),
                };

                let probe = client.get_version(tonic::Request::new(
                    crate::protos::rack_manager::GetVersionRequest {},
                ));

                let readiness = match api_config.client_config.connect_timeout {
                    Some(timeout) => {
                        tokio::time::timeout(timeout, probe)
                            .await
                            .unwrap_or_else(|_| {
                                Err(tonic::Status::deadline_exceeded(
                                    "RMS readiness probe timed out",
                                ))
                            })
                    }
                    None => probe.await,
                };

                readiness
                    .inspect_err(|err| {
                        tracing::error!(
                            "error connecting client to rms (url: {}), will retry: {}",
                            api_config.url,
                            err
                        );
                    })
                    .map_err(|e| RmsTlsClientError::Connection(e.to_string()))?;

                // ok, ok
                Ok(Ok(client))
            })
            .with_config(api_config.retry_config())
            .await
            .inspect_err(|err| {
                tracing::error!(
                    "error connecting client to rack manager api (url: {}, attempts: {}): {}",
                    api_config.url,
                    api_config.retry_config.retries,
                    err
                );
            });

        result.flatten()
    }
}

#[cfg(test)]
mod tests {
    use rcgen::{
        BasicConstraints, Certificate, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair,
        KeyUsagePurpose,
    };
    use rustls::pki_types::PrivateKeyDer;
    use rustls::{ClientConnection, ServerConfig, ServerConnection};
    use tempfile::TempDir;

    use super::*;
    use crate::client_config::ClientCert;

    const URL: &str = "https://rms.test:1234";
    const SERVER_NAME: &str = "rms.test";

    /// A PEM private key that `read_client_cert` parses but rustls cannot load.
    /// This is what drives `with_client_auth_cert` into its error arm while
    /// leaving the root CA successfully loaded.
    const UNUSABLE_PKCS8_KEY: &str =
        "-----BEGIN PRIVATE KEY-----\nbm90IGEga2V5\n-----END PRIVATE KEY-----\n";

    struct TestCa {
        cert: Certificate,
        key: KeyPair,
    }

    impl TestCa {
        fn new(name: &str) -> Self {
            let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, name);
            params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
            let key = KeyPair::generate().unwrap();
            let cert = params.self_signed(&key).unwrap();
            Self { cert, key }
        }

        fn issue(&self, san: &str, eku: ExtendedKeyUsagePurpose) -> (Certificate, KeyPair) {
            let mut params = CertificateParams::new(vec![san.to_string()]).unwrap();
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, san);
            params.extended_key_usages = vec![eku];
            let key = KeyPair::generate().unwrap();
            let cert = params.signed_by(&key, &self.cert, &self.key).unwrap();
            (cert, key)
        }

        /// A server whose leaf chains to this CA.
        fn server(&self) -> ServerConfig {
            let (cert, key) = self.issue(SERVER_NAME, ExtendedKeyUsagePurpose::ServerAuth);
            ServerConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![cert.der().clone()],
                    PrivateKeyDer::try_from(key.serialize_der()).unwrap(),
                )
                .unwrap()
        }
    }

    fn write(dir: &TempDir, name: &str, contents: &str) -> String {
        let path = dir.path().join(name);
        std::fs::write(&path, contents).unwrap();
        path.to_str().unwrap().to_string()
    }

    /// Drives a full in-memory handshake and reports the client's verdict.
    fn handshake(client: ClientConfig, server: ServerConfig) -> Result<(), rustls::Error> {
        let name = ServerName::try_from(SERVER_NAME).unwrap().to_owned();
        let mut client = ClientConnection::new(Arc::new(client), name).unwrap();
        let mut server = ServerConnection::new(Arc::new(server)).unwrap();

        for _ in 0..16 {
            if !client.is_handshaking() && !server.is_handshaking() {
                break;
            }

            let mut to_server = Vec::new();
            client.write_tls(&mut to_server).unwrap();
            if !to_server.is_empty() {
                server.read_tls(&mut to_server.as_slice()).unwrap();
                // A server-side error means the client already rejected the
                // server and sent an alert; the client's verdict is reported.
                if server.process_new_packets().is_err() {
                    break;
                }
            }

            let mut to_client = Vec::new();
            server.write_tls(&mut to_client).unwrap();
            if !to_client.is_empty() {
                client.read_tls(&mut to_client.as_slice()).unwrap();
                client.process_new_packets()?;
            }
        }

        assert!(!client.is_handshaking(), "handshake never settled");
        Ok(())
    }

    /// Config whose root CA loads but whose client key rustls will reject.
    fn config_with_rejected_client_cert(
        tmp: &TempDir,
        ca: &TestCa,
        enforce_tls: bool,
    ) -> RmsClientConfig {
        let (client_cert, _) = ca.issue("rms-client", ExtendedKeyUsagePurpose::ClientAuth);
        RmsClientConfig {
            root_ca_path: Some(write(tmp, "ca.pem", &ca.cert.pem())),
            client_cert: Some(ClientCert {
                cert_path: write(tmp, "client.pem", &client_cert.pem()),
                key_path: write(tmp, "client.key", UNUSABLE_PKCS8_KEY),
            }),
            enforce_tls,
            ..Default::default()
        }
    }

    #[test]
    fn rejected_client_cert_keeps_server_verification() {
        let tmp = TempDir::new().unwrap();
        let trusted = TestCa::new("trusted-root");
        let attacker = TestCa::new("attacker-root");
        let config = config_with_rejected_client_cert(&tmp, &trusted, false);

        // The fallback under test is only reached when the roots load and the
        // client cert reads but rustls refuses the pair.
        assert!(config.read_root_ca().is_ok());
        assert!(config.read_client_cert().is_ok());

        let uri = Uri::from_str(URL).unwrap();
        let tls = RmsTlsClient::new(&config)
            .tls_client_config(&uri, URL)
            .expect("a rejected client cert must not fail the build when enforce_tls is off");

        let error = handshake(tls.clone(), attacker.server())
            .expect_err("an untrusted server must still be rejected");
        assert!(
            matches!(error, rustls::Error::InvalidCertificate(_)),
            "{error:?}"
        );

        handshake(tls, trusted.server())
            .expect("the loaded roots must still accept a correctly issued server");
    }

    #[test]
    fn rejected_client_cert_is_an_error_when_tls_is_enforced() {
        let tmp = TempDir::new().unwrap();
        let trusted = TestCa::new("trusted-root");
        let config = config_with_rejected_client_cert(&tmp, &trusted, true);

        let uri = Uri::from_str(URL).unwrap();
        let error = RmsTlsClient::new(&config)
            .tls_client_config(&uri, URL)
            .expect_err("enforce_tls must refuse to fall back");
        assert!(matches!(error, RmsTlsClientError::RustTLS(_)), "{error:?}");
    }
}
