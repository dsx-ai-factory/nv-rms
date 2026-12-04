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

use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use nv_redfish::Bmc as _;
use nv_redfish::ServiceRoot;
use nv_redfish::bmc_http::reqwest::{BmcError, Client};
use nv_redfish::bmc_http::{BmcCredentials, CacheSettings, HttpBmc};
use nv_redfish::core::{Action, DataStream, EntityTypeRef, NavProperty, ODataId, UploadReader};
use nv_redfish::resource::{PowerState as RedfishPowerState, ResetType};
use nv_redfish::schema::computer_system::{
    ComputerSystem as ComputerSystemSchema, ComputerSystemResetAction,
};
use nv_redfish::schema::computer_system_collection::ComputerSystemCollection as ComputerSystemCollectionSchema;
use nv_redfish::schema::manager::{Manager as ManagerSchema, ManagerResetAction};
use nv_redfish::schema::manager_collection::ManagerCollection as ManagerCollectionSchema;
use nv_redfish::schema::processor::Processor as ProcessorSchema;
use nv_redfish::schema::processor_collection::ProcessorCollection as ProcessorCollectionSchema;
use nv_redfish::update_service::MultipartUpdateParameters;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::compat::TokioAsyncReadCompatExt as _;
use url::Url;

use crate::error::{RedfishError, Result};
use crate::task::{RedfishTaskResponse, task_id_from_modification_response};
use crate::types::NvidiaMnnvlinkTopology;

mod json;

use json::RedfishJson;
pub use json::{ODataLink, ResourceCollection};

type NvRedfishBmc = HttpBmc<Client>;
type NvRedfishServiceRoot = ServiceRoot<NvRedfishBmc>;

static HTTP_CLIENT_REJECTING_INVALID_CERTS: OnceLock<Mutex<Option<Client>>> = OnceLock::new();
static HTTP_CLIENT_ACCEPTING_INVALID_CERTS: OnceLock<Mutex<Option<Client>>> = OnceLock::new();

/// Shared nv-redfish client holder.
///
/// Operation serialization belongs above this client, for example on the node.
/// Constructing this type is cheap: only the underlying reqwest HTTP transport
/// is cached, while endpoint credentials and ServiceRoot state remain attached
/// to each Redfish client instance.
#[derive(Clone)]
pub struct RedfishClient {
    bmc: Arc<NvRedfishBmc>,

    // ServiceRoot discovery is a BMC request. Keep it per RedfishClient
    // instance while still disabling nv-redfish's general HTTP resource cache.
    root: Arc<AsyncMutex<Option<Arc<NvRedfishServiceRoot>>>>,
}

impl RedfishClient {
    const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

    /// Default timeout for Redfish multipart firmware upload requests.
    pub const DEFAULT_UPLOAD_TIMEOUT: Duration = Duration::from_secs(600);

    /// Build a Redfish client from explicit connection data.
    pub fn new(
        host: &str,
        port: u16,
        credentials: BmcCredentials,
        dangerously_accept_invalid_certs: bool,
        https: bool,
    ) -> Result<Self> {
        Self::new_with_timeouts(
            host,
            port,
            credentials,
            dangerously_accept_invalid_certs,
            https,
            Self::CONNECT_TIMEOUT,
            Self::REQUEST_TIMEOUT,
        )
    }

    /// Build with per-instance transport limits, without changing shared defaults.
    pub fn new_with_timeouts(
        host: &str,
        port: u16,
        credentials: BmcCredentials,
        dangerously_accept_invalid_certs: bool,
        https: bool,
        connect_timeout: Duration,
        request_timeout: Duration,
    ) -> Result<Self> {
        if connect_timeout.is_zero() || request_timeout.is_zero() {
            return Err(RedfishError::InvalidArgument(
                "Redfish timeouts must be greater than zero".to_owned(),
            ));
        }
        let endpoint_url = redfish_endpoint_url(host, port, https)?;
        let client = if connect_timeout == Self::CONNECT_TIMEOUT
            && request_timeout == Self::REQUEST_TIMEOUT
        {
            cached_http_client(dangerously_accept_invalid_certs)?
        } else {
            http_client(
                dangerously_accept_invalid_certs,
                connect_timeout,
                request_timeout,
            )?
        };
        Ok(Self {
            bmc: Arc::new(HttpBmc::new(
                client,
                endpoint_url,
                credentials,
                CacheSettings::with_capacity(0),
            )),
            root: Arc::new(AsyncMutex::new(None)),
        })
    }

    /// Clear cached Redfish service discovery data.
    ///
    /// Call this after a known BMC restart or Redfish service restart. Normal
    /// operations also refresh ServiceRoot once after stale collection links
    /// return 404 or 503.
    pub async fn invalidate_cache(&self) {
        *self.root.lock().await = None;
    }

    /// GET a Redfish resource and deserialize the body into `T`.
    ///
    /// The path must be origin-relative (`/redfish/v1/...`). Absolute and
    /// protocol-relative URIs are rejected so BMC-supplied `@odata.id` values
    /// cannot send credentials off-box. nv-redfish then resolves the remaining
    /// path against the configured BMC origin.
    ///
    /// `@odata.id` and `@odata.etag` are taken by the nv-redfish entity
    /// envelope and are not deserialized into `T`. Do not require those
    /// fields on `T`; a normal Redfish payload will then fail to decode.
    pub async fn get_resource<T>(&self, path: &str) -> Result<T>
    where
        T: DeserializeOwned + Clone + Send + Sync + 'static,
    {
        let path = bmc_relative_uri(path)?;
        let document: Arc<RedfishJson<T>> = self
            .resource_schema_at(&ODataId::from(path.to_owned()))
            .await?;
        Ok(Arc::unwrap_or_clone(document).into_body())
    }

    /// GET a Redfish resource as untyped JSON through nv-redfish.
    ///
    /// Prefer [`Self::get_resource`] with a struct when the fields are known.
    /// Use this for one-off vendor keys that are not worth modeling yet.
    ///
    /// Same envelope as [`Self::get_resource`]: `@odata.id` and `@odata.etag`
    /// are not deserialized into the returned [`serde_json::Value`]. Do not
    /// require those fields on a typed `T`; a normal Redfish payload will then
    /// fail to decode.
    pub async fn get_json(&self, path: &str) -> Result<serde_json::Value> {
        self.get_resource(path).await
    }

    /// POST a Redfish action whose `target` was advertised by the BMC.
    ///
    /// The target is resolved and origin-checked by nv-redfish `HttpBmc` before
    /// credentials are attached. Absolute and protocol-relative URIs are
    /// rejected here as well so a BMC cannot redirect credentials off-box.
    pub async fn post_action(&self, target: &str, payload: &serde_json::Value) -> Result<()> {
        let target = bmc_relative_uri(target)?;

        let action: Action<serde_json::Value, serde_json::Value> =
            serde_json::from_value(serde_json::json!({ "target": target })).map_err(|error| {
                RedfishError::InvalidArgument(format!(
                    "invalid Redfish action target {target}: {error}"
                ))
            })?;

        map_action_result(
            format!("POST {target} via nv-redfish"),
            action.run(self.bmc.as_ref(), payload).await,
        )
    }

    /// Cycle auxiliary power through the NVIDIA OEM chassis action on this BMC.
    ///
    /// A configured action path is authoritative. Otherwise discover a unique
    /// `#NvidiaChassis.AuxPowerReset` target. Never substitute a system/manager
    /// reset, and never retry the POST: loss of connectivity may mean it ran.
    /// Success means acceptance, not completion or BMC readiness.
    pub async fn aux_power_cycle(&self, action_path: Option<&str>) -> Result<()> {
        let target = if let Some(path) = action_path {
            validate_configured_power_path(path)?;
            path.to_owned()
        } else {
            let chassis: ResourceCollection = self.get_resource("/redfish/v1/Chassis").await?;
            let mut target = None;
            for member in chassis.members {
                let resource = self.get_json(&member.odata_id).await?;
                if let Some(path) = resource
                    .pointer("/Actions/Oem/#NvidiaChassis.AuxPowerReset/target")
                    .and_then(serde_json::Value::as_str)
                {
                    bmc_relative_uri(path)?;
                    if target.as_deref().is_some_and(|existing| existing != path) {
                        return Err(RedfishError::FailedPrecondition(
                            "BMC advertises multiple auxiliary power reset targets; refusing an ambiguous tray reset".to_owned(),
                        ));
                    }
                    target = Some(path.to_owned());
                }
            }
            target.ok_or_else(|| {
                RedfishError::FailedPrecondition(
                    "BMC does not advertise a NvidiaChassis.AuxPowerReset action".to_owned(),
                )
            })?
        };

        let result = self
            .post_action(&target, &serde_json::json!({"ResetType": "AuxPowerCycle"}))
            .await;
        // Even a lost response may have restarted the BMC.
        self.invalidate_cache().await;
        result
    }

    /// Read a ComputerSystem power state through nv-redfish resource navigation.
    pub async fn computer_system_power_state(
        &self,
        system_id: &str,
    ) -> Result<Option<RedfishPowerState>> {
        self.computer_system_power_state_with_path(system_id, None)
            .await
    }

    /// Resolve the resource URI of a ComputerSystem by ID through Redfish discovery.
    pub async fn discover_computer_system_uri(&self, system_id: &str) -> Result<String> {
        let system = self.computer_system_schema(system_id).await?;
        Ok(system.odata_id().to_string())
    }

    /// Read host power state from an override, or retain ID-based discovery.
    ///
    /// An explicit path is authoritative: failures do not fall back to discovery.
    pub async fn computer_system_power_state_with_path(
        &self,
        system_id: &str,
        system_path: Option<&str>,
    ) -> Result<Option<RedfishPowerState>> {
        let system = self.power_system_schema(system_id, system_path).await?;
        Ok(system.power_state.flatten())
    }

    async fn power_system_schema(
        &self,
        system_id: &str,
        system_path: Option<&str>,
    ) -> Result<Arc<ComputerSystemSchema>> {
        match system_path {
            Some(path) => {
                validate_configured_power_path(path)?;
                self.resource_schema_at(&ODataId::from(path.to_owned()))
                    .await
            }
            None => self.computer_system_schema(system_id).await,
        }
    }

    /// Reset a ComputerSystem using the resource-provided action target.
    pub async fn reset_computer_system(
        &self,
        system_id: &str,
        reset_type: ResetType,
    ) -> Result<()> {
        self.reset_computer_system_with_paths(system_id, None, None, reset_type)
            .await
    }

    /// Reset a host using an explicit action, a configured resource's action,
    /// or the existing ID-based discovery, in that order.
    pub async fn reset_computer_system_with_paths(
        &self,
        system_id: &str,
        system_path: Option<&str>,
        reset_path: Option<&str>,
        reset_type: ResetType,
    ) -> Result<()> {
        let system;
        let configured_reset;
        let reset = if let Some(path) = reset_path {
            configured_reset = configured_reset_action::<ComputerSystemResetAction>(path)?;
            &configured_reset
        } else {
            system = self.power_system_schema(system_id, system_path).await?;
            system
                .actions
                .as_ref()
                .and_then(|actions| actions.reset.as_ref())
                .ok_or_else(|| {
                    RedfishError::FailedPrecondition(format!(
                        "ComputerSystem {system_id} Reset action is not available"
                    ))
                })?
        };

        let result = reset
            .run(
                self.bmc.as_ref(),
                &ComputerSystemResetAction {
                    redfish_annotations: Default::default(),
                    reset_type: Some(reset_type),
                },
            )
            .await;

        map_action_result(format!("POST {} via nv-redfish", reset.target), result)
    }

    /// Reset a Manager using the resource-provided action target.
    pub async fn reset_manager(&self, manager_id: &str, reset_type: ResetType) -> Result<()> {
        self.reset_manager_with_path(manager_id, None, reset_type)
            .await
    }

    /// Resolve the resource URI of a Manager by ID through Redfish discovery.
    pub async fn discover_manager_uri(&self, manager_id: &str) -> Result<String> {
        let manager = self.manager_schema(manager_id).await?;
        Ok(manager.odata_id().to_string())
    }

    /// Reset a manager at a configured action path, or discover its action by ID.
    ///
    /// An explicit path is authoritative: failures do not fall back to discovery.
    pub async fn reset_manager_with_path(
        &self,
        manager_id: &str,
        reset_path: Option<&str>,
        reset_type: ResetType,
    ) -> Result<()> {
        let manager;
        let configured_reset;
        let reset = if let Some(path) = reset_path {
            configured_reset = configured_reset_action::<ManagerResetAction>(path)?;
            &configured_reset
        } else {
            manager = self.manager_schema(manager_id).await?;
            manager
                .actions
                .as_ref()
                .and_then(|actions| actions.reset.as_ref())
                .ok_or_else(|| {
                    RedfishError::FailedPrecondition(format!(
                        "Manager {manager_id} Reset action is not available"
                    ))
                })?
        };

        let result = reset
            .run(
                self.bmc.as_ref(),
                &ManagerResetAction {
                    redfish_annotations: Default::default(),
                    reset_type: Some(reset_type),
                },
            )
            .await;

        self.invalidate_cache().await;

        map_action_result(format!("POST {} via nv-redfish", reset.target), result)
    }

    /// Read NVIDIA MNNVLink topology from a ComputerSystem processor OEM block.
    ///
    /// nv-redfish owns resource navigation. Its schema does not type this OEM
    /// object, so only `Oem.Nvidia.MNNVLinkTopology` is decoded locally.
    pub async fn computer_system_processor_oem_nvidia_mnnvlink_topology(
        &self,
        system_id: &str,
        processor_id: &str,
    ) -> Result<NvidiaMnnvlinkTopology> {
        let processor = self
            .computer_system_processor_schema(system_id, processor_id)
            .await?;

        nvidia_mnnvlink_topology_from_processor(
            &processor,
            &format!("ComputerSystem {system_id} Processor {processor_id}"),
        )?
        .ok_or_else(|| {
            RedfishError::NotFound(format!(
                "MNNVLinkTopology not found in ComputerSystem {system_id} Processor {processor_id}"
            ))
        })
    }

    /// Discover NVIDIA MNNVLink topology from the ComputerSystem processor graph.
    ///
    /// This follows the BMC-advertised Systems and Processors links and returns
    /// the first processor that exposes `Oem.Nvidia.MNNVLinkTopology`.
    pub async fn nvidia_mnnvlink_topology(&self) -> Result<NvidiaMnnvlinkTopology> {
        let systems = self.computer_system_collection_schema().await?;
        let mut first_discovery_error = None;

        for system_ref in &systems.members {
            let system_id = system_ref.id().clone();

            let system = match system_ref.get(self.bmc.as_ref()).await {
                Ok(system) => system,
                Err(error) => {
                    first_discovery_error.get_or_insert_with(|| {
                        map_redfish_error(&format!("GET {system_id} via nv-redfish"), &error)
                    });

                    continue;
                }
            };

            let Some(processors_ref) = system.processors.as_ref() else {
                continue;
            };

            let processors: Arc<ProcessorCollectionSchema> =
                match processors_ref.get(self.bmc.as_ref()).await {
                    Ok(processors) => processors,
                    Err(error) => {
                        first_discovery_error.get_or_insert_with(|| {
                            map_redfish_error(
                                &format!("GET {} via nv-redfish", processors_ref.id()),
                                &error,
                            )
                        });

                        continue;
                    }
                };

            for processor_ref in &processors.members {
                let processor_id = processor_ref.id().clone();

                let processor = match processor_ref.get(self.bmc.as_ref()).await {
                    Ok(processor) => processor,
                    Err(error) => {
                        first_discovery_error.get_or_insert_with(|| {
                            map_redfish_error(&format!("GET {processor_id} via nv-redfish"), &error)
                        });

                        continue;
                    }
                };

                if let Some(topology) = nvidia_mnnvlink_topology_from_processor(
                    &processor,
                    &format!("ComputerSystem {system_id} Processor {processor_id}"),
                )? {
                    return Ok(topology);
                }
            }
        }

        if let Some(error) = first_discovery_error {
            return Err(error);
        }

        Err(RedfishError::NotFound(
            "MNNVLinkTopology not found in any ComputerSystem Processor".to_owned(),
        ))
    }

    /// Upload a firmware stream through Redfish UpdateService multipart update.
    ///
    /// Returns the TaskService task ID from the Redfish response.
    ///
    /// TaskService monitor URIs are normalized to the task ID because RMS
    /// polling still uses the existing NVFWUPD task-status API.
    pub async fn multipart_update_firmware<R>(
        &self,
        update_stream: DataStream<R>,
        targets: Vec<String>,
        force_update: bool,
    ) -> Result<String>
    where
        R: UploadReader,
    {
        self.multipart_update_firmware_with_timeout(
            update_stream,
            targets,
            force_update,
            Self::DEFAULT_UPLOAD_TIMEOUT,
        )
        .await
    }

    /// Upload a firmware stream with a caller-provided multipart request timeout.
    pub async fn multipart_update_firmware_with_timeout<R>(
        &self,
        update_stream: DataStream<R>,
        targets: Vec<String>,
        force_update: bool,
        upload_timeout: Duration,
    ) -> Result<String>
    where
        R: UploadReader,
    {
        if upload_timeout.is_zero() {
            return Err(RedfishError::InvalidArgument(
                "multipart firmware upload timeout must be greater than zero".to_owned(),
            ));
        }

        let parameters = MultipartUpdateParameters::builder()
            .with_force_update(force_update)
            .with_targets(targets)
            .build();

        let root = self.root().await?;

        let update_service = match root
            .update_service()
            .await
            .map_err(|error| map_nv_redfish_error("GET UpdateService via nv-redfish", error))
        {
            Err(error) if should_refresh_service_root(&error) => {
                let root = self.refresh_root(&root).await?;

                root.update_service().await.map_err(|error| {
                    map_nv_redfish_error("GET UpdateService via nv-redfish", error)
                })?
            }
            result => result?,
        }
        .ok_or_else(|| RedfishError::NotFound("Redfish UpdateService not found".to_owned()))?;

        let response = update_service
            .multipart_update_from_reader::<_, _, RedfishTaskResponse>(
                &parameters,
                update_stream,
                upload_timeout,
            )
            .await
            .map_err(|error| {
                map_nv_redfish_error("POST UpdateService multipart update via nv-redfish", error)
            })?;

        task_id_from_modification_response(response).ok_or_else(|| {
            RedfishError::Internal(
                "no task ID in Redfish UpdateService multipart response".to_owned(),
            )
        })
    }

    /// Upload firmware from a local file path.
    pub async fn multipart_update_firmware_from_path(
        &self,
        firmware_path: impl AsRef<Path>,
        targets: Vec<String>,
        force_update: bool,
    ) -> Result<String> {
        self.multipart_update_firmware_from_path_with_timeout(
            firmware_path,
            targets,
            force_update,
            Self::DEFAULT_UPLOAD_TIMEOUT,
        )
        .await
    }

    /// Upload firmware from a local file path with a caller-provided multipart request timeout.
    pub async fn multipart_update_firmware_from_path_with_timeout(
        &self,
        firmware_path: impl AsRef<Path>,
        targets: Vec<String>,
        force_update: bool,
        upload_timeout: Duration,
    ) -> Result<String> {
        if upload_timeout.is_zero() {
            return Err(RedfishError::InvalidArgument(
                "multipart firmware upload timeout must be greater than zero".to_owned(),
            ));
        }

        let firmware_path = firmware_path.as_ref().to_path_buf();
        let file_name = firmware_path
            .file_name()
            .map(|file_name| file_name.to_string_lossy().into_owned())
            .filter(|file_name| !file_name.is_empty())
            .ok_or_else(|| {
                RedfishError::InvalidArgument(format!(
                    "firmware path {} does not include a file name",
                    firmware_path.display()
                ))
            })?;

        let file = tokio::fs::File::open(&firmware_path)
            .await
            .map_err(|source| RedfishError::OpenFirmwareFile {
                path: firmware_path.clone(),
                source,
            })?;

        let content_length = file
            .metadata()
            .await
            .map_err(|source| RedfishError::ReadFirmwareFileMetadata {
                path: firmware_path.clone(),
                source,
            })?
            .len();

        let update_stream =
            DataStream::new(file_name, file.compat()).with_content_length(content_length);

        self.multipart_update_firmware_with_timeout(
            update_stream,
            targets,
            force_update,
            upload_timeout,
        )
        .await
    }

    async fn computer_system_schema(&self, system_id: &str) -> Result<Arc<ComputerSystemSchema>> {
        let conventional_path = ODataId::from(format!("/redfish/v1/Systems/{system_id}"));

        let direct_error = match self.resource_schema_at(&conventional_path).await {
            Ok(system) if computer_system_schema_matches(&system, system_id) => return Ok(system),
            Ok(_) => None,
            Err(error) => Some(error),
        };

        let collection = self.computer_system_collection_schema().await?;
        match self
            .resource_schema_from_collection(
                "ComputerSystem",
                system_id,
                &collection.members,
                computer_system_schema_matches,
            )
            .await
        {
            Ok(system) => Ok(system),
            Err(error) if matches!(&error, RedfishError::NotFound(_)) => {
                Err(direct_error.unwrap_or(error))
            }
            Err(error) => Err(error),
        }
    }

    async fn computer_system_collection_schema(
        &self,
    ) -> Result<Arc<ComputerSystemCollectionSchema>> {
        let root = self.root().await?;

        match self
            .computer_system_collection_schema_from_root(root.as_ref())
            .await
        {
            Err(error) if should_refresh_service_root(&error) => {
                let root = self.refresh_root(&root).await?;

                self.computer_system_collection_schema_from_root(root.as_ref())
                    .await
            }
            result => result,
        }
    }

    async fn computer_system_collection_schema_from_root(
        &self,
        root: &NvRedfishServiceRoot,
    ) -> Result<Arc<ComputerSystemCollectionSchema>> {
        match root.root.systems.as_ref() {
            Some(systems_ref) => systems_ref.get(self.bmc.as_ref()).await.map_err(|error| {
                map_redfish_error(&format!("GET {} via nv-redfish", systems_ref.id()), &error)
            }),
            None => {
                self.resource_schema_at(&ODataId::from("/redfish/v1/Systems".to_owned()))
                    .await
            }
        }
    }

    async fn manager_schema(&self, manager_id: &str) -> Result<Arc<ManagerSchema>> {
        let conventional_path = ODataId::from(format!("/redfish/v1/Managers/{manager_id}"));

        let direct_error = match self.resource_schema_at(&conventional_path).await {
            Ok(manager) if manager_schema_matches(&manager, manager_id) => return Ok(manager),
            Ok(_) => None,
            Err(error) => Some(error),
        };

        let collection = self.manager_collection_schema().await?;
        match self
            .resource_schema_from_collection(
                "Manager",
                manager_id,
                &collection.members,
                manager_schema_matches,
            )
            .await
        {
            Ok(manager) => Ok(manager),
            Err(error) if matches!(&error, RedfishError::NotFound(_)) => {
                Err(direct_error.unwrap_or(error))
            }
            Err(error) => Err(error),
        }
    }

    async fn manager_collection_schema(&self) -> Result<Arc<ManagerCollectionSchema>> {
        let root = self.root().await?;

        match self
            .manager_collection_schema_from_root(root.as_ref())
            .await
        {
            Err(error) if should_refresh_service_root(&error) => {
                let root = self.refresh_root(&root).await?;

                self.manager_collection_schema_from_root(root.as_ref())
                    .await
            }
            result => result,
        }
    }

    async fn manager_collection_schema_from_root(
        &self,
        root: &NvRedfishServiceRoot,
    ) -> Result<Arc<ManagerCollectionSchema>> {
        match root.root.managers.as_ref() {
            Some(managers_ref) => managers_ref.get(self.bmc.as_ref()).await.map_err(|error| {
                map_redfish_error(&format!("GET {} via nv-redfish", managers_ref.id()), &error)
            }),
            None => {
                self.resource_schema_at(&ODataId::from("/redfish/v1/Managers".to_owned()))
                    .await
            }
        }
    }

    async fn computer_system_processor_schema(
        &self,
        system_id: &str,
        processor_id: &str,
    ) -> Result<Arc<ProcessorSchema>> {
        let system = self.computer_system_schema(system_id).await?;

        let processors_ref = system.processors.as_ref().ok_or_else(|| {
            RedfishError::NotFound(format!(
                "Processor collection not found for ComputerSystem {system_id}"
            ))
        })?;

        let processors: Arc<ProcessorCollectionSchema> = processors_ref
            .get(self.bmc.as_ref())
            .await
            .map_err(|error| {
                map_redfish_error(
                    &format!("GET {} via nv-redfish", processors_ref.id()),
                    &error,
                )
            })?;

        self.resource_schema_from_collection(
            &format!("ComputerSystem {system_id} Processor"),
            processor_id,
            &processors.members,
            processor_schema_matches,
        )
        .await
    }

    async fn resource_schema_at<T>(&self, path: &ODataId) -> Result<Arc<T>>
    where
        T: EntityTypeRef + for<'de> Deserialize<'de> + 'static,
    {
        self.bmc
            .get(path)
            .await
            .map_err(|error| map_redfish_error(&format!("GET {path} via nv-redfish"), &error))
    }

    async fn resource_schema_from_collection<T>(
        &self,
        resource_type: &str,
        resource_id: &str,
        members: &[NavProperty<T>],
        matches_resource: fn(&T, &str) -> bool,
    ) -> Result<Arc<T>>
    where
        T: EntityTypeRef + for<'de> Deserialize<'de> + 'static,
    {
        let mut target_error = None;

        for member in members {
            let member_id = member.id().clone();
            let result = member.get(self.bmc.as_ref()).await;

            match result {
                Ok(resource) if matches_resource(&resource, resource_id) => return Ok(resource),
                Ok(_) => {}
                Err(error) if member_id.last_segment() == Some(resource_id) => {
                    let context = format!("GET {member_id} via nv-redfish");
                    target_error.get_or_insert_with(|| map_redfish_error(&context, &error));
                }
                Err(_) => {}
            }
        }

        if let Some(error) = target_error {
            return Err(error);
        }

        Err(RedfishError::NotFound(format!(
            "{resource_type} {resource_id} not found"
        )))
    }

    async fn root(&self) -> Result<Arc<NvRedfishServiceRoot>> {
        let mut cached_root = self.root.lock().await;

        if let Some(root) = cached_root.as_ref() {
            return Ok(Arc::clone(root));
        }

        let root = self.fetch_root().await?;
        *cached_root = Some(Arc::clone(&root));

        Ok(root)
    }

    async fn refresh_root(
        &self,
        stale_root: &Arc<NvRedfishServiceRoot>,
    ) -> Result<Arc<NvRedfishServiceRoot>> {
        let mut cached_root = self.root.lock().await;

        if let Some(root) = cached_root.as_ref()
            && !Arc::ptr_eq(root, stale_root)
        {
            return Ok(Arc::clone(root));
        }

        let root = self.fetch_root().await?;
        *cached_root = Some(Arc::clone(&root));

        Ok(root)
    }

    async fn fetch_root(&self) -> Result<Arc<NvRedfishServiceRoot>> {
        ServiceRoot::new(Arc::clone(&self.bmc))
            .await
            .map(Arc::new)
            .map_err(|error| map_nv_redfish_error("GET /redfish/v1 via nv-redfish", error))
    }
}

fn cached_http_client(dangerously_accept_invalid_certs: bool) -> Result<Client> {
    let cache = if dangerously_accept_invalid_certs {
        &HTTP_CLIENT_ACCEPTING_INVALID_CERTS
    } else {
        &HTTP_CLIENT_REJECTING_INVALID_CERTS
    };

    let mut cache = cache.get_or_init(|| Mutex::new(None)).lock().map_err(|_| {
        RedfishError::Internal("Redfish HTTP client cache lock poisoned".to_owned())
    })?;

    if let Some(client) = cache.as_ref() {
        return Ok(client.clone());
    }

    let client = http_client(
        dangerously_accept_invalid_certs,
        RedfishClient::CONNECT_TIMEOUT,
        RedfishClient::REQUEST_TIMEOUT,
    )?;

    *cache = Some(client.clone());

    Ok(client)
}

/// Accept only origin-relative Redfish paths so BMC-supplied URIs cannot leave
/// the configured host.
fn bmc_relative_uri(uri: &str) -> Result<&str> {
    let uri = uri.trim();
    if uri.is_empty() {
        return Err(RedfishError::InvalidArgument(
            "Redfish URI must not be empty".to_owned(),
        ));
    }
    if uri.contains("://") || uri.starts_with("//") || !uri.starts_with('/') {
        return Err(RedfishError::InvalidArgument(format!(
            "Redfish URI must be an origin-relative path, not {uri}"
        )));
    }
    Ok(uri)
}

/// The BMC HTTP client: nv-redfish's defaults, on a TLS config of our own.
///
/// nv-redfish lets reqwest build the TLS config, and reqwest has no switch for
/// session resumption. `Client::with_client` takes a client built here, but
/// skips nv-redfish's redirect guard, so the guard is rebuilt below.
fn http_client(
    dangerously_accept_invalid_certs: bool,
    connect_timeout: Duration,
    request_timeout: Duration,
) -> Result<Client> {
    let client = reqwest::Client::builder()
        .use_preconfigured_tls(bmc_tls_config(dangerously_accept_invalid_certs)?)
        .user_agent("nv-redfish/v1")
        .connect_timeout(connect_timeout)
        .timeout(request_timeout)
        .tcp_keepalive(Duration::from_secs(60))
        .redirect(same_origin_redirects())
        // BMCs and the test server close idle sockets without a clean
        // Connection: close. Reusing one turns the next GET into
        // "error sending request" even though the server is answering.
        .pool_max_idle_per_host(0)
        .build()
        .map_err(|source| RedfishError::CreateHttpClient { source })?;

    Ok(Client::with_client(client))
}

/// TLS as reqwest builds it for this workspace, with session resumption off.
///
/// Some BMCs request an optional client certificate and abort a resumed
/// handshake with alert 80 (internal error), as an OpenSSL server without a
/// session ID context does. Every request opens its own connection, so a
/// client that resumes fails every request after the first on such a BMC.
fn bmc_tls_config(dangerously_accept_invalid_certs: bool) -> Result<rustls::ClientConfig> {
    // RMS installs aws-lc-rs at startup. Without that, rustls cannot pick a
    // provider on its own, because aws-lc-rs and ring are both linked.
    let provider = rustls::crypto::CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(rustls::ALL_VERSIONS)
        .map_err(|error| RedfishError::Internal(format!("BMC TLS versions: {error}")))?;

    let mut config = if dangerously_accept_invalid_certs {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCert))
            .with_no_client_auth()
    } else {
        builder
            .with_root_certificates(trusted_roots())
            .with_no_client_auth()
    };

    config.resumption = rustls::client::Resumption::disabled();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

/// The roots reqwest trusts with this workspace's features: the bundled
/// webpki roots and the platform store. Platform certificates that rustls
/// cannot parse are skipped, as reqwest skips them.
fn trusted_roots() -> rustls::RootCertStore {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    roots
}

/// The `insecure_bmc` policy: any server certificate and any handshake
/// signature, the same contract as reqwest's `danger_accept_invalid_certs`.
#[derive(Debug)]
struct AcceptAnyServerCert;

impl rustls::client::danger::ServerCertVerifier for AcceptAnyServerCert {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    // reqwest's list. Old BMCs still sign TLS 1.2 handshakes with SHA-1.
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        vec![
            rustls::SignatureScheme::RSA_PKCS1_SHA1,
            rustls::SignatureScheme::ECDSA_SHA1_Legacy,
            rustls::SignatureScheme::RSA_PKCS1_SHA256,
            rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            rustls::SignatureScheme::RSA_PKCS1_SHA384,
            rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
            rustls::SignatureScheme::RSA_PKCS1_SHA512,
            rustls::SignatureScheme::ECDSA_NISTP521_SHA512,
            rustls::SignatureScheme::RSA_PSS_SHA256,
            rustls::SignatureScheme::RSA_PSS_SHA384,
            rustls::SignatureScheme::RSA_PSS_SHA512,
            rustls::SignatureScheme::ED25519,
            rustls::SignatureScheme::ED448,
        ]
    }
}

/// nv-redfish's redirect guard: a redirect to another origin would carry the
/// BMC credentials there. Same-origin redirects keep reqwest's limit of 10.
fn same_origin_redirects() -> reqwest::redirect::Policy {
    let limited = reqwest::redirect::Policy::default();
    reqwest::redirect::Policy::custom(move |attempt| {
        let Some(original_url) = attempt.previous().first() else {
            return attempt.error("redirect attempt is missing the original URL");
        };

        if attempt.url().origin() != original_url.origin() {
            return attempt.error("cross-origin redirects are not allowed");
        }

        limited.redirect(attempt)
    })
}

fn redfish_endpoint_url(host: &str, port: u16, https: bool) -> Result<Url> {
    let scheme = if https { "https" } else { "http" };

    let authority = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    };

    Url::parse(&format!("{scheme}://{authority}:{port}")).map_err(|source| {
        RedfishError::InvalidEndpoint {
            host: host.to_owned(),
            port,
            source,
        }
    })
}

fn computer_system_schema_matches(system: &ComputerSystemSchema, expected_id: &str) -> bool {
    system.id == expected_id || system.odata_id().last_segment() == Some(expected_id)
}

fn manager_schema_matches(manager: &ManagerSchema, expected_id: &str) -> bool {
    manager.id == expected_id || manager.odata_id().last_segment() == Some(expected_id)
}

fn processor_schema_matches(processor: &ProcessorSchema, expected_id: &str) -> bool {
    processor.id == expected_id || processor.odata_id().last_segment() == Some(expected_id)
}

fn nvidia_mnnvlink_topology_from_processor(
    processor: &ProcessorSchema,
    context: &str,
) -> Result<Option<NvidiaMnnvlinkTopology>> {
    let Some(topology) = processor
        .oem
        .as_ref()
        .and_then(|oem| oem.additional_properties.get("Nvidia"))
        .and_then(|nvidia| nvidia.get("MNNVLinkTopology"))
        .cloned()
    else {
        return Ok(None);
    };

    serde_json::from_value(topology).map(Some).map_err(|error| {
        RedfishError::InvalidArgument(format!("MNNVLinkTopology invalid in {context}: {error}"))
    })
}

fn validate_configured_power_path(path: &str) -> Result<()> {
    if !(path == "/redfish/v1" || path.starts_with("/redfish/v1/"))
        || path.contains("//")
        || path.split('/').any(|segment| matches!(segment, "." | ".."))
        || !path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'-' | b'.'))
    {
        return Err(RedfishError::InvalidArgument(
            "power override must be a plain same-origin /redfish/v1 path without traversal"
                .to_owned(),
        ));
    }
    Ok(())
}

fn configured_reset_action<T>(path: &str) -> Result<nv_redfish::core::Action<T, ()>> {
    validate_configured_power_path(path)?;
    // nv-redfish actions expose only a deserialization constructor.
    serde_json::from_value(serde_json::json!({"target": path}))
        .map_err(|error| RedfishError::InvalidArgument(format!("invalid reset action: {error}")))
}

fn map_action_result<T>(context: String, result: std::result::Result<T, BmcError>) -> Result<()> {
    match result {
        Ok(_) => Ok(()),
        Err(error) => Err(map_redfish_error(&context, &error)),
    }
}

fn should_refresh_service_root(error: &RedfishError) -> bool {
    matches!(
        error,
        RedfishError::NotFound(_) | RedfishError::Unavailable(_)
    )
}

fn map_redfish_error(context: &str, error: &BmcError) -> RedfishError {
    match error {
        BmcError::ReqwestError(error) => {
            let message = format!("{context}: {error}");

            if error.is_timeout() {
                RedfishError::Timeout(message)
            } else if error.is_connect() {
                let reqwest_message = error.to_string().to_ascii_lowercase();

                if reqwest_message.contains("dns") || reqwest_message.contains("resolve") {
                    RedfishError::DnsResolutionFailed(message)
                } else {
                    RedfishError::ConnectionRefused(message)
                }
            } else if error.is_request() {
                RedfishError::Unavailable(message)
            } else {
                RedfishError::Internal(message)
            }
        }
        BmcError::InvalidResponse { status, .. } => {
            let message = format!("{context}: HTTP {}", status.as_u16());

            match status.as_u16() {
                401 => RedfishError::Unauthenticated(message),
                403 => RedfishError::Forbidden(message),
                404 => RedfishError::NotFound(message),
                408 => RedfishError::Timeout(message),
                409 => RedfishError::AlreadyExists(message),
                502 => RedfishError::Unavailable(message),
                503 => RedfishError::Unavailable(message),
                504 => RedfishError::Unavailable(message),
                _ => RedfishError::Internal(message),
            }
        }
        BmcError::InvalidRequest(message) => {
            RedfishError::InvalidArgument(format!("{context}: {message}"))
        }
        _ => RedfishError::Internal(format!("{context}: {error}")),
    }
}

fn map_nv_redfish_error(context: &str, error: nv_redfish::Error<NvRedfishBmc>) -> RedfishError {
    match error {
        nv_redfish::Error::Bmc(error) => map_redfish_error(context, &error),
        nv_redfish::Error::ActionNotAvailable => {
            RedfishError::FailedPrecondition(format!("{context}: action is not available"))
        }
        nv_redfish::Error::UpdateServiceMultipartHttpPushUriNotAvailable => {
            RedfishError::FailedPrecondition(format!(
                "{context}: UpdateService MultipartHttpPushUri is not available"
            ))
        }
        nv_redfish::Error::Json(error) => RedfishError::Internal(format!("{context}: {error}")),
    }
}

#[cfg(test)]
mod tests;
