// Copyright 2025 The Drasi Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{
    collections::HashMap,
    fmt,
    num::NonZeroUsize,
    sync::{Arc, Mutex as SyncMutex, PoisonError},
};

use anyhow::Context;
use derive_more::Debug;
use drasi_host_sdk::{management::HostManagementResources, plugins::PluginLibrary, PluginRegistry};
use drasi_lib::{
    application::{
        ApplicationContext, ApplicationReaction, ApplicationSource, ApplicationSourceHandle,
    },
    definition::{is_application_kind, GraphDefinition, RoleSection},
    graph::{ConstructedComponent, InputEnvelope},
    ComponentLogRuntime, DrasiLib, LogPolicy,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, Mutex, RwLock};
use utoipa::ToSchema;

use test_data_store::{
    test_repo_storage::models::{
        DrasiLibInstanceConfig as TestDrasiLibInstanceConfig, TestDrasiLibInstanceDefinition,
    },
    test_run_storage::{
        ParseTestRunDrasiLibInstanceIdError, ParseTestRunIdError, TestRunDrasiLibInstanceId,
        TestRunDrasiLibInstanceStorage, TestRunId,
    },
};

#[cfg(test)]
pub(crate) mod tests;

/// Runtime configuration for a test run drasi-lib instance.
#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct TestRunDrasiLibInstanceConfig {
    #[serde(default = "default_start_immediately")]
    pub start_immediately: bool,
    pub test_drasi_lib_instance_id: String,
    pub test_run_overrides: Option<TestRunDrasiLibInstanceOverrides>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub test_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub test_repo_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub test_run_id: Option<String>,
}

fn default_start_immediately() -> bool {
    true
}

/// Overrides for drasi-lib instance configuration at runtime.
#[derive(Clone, Debug, Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct TestRunDrasiLibInstanceOverrides {
    /// Override log level (trace, debug, info, warn, error).
    pub log_level: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct DrasiLibRuntimeInfo {
    pub instance_id: String,
    /// Informational identifier of the sole runtime, not a configuration selector.
    #[schema(example = "computationGraph")]
    pub execution_mode: String,
    pub running: bool,
}

impl TryFrom<&TestRunDrasiLibInstanceConfig> for TestRunId {
    type Error = ParseTestRunIdError;

    fn try_from(value: &TestRunDrasiLibInstanceConfig) -> Result<Self, Self::Error> {
        let test_repo_id = value.test_repo_id.as_ref().ok_or_else(|| {
            ParseTestRunIdError::InvalidValues("test_repo_id is required".to_string())
        })?;
        let test_id = value
            .test_id
            .as_ref()
            .ok_or_else(|| ParseTestRunIdError::InvalidValues("test_id is required".to_string()))?;
        let default_run_id = chrono::Utc::now().format("%Y%m%d%H%M%S").to_string();
        let test_run_id = value
            .test_run_id
            .as_ref()
            .map(|s| s.to_string())
            .unwrap_or(default_run_id);

        Ok(TestRunId::new(test_repo_id, test_id, &test_run_id))
    }
}

impl TryFrom<&TestRunDrasiLibInstanceConfig> for TestRunDrasiLibInstanceId {
    type Error = ParseTestRunDrasiLibInstanceIdError;

    fn try_from(value: &TestRunDrasiLibInstanceConfig) -> Result<Self, Self::Error> {
        TestRunId::try_from(value)
            .map(|test_run_id| {
                TestRunDrasiLibInstanceId::new(&test_run_id, &value.test_drasi_lib_instance_id)
            })
            .map_err(|e| ParseTestRunDrasiLibInstanceIdError::InvalidValues(e.to_string()))
    }
}

impl fmt::Display for TestRunDrasiLibInstanceConfig {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "TestRunDrasiLibInstanceConfig: Repo: test_repo_id: {:?}, test_id: {:?}, test_run_id: {:?}, test_drasi_lib_instance_id: {:?}",
            self.test_repo_id, self.test_id, self.test_run_id, self.test_drasi_lib_instance_id
        )
    }
}

/// Combined test and runtime configuration for a drasi-lib instance.
#[derive(Clone, Debug)]
pub struct TestRunDrasiLibInstanceDefinition {
    pub id: TestRunDrasiLibInstanceId,
    pub start_immediately: bool,
    pub test_drasi_lib_instance_definition: TestDrasiLibInstanceDefinition,
    pub test_run_overrides: Option<TestRunDrasiLibInstanceOverrides>,
}

impl TestRunDrasiLibInstanceDefinition {
    /// Create a test run drasi-lib instance definition.
    pub fn new(
        config: TestRunDrasiLibInstanceConfig,
        test_drasi_lib_instance_definition: TestDrasiLibInstanceDefinition,
    ) -> anyhow::Result<Self> {
        let id = TestRunDrasiLibInstanceId::try_from(&config)?;
        Ok(Self {
            id,
            start_immediately: config.start_immediately,
            test_drasi_lib_instance_definition,
            test_run_overrides: config.test_run_overrides,
        })
    }

    /// Get the effective configuration with overrides applied.
    pub fn effective_config(&self) -> TestDrasiLibInstanceConfig {
        let mut config = self.test_drasi_lib_instance_definition.config.clone();
        if let Some(overrides) = &self.test_run_overrides {
            if let Some(log_level) = &overrides.log_level {
                config.log_level = Some(log_level.clone());
            }
        }
        config
    }
}

/// State of a test run drasi-lib instance.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub enum TestRunDrasiLibInstanceState {
    Uninitialized,
    Running,
    Stopping,
    Stopped,
    Error(String),
}

impl fmt::Display for TestRunDrasiLibInstanceState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Uninitialized => write!(f, "Uninitialized"),
            Self::Running => write!(f, "Running"),
            Self::Stopping => write!(f, "Stopping"),
            Self::Stopped => write!(f, "Stopped"),
            Self::Error(message) => write!(f, "Error: {message}"),
        }
    }
}

/// Capacity of each application source's input channel and each application
/// reaction's output channel.
const APPLICATION_CAPACITY: usize = 1000;

/// How long a stop waits for the instance's component logging to drain.
const LOGGING_SHUTDOWN: std::time::Duration = std::time::Duration::from_secs(5);

type SourceHandles = Arc<SyncMutex<HashMap<String, ApplicationSourceHandle>>>;
type ReactionReceivers = Arc<SyncMutex<HashMap<String, mpsc::Receiver<InputEnvelope>>>>;

/// Test run drasi-lib instance component.
///
/// The instance is configured by its graph definition. The test host supplies
/// the definition's `application` sources and reactions: source dispatchers
/// send changes to an application source, and reaction handlers read an
/// application reaction's output, each by the component's name.
#[derive(Debug)]
pub struct TestRunDrasiLibInstance {
    pub definition: TestRunDrasiLibInstanceDefinition,
    #[debug(skip)]
    pub core: Arc<RwLock<Option<Arc<DrasiLib>>>>,
    #[debug(skip)]
    source_handles: SourceHandles,
    #[debug(skip)]
    reaction_receivers: ReactionReceivers,
    #[debug(skip)]
    logging: SyncMutex<Option<ComponentLogRuntime>>,
    pub state: Arc<RwLock<TestRunDrasiLibInstanceState>>,
    pub storage: TestRunDrasiLibInstanceStorage,
    pub id: TestRunDrasiLibInstanceId,
    #[debug(skip)]
    lifecycle_tx: crate::test_run_completion::LifecycleTx,
    #[debug(skip)]
    lifecycle: Mutex<()>,
}

impl TestRunDrasiLibInstance {
    /// Construct an unstarted owner. Register it before awaiting `start`.
    pub fn new(
        definition: TestRunDrasiLibInstanceDefinition,
        storage: TestRunDrasiLibInstanceStorage,
        lifecycle_tx: crate::test_run_completion::LifecycleTx,
    ) -> Self {
        Self {
            id: definition.id.clone(),
            definition,
            core: Arc::new(RwLock::new(None)),
            source_handles: Arc::default(),
            reaction_receivers: Arc::default(),
            logging: SyncMutex::new(None),
            state: Arc::new(RwLock::new(TestRunDrasiLibInstanceState::Uninitialized)),
            storage,
            lifecycle_tx,
            lifecycle: Mutex::new(()),
        }
    }

    /// Build this drasi-lib instance from its graph definition and start it.
    pub async fn start(&self) -> anyhow::Result<()> {
        let _lifecycle = self.lifecycle.lock().await;
        let current = self.state.read().await.clone();
        if matches!(current, TestRunDrasiLibInstanceState::Running) {
            return Ok(());
        }
        anyhow::ensure!(
            self.core.read().await.is_none(),
            "the previous drasi-lib instance must be stopped before restarting"
        );

        let config = self.definition.effective_config();
        let configured = async {
            let definition: GraphDefinition = serde_json::from_value(config.definition.clone())
                .context("invalid drasi-lib instance graph definition")?;
            // The host process has its own logger, so the instance's component
            // logging is composed here rather than installed process-wide.
            let logging = match &config.log_level {
                Some(level) => ComponentLogRuntime::new(LogPolicy::new(level)?)?,
                None => drasi_lib::init_component_logging()?,
            };
            *self.logging.lock().unwrap_or_else(PoisonError::into_inner) = Some(logging.clone());
            let core = Arc::new(
                self.builder(definition)?
                    .with_component_logging(logging)
                    .build()
                    .await?,
            );
            *self.core.write().await = Some(core.clone());
            self.storage
                .write_instance_config(&serde_json::to_value(&config)?)
                .await?;
            core.start().await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        if let Err(error) = configured {
            *self.state.write().await = TestRunDrasiLibInstanceState::Error(format!("{error:#}"));
            if self.core.read().await.is_none() {
                let logging = self
                    .logging
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .take();
                if let Some(logging) = logging {
                    if let Err(cleanup) = logging.shutdown(LOGGING_SHUTDOWN).await {
                        log::warn!(
                            "drasi-lib instance {} logging cleanup failed: {cleanup}",
                            self.id
                        );
                    }
                }
            }
            return Err(error);
        }
        *self.state.write().await = TestRunDrasiLibInstanceState::Running;
        self.lifecycle_tx
            .drasi_lib_instance_started(self.id.clone());
        Ok(())
    }

    /// A builder seeded from `definition`, with the query plugin's kinds and a
    /// constructor for each application source and reaction.
    fn builder(&self, definition: GraphDefinition) -> anyhow::Result<drasi_lib::DrasiLibBuilder> {
        let capacity = NonZeroUsize::new(APPLICATION_CAPACITY).context("application capacity")?;
        let mut builder = DrasiLib::builder().with_id(self.id.to_string());
        for section in RoleSection::ALL {
            for (name, entry) in definition.section(section) {
                if !is_application_kind(&entry.kind) {
                    continue;
                }
                builder = match section {
                    RoleSection::Sources => {
                        let (handles, key) = (self.source_handles.clone(), name.clone());
                        builder.with_application_component(name, move |context: ApplicationContext| {
                            let (source, handle) = ApplicationSource::channel_for(&context, capacity)?;
                            handles
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .insert(key.clone(), handle);
                            Ok(ConstructedComponent::source(Box::new(source)))
                        })
                    }
                    RoleSection::Reactions => {
                        let (receivers, key) = (self.reaction_receivers.clone(), name.clone());
                        builder.with_application_component(name, move |context: ApplicationContext| {
                            let (reaction, receiver) =
                                ApplicationReaction::channel_for(&context, capacity)?;
                            receivers
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .insert(key.clone(), receiver);
                            Ok(ConstructedComponent::reaction(Box::new(reaction)))
                        })
                    }
                    _ => anyhow::bail!(
                        "Unsupported application component '{name}' in {}: the test host supplies application sources and reactions only",
                        section.key()
                    ),
                };
            }
        }
        let mut plugins = PluginRegistry::new();
        plugins.register_plugin(PluginLibrary::from_definition(
            drasi_continuous_model_query::plugin()?,
        )?)?;
        let resources = HostManagementResources::new(
            &plugins,
            drasi_continuous_model_query::default_middleware_registry(),
        )?;
        Ok(builder
            .with_component_factories(plugins.factory_registry()?)
            .with_management_resources(Arc::new(resources))
            .with_definition(definition))
    }

    /// Stop this drasi-lib instance.
    pub async fn stop(&self) -> anyhow::Result<()> {
        let _lifecycle = self.lifecycle.lock().await;
        let mut instance = self.core.write().await;
        if let Some(core) = instance.as_ref() {
            *self.state.write().await = TestRunDrasiLibInstanceState::Stopping;
            if let Err(error) = core.shutdown().await {
                *self.state.write().await =
                    TestRunDrasiLibInstanceState::Error(format!("{error:#}"));
                return Err(error.into());
            }
        }
        *instance = None;
        let logging = self
            .logging
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(logging) = logging {
            logging.shutdown(LOGGING_SHUTDOWN).await?;
        }
        self.source_handles
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        self.reaction_receivers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        *self.state.write().await = TestRunDrasiLibInstanceState::Stopped;
        self.lifecycle_tx
            .drasi_lib_instance_stopped(self.id.clone());
        Ok(())
    }

    /// Get current drasi-lib instance state.
    pub async fn get_state(&self) -> TestRunDrasiLibInstanceState {
        self.state.read().await.clone()
    }

    /// Get the underlying DrasiLib instance.
    pub async fn get_drasi_lib(&self) -> Option<Arc<DrasiLib>> {
        self.core.read().await.clone()
    }

    pub async fn get_runtime_info(&self) -> anyhow::Result<DrasiLibRuntimeInfo> {
        let core = self
            .get_drasi_lib()
            .await
            .context("drasi-lib instance is not running")?;
        Ok(DrasiLibRuntimeInfo {
            instance_id: self.id.to_string(),
            execution_mode: "computationGraph".to_string(),
            running: core.is_running().await,
        })
    }

    /// The input handle of the application source named `name`.
    pub async fn get_source_handle(&self, name: &str) -> anyhow::Result<ApplicationSourceHandle> {
        self.source_handles
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(name)
            .cloned()
            .ok_or_else(|| {
                anyhow::anyhow!("drasi-lib instance application source not found: {name}")
            })
    }

    /// Transfer the output of the application reaction named `name` to its one
    /// consumer.
    pub async fn take_reaction_receiver(
        &self,
        name: &str,
    ) -> anyhow::Result<mpsc::Receiver<InputEnvelope>> {
        let _lifecycle = self.lifecycle.lock().await;
        self.reaction_receivers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name)
            .ok_or_else(|| {
                anyhow::anyhow!("reaction receiver '{name}' is unavailable or already taken")
            })
    }
}
