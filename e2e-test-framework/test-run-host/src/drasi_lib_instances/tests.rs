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

use crate::drasi_lib_instances::{
    TestRunDrasiLibInstanceConfig, TestRunDrasiLibInstanceDefinition,
    TestRunDrasiLibInstanceOverrides, TestRunDrasiLibInstanceState,
};
use anyhow::{Context, Result};
use drasi_lib::{
    application::PropertyMapBuilder,
    graph::{InputEnvelope, QueryChangeCodec},
    ComponentId, ComponentName, DrasiLib,
};
use serde_json::{json, Value};
use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};
use test_data_store::test_repo_storage::models::{
    DrasiLibInstanceConfig, TestDrasiLibInstanceDefinition,
};

fn empty_instance_def(id: &str, log_level: Option<&str>) -> TestDrasiLibInstanceDefinition {
    TestDrasiLibInstanceDefinition {
        test_drasi_lib_instance_id: id.to_string(),
        name: Some(format!("instance-{id}")),
        description: None,
        config: DrasiLibInstanceConfig {
            log_level: log_level.map(|s| s.to_string()),
            definition: json!({"version": 1}),
        },
    }
}

fn run_config(test_drasi_lib_instance_id: &str) -> TestRunDrasiLibInstanceConfig {
    TestRunDrasiLibInstanceConfig {
        start_immediately: true,
        test_drasi_lib_instance_id: test_drasi_lib_instance_id.to_string(),
        test_run_overrides: None,
        test_id: Some("test".to_string()),
        test_repo_id: Some("test_repo".to_string()),
        test_run_id: Some("test_run_001".to_string()),
    }
}

/// A definition with the application source `input`, a live-only query per
/// `(name, query)` reading it, and the application reaction `observer`
/// reading every query.
pub(crate) fn query_definition(queries: &[(&str, &str)]) -> Value {
    let models = queries
        .iter()
        .map(|(name, query)| {
            (
                name.to_string(),
                json!({
                    "kind": "drasi.continuous-model/query",
                    "bootstrap": "none",
                    "inputs": ["input"],
                    "config": {"query": query},
                }),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    let names = queries.iter().map(|(name, _)| *name).collect::<Vec<_>>();
    json!({
        "version": 1,
        "sources": {"input": {"kind": "drasi.source/application"}},
        "continuousModels": models,
        "reactions": {
            "observer": {"kind": "drasi.reaction/application", "completion": "accepted", "inputs": names}
        },
    })
}

#[test]
fn run_config_start_immediately_defaults_to_true() {
    let json = r#"{
        "test_id": "test",
        "test_repo_id": "test_repo",
        "test_drasi_lib_instance_id": "instance1"
    }"#;

    let config: TestRunDrasiLibInstanceConfig = serde_json::from_str(json).unwrap();
    assert!(config.start_immediately);
}

#[test]
fn run_config_start_immediately_can_be_overridden() {
    let json = r#"{
        "test_id": "test",
        "test_repo_id": "test_repo",
        "test_drasi_lib_instance_id": "instance1",
        "start_immediately": false
    }"#;

    let config: TestRunDrasiLibInstanceConfig = serde_json::from_str(json).unwrap();
    assert!(!config.start_immediately);
}

#[test]
fn state_display_uses_human_readable_strings() {
    assert_eq!(
        TestRunDrasiLibInstanceState::Uninitialized.to_string(),
        "Uninitialized"
    );
    assert_eq!(TestRunDrasiLibInstanceState::Running.to_string(), "Running");
    assert_eq!(
        TestRunDrasiLibInstanceState::Stopping.to_string(),
        "Stopping"
    );
    assert_eq!(TestRunDrasiLibInstanceState::Stopped.to_string(), "Stopped");
    assert_eq!(
        TestRunDrasiLibInstanceState::Error("boom".to_string()).to_string(),
        "Error: boom"
    );
}

#[test]
fn effective_config_returns_definition_log_level_when_no_override() {
    let definition = TestRunDrasiLibInstanceDefinition::new(
        run_config("instance1"),
        empty_instance_def("instance1", Some("debug")),
    )
    .unwrap();

    assert_eq!(
        definition.effective_config().log_level.as_deref(),
        Some("debug")
    );
}

#[test]
fn effective_config_log_level_override_takes_precedence() {
    let mut config = run_config("instance1");
    config.test_run_overrides = Some(TestRunDrasiLibInstanceOverrides {
        log_level: Some("trace".to_string()),
    });

    let definition = TestRunDrasiLibInstanceDefinition::new(
        config,
        empty_instance_def("instance1", Some("info")),
    )
    .unwrap();

    assert_eq!(
        definition.effective_config().log_level.as_deref(),
        Some("trace")
    );
}

#[test]
fn effective_config_log_level_none_when_unset() {
    let definition = TestRunDrasiLibInstanceDefinition::new(
        run_config("instance1"),
        empty_instance_def("instance1", None),
    )
    .unwrap();

    assert!(definition.effective_config().log_level.is_none());
}

#[test]
fn removed_execution_mode_overrides_are_rejected() {
    for key in ["execution_mode", "executionMode"] {
        for value in [
            serde_json::json!("componentGraph"),
            serde_json::json!("computationGraph"),
            serde_json::json!("invalid"),
            serde_json::Value::Null,
        ] {
            let mut config = serde_json::to_value(run_config("instance1")).unwrap();
            config["test_run_overrides"] = serde_json::json!({ key: value });
            let error = serde_json::from_value::<TestRunDrasiLibInstanceConfig>(config)
                .unwrap_err()
                .to_string();
            assert!(error.contains("unknown field"), "{error}");
            assert!(error.contains(key), "{error}");
        }
    }
}

#[test]
fn runtime_overrides_serialize_without_an_engine_selector() {
    let overrides: TestRunDrasiLibInstanceOverrides =
        serde_json::from_value(serde_json::json!({ "log_level": "debug" })).unwrap();
    assert_eq!(
        serde_json::to_value(overrides).unwrap(),
        serde_json::json!({ "log_level": "debug" })
    );
}

#[test]
fn instance_config_requires_a_definition_and_refuses_component_lists() {
    let error = serde_json::from_value::<DrasiLibInstanceConfig>(json!({
        "sources": [], "queries": [], "reactions": []
    }))
    .unwrap_err()
    .to_string();
    assert!(error.contains("unknown field"), "{error}");
}

#[tokio::test]
async fn embedded_instances_report_the_single_live_runtime() {
    let (instance, _directory) = native_instance(json!({"version": 1})).unwrap();
    assert!(instance.get_runtime_info().await.is_err());
    for _ in 0..2 {
        instance.start().await.unwrap();
        let runtime = instance.get_runtime_info().await.unwrap();
        assert_eq!(runtime.execution_mode, "computationGraph");
        assert!(runtime.running);
        instance.stop().await.unwrap();
        assert!(instance.get_runtime_info().await.is_err());
    }
}

pub(crate) fn native_instance(
    definition: Value,
) -> Result<(super::TestRunDrasiLibInstance, tempfile::TempDir)> {
    let directory = tempfile::tempdir()?;
    let definition = TestRunDrasiLibInstanceDefinition::new(
        run_config("instance1"),
        serde_json::from_value(json!({
            "test_drasi_lib_instance_id": "instance1",
            "config": {"definition": definition},
        }))?,
    )?;
    let storage = test_data_store::test_run_storage::TestRunDrasiLibInstanceStorage {
        id: definition.id.clone(),
        path: directory.path().to_path_buf(),
    };
    Ok((
        super::TestRunDrasiLibInstance::new(
            definition,
            storage,
            crate::test_run_completion::LifecycleTx::disabled(),
        ),
        directory,
    ))
}

fn component_id(core: &DrasiLib, name: &str) -> Result<ComponentId> {
    Ok(core
        .component_by_name(&ComponentName::try_new(name)?)?
        .id()
        .clone())
}

async fn next_result(
    receiver: &mut tokio::sync::mpsc::Receiver<InputEnvelope>,
) -> Result<drasi_lib::channels::QueryResult> {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let input = receiver
                .recv()
                .await
                .context("application reaction closed")?;
            let result = QueryChangeCodec::to_query_result(&input.envelope)?;
            if !result.results.is_empty() {
                return Ok(result);
            }
        }
    })
    .await?
}

async fn expect_row(
    receiver: &mut tokio::sync::mpsc::Receiver<InputEnvelope>,
    query: &ComponentId,
    row: Value,
) -> Result<()> {
    let result = next_result(receiver).await?;
    assert_eq!(&result.query_id, query);
    assert!(
        matches!(
            &result.results[..],
            [drasi_lib::channels::ResultDiff::Add { data, .. }] if data == &row
        ),
        "{result:?}"
    );
    Ok(())
}

fn both_runtimes<F, Fut>(case: F) -> Result<()>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<()>>,
{
    for current_thread in [true, false] {
        let mut builder = if current_thread {
            tokio::runtime::Builder::new_current_thread()
        } else {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.worker_threads(2);
            builder
        };
        builder
            .enable_all()
            .build()?
            .block_on(async { tokio::time::timeout(Duration::from_secs(20), case()).await? })?;
    }
    Ok(())
}

async fn application_reaction_order_and_count() -> Result<()> {
    let (instance, _directory) = native_instance(query_definition(&[(
        "markers",
        "MATCH (n:TestNode) RETURN n.marker AS marker",
    )]))?;
    instance.start().await?;
    let result = async {
        let core = instance.get_drasi_lib().await.context("instance owner")?;
        let query = component_id(&core, "markers")?;
        let source = instance.get_source_handle("input").await?;
        let mut receiver = instance.take_reaction_receiver("observer").await?;
        assert!(instance.take_reaction_receiver("observer").await.is_err());
        for index in 0..3 {
            let marker = format!("ordered-node-{index}");
            source
                .send_node_insert(
                    marker.as_str(),
                    vec!["TestNode"],
                    PropertyMapBuilder::new()
                        .with_string("marker", &marker)
                        .build(),
                )
                .await?;
        }
        let mut previous = None;
        for index in 0..3 {
            let result = next_result(&mut receiver).await?;
            assert_eq!(result.query_id, query);
            assert_eq!(result.results.len(), 1);
            if let Some(previous) = previous {
                assert!(result.sequence > previous);
            }
            previous = Some(result.sequence);
            let payload = serde_json::to_string(&result.results)?;
            assert!(
                payload.contains(&format!("ordered-node-{index}")),
                "{payload}"
            );
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let cleanup = instance.stop().await;
    result?;
    cleanup
}

async fn definition_lifecycle_and_restart() -> Result<()> {
    let mut definition = query_definition(&[("names", "MATCH (n:Person) RETURN n.name AS name")]);
    definition["sources"]["input"]["autoStart"] = json!(false);
    let (instance, _directory) = native_instance(definition)?;
    assert!(instance.get_drasi_lib().await.is_none());
    assert!(instance.get_source_handle("input").await.is_err());
    for round in 0..2 {
        instance.start().await?;
        let result = async {
            let core = instance.get_drasi_lib().await.context("instance owner")?;
            let query = component_id(&core, "names")?;
            let input = instance.get_source_handle("input").await?;
            let mut receiver = instance.take_reaction_receiver("observer").await?;
            let name = format!("Buffered-{round}");
            input
                .send_node_insert(
                    "person",
                    vec!["Person"],
                    PropertyMapBuilder::new().with_string("name", &name).build(),
                )
                .await?;
            assert!(receiver.try_recv().is_err());
            core.start_source_by_name(&ComponentName::try_new("input")?)
                .await
                .context("starting source")?;
            expect_row(&mut receiver, &query, json!({ "name": name })).await
        }
        .await;
        let cleanup = instance.stop().await;
        result?;
        cleanup?;
        assert!(instance.get_drasi_lib().await.is_none());
        assert!(instance.get_source_handle("input").await.is_err());
        assert!(instance.take_reaction_receiver("observer").await.is_err());
    }
    Ok(())
}

async fn multi_query_results() -> Result<()> {
    let (instance, _directory) = native_instance(query_definition(&[
        ("first", "MATCH (n:Item) RETURN n.marker AS marker"),
        ("second", "MATCH (n:Item) RETURN n.marker AS marker"),
    ]))?;
    instance.start().await?;
    let result = async {
        let core = instance.get_drasi_lib().await.context("instance owner")?;
        let names = HashMap::from([
            (component_id(&core, "first")?, "first"),
            (component_id(&core, "second")?, "second"),
        ]);
        let input = instance.get_source_handle("input").await?;
        let mut receiver = instance.take_reaction_receiver("observer").await?;
        for index in 0..5 {
            input
                .send_node_insert(
                    index.to_string(),
                    vec!["Item"],
                    PropertyMapBuilder::new()
                        .with_integer("marker", index)
                        .build(),
                )
                .await?;
        }
        let mut rows = std::collections::BTreeMap::<&str, Vec<Value>>::new();
        let mut sequences = HashMap::<ComponentId, u64>::new();
        for _ in 0..10 {
            let result = next_result(&mut receiver).await?;
            if let Some(previous) = sequences.insert(result.query_id.clone(), result.sequence) {
                assert!(result.sequence > previous);
            }
            let [drasi_lib::channels::ResultDiff::Add { data, .. }] = &result.results[..] else {
                anyhow::bail!("unexpected result: {result:?}");
            };
            rows.entry(names[&result.query_id])
                .or_default()
                .push(data["marker"].clone());
        }
        let expected = (0..5).map(|index| json!(index)).collect::<Vec<_>>();
        assert_eq!(
            rows,
            std::collections::BTreeMap::from([("first", expected.clone()), ("second", expected)])
        );
        assert!(receiver.try_recv().is_err(), "unexpected duplicate result");
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let cleanup = instance.stop().await;
    result?;
    cleanup
}

async fn failed_start_reports_the_definition_error() -> Result<()> {
    let (instance, _directory) = native_instance(json!({
        "version": 1,
        "sources": {"input": {"kind": "drasi.source/application"}},
        "continuousModels": {"relay": {"kind": "drasi.continuous-model/application", "inputs": ["input"]}},
    }))?;
    let error = instance
        .start()
        .await
        .expect_err("an application continuous model must fail visibly");
    assert!(
        error
            .to_string()
            .contains("Unsupported application component 'relay'"),
        "{error}"
    );
    assert!(matches!(
        instance.get_state().await,
        TestRunDrasiLibInstanceState::Error(_)
    ));
    assert!(instance.get_drasi_lib().await.is_none());

    let (instance, _directory) = native_instance(json!({
        "version": 1,
        "sources": {"input": {"kind": "not-a-source"}},
    }))?;
    let error = instance
        .start()
        .await
        .expect_err("an unknown kind must fail visibly");
    assert!(format!("{error:#}").contains("not-a-source"), "{error:#}");
    assert!(instance.get_drasi_lib().await.is_none());
    instance.stop().await?;
    assert_eq!(
        instance.get_state().await,
        TestRunDrasiLibInstanceState::Stopped
    );
    Ok(())
}

/// A service whose stop waits until the test releases it.
struct StopGate {
    descriptor: drasi_lib::graph::ComponentDescriptor,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl drasi_lib::graph::Component for StopGate {
    fn descriptor(&self) -> &drasi_lib::graph::ComponentDescriptor {
        &self.descriptor
    }
    fn description(&self) -> drasi_lib::graph::ComponentDescription {
        drasi_lib::graph::ComponentDescription::undeclared()
    }
    async fn initialize(&mut self, _: &drasi_lib::graph::InitializeContext) -> Result<()> {
        Ok(())
    }
    async fn start(&mut self, _: &drasi_lib::graph::StartContext) -> Result<()> {
        Ok(())
    }
    async fn pause(&mut self, _: &drasi_lib::graph::PauseContext) -> Result<()> {
        Ok(())
    }
    async fn resume(&mut self, _: &drasi_lib::graph::ResumeContext) -> Result<()> {
        Ok(())
    }
    async fn stop(&mut self, _: &drasi_lib::graph::StopContext) -> Result<()> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
    async fn dispose(&mut self, _: &drasi_lib::graph::DisposeContext) -> Result<()> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl drasi_lib::graph::Service for StopGate {
    async fn run(&mut self) -> Result<()> {
        std::future::pending().await
    }
}

async fn cancelled_stop_retains_owner() -> Result<()> {
    let (instance, _directory) = native_instance(json!({
        "version": 1,
        "instance": {"allowExternalComponentIds": true},
    }))?;
    instance.start().await?;
    let core = instance.get_drasi_lib().await.context("instance owner")?;
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let service = core
        .add_component(drasi_lib::graph::ComponentAddition::new(
            ComponentName::try_new("stop-gate")?,
            drasi_lib::graph::ConstructedComponent::service(Box::new(StopGate {
                descriptor: drasi_lib::graph::ComponentDescriptor::try_new(
                    ComponentId::try_new("00000000-0000-4000-8000-000000000301")?,
                    vec![],
                )?,
                entered: entered.clone(),
                release: release.clone(),
            })),
        ))
        .await?;
    service.wait_started().await?;
    let mut stopping = Box::pin(instance.stop());
    tokio::select! {
        _ = entered.notified() => {},
        result = &mut stopping => anyhow::bail!("stop completed before the gate: {result:?}"),
    }
    drop(stopping);
    assert!(Arc::ptr_eq(
        &core,
        &instance
            .get_drasi_lib()
            .await
            .context("stop lost the owner")?
    ));
    assert_eq!(
        instance.get_state().await,
        TestRunDrasiLibInstanceState::Stopping
    );
    assert!(
        instance.start().await.is_err(),
        "cancelled shutdown must not report a successful restart"
    );
    release.notify_one();
    instance.stop().await?;
    assert!(instance.get_drasi_lib().await.is_none());
    assert!(!core.is_running().await);
    Ok(())
}

#[test]
fn application_reaction_preserves_result_order_and_count() -> Result<()> {
    both_runtimes(application_reaction_order_and_count)
}

#[test]
fn definition_instance_lifecycle_and_restart_rebind_application_components() -> Result<()> {
    both_runtimes(definition_lifecycle_and_restart)
}

#[test]
fn native_instance_fanout_keeps_exact_per_query_order_and_count() -> Result<()> {
    both_runtimes(multi_query_results)
}

#[test]
fn native_instance_failed_start_reports_the_definition_error() -> Result<()> {
    both_runtimes(failed_start_reports_the_definition_error)
}

#[test]
fn native_instance_cancelled_shutdown_can_be_awaited_again() -> Result<()> {
    both_runtimes(cancelled_stop_retains_owner)
}
