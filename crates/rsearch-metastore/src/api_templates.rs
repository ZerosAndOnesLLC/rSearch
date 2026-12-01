//! Index templates and template-aware index creation.

use std::collections::BTreeMap;

use crate::error::MetastoreResult;
use crate::metastore::{Metastore, unexpected};
use crate::state::apply_template::{TemplateKind, template_set};
use crate::state::command::{Command, Reply};
use crate::templates::{ComponentTemplate, IndexTemplate, LegacyTemplate, TemplateSet};
use crate::types::{AliasProps, StreamMode, StreamRecord};

impl Metastore {
    /// Every stored template.
    pub async fn templates(&self) -> MetastoreResult<TemplateSet> {
        self.read(template_set).await
    }

    /// A counter that moves whenever this node applies a template change.
    /// Cache [`Metastore::templates`] keyed by it: read the generation
    /// first, then the templates.
    pub fn template_generation(&self) -> u64 {
        self.inner.node.store.template_generation()
    }

    /// Store a composable template (`create`: fail if it exists).
    pub async fn put_index_template(&self, name: &str, template: IndexTemplate, create: bool) -> MetastoreResult<()> {
        self.put_template(Command::PutIndexTemplate {
            name: name.to_string(),
            template,
            create,
        })
        .await
    }

    /// Store a component template (`create`: fail if it exists).
    pub async fn put_component_template(
        &self,
        name: &str,
        template: ComponentTemplate,
        create: bool,
    ) -> MetastoreResult<()> {
        self.put_template(Command::PutComponentTemplate {
            name: name.to_string(),
            template,
            create,
        })
        .await
    }

    /// Store a legacy template (`create`: fail if it exists).
    pub async fn put_legacy_template(&self, name: &str, template: LegacyTemplate, create: bool) -> MetastoreResult<()> {
        self.put_template(Command::PutLegacyTemplate {
            name: name.to_string(),
            template,
            create,
        })
        .await
    }

    async fn put_template(&self, cmd: Command) -> MetastoreResult<()> {
        match self.propose(cmd).await? {
            Reply::Unit => Ok(()),
            other => Err(unexpected(other)),
        }
    }

    /// Delete the composable templates matching `pattern` (name or glob).
    pub async fn delete_index_templates(&self, pattern: &str) -> MetastoreResult<Vec<String>> {
        self.delete_templates(TemplateKind::Index, pattern).await
    }

    /// Delete the component templates matching `pattern`; refused while
    /// a composable template uses one.
    pub async fn delete_component_templates(&self, pattern: &str) -> MetastoreResult<Vec<String>> {
        self.delete_templates(TemplateKind::Component, pattern).await
    }

    /// Delete the legacy templates matching `pattern`.
    pub async fn delete_legacy_templates(&self, pattern: &str) -> MetastoreResult<Vec<String>> {
        self.delete_templates(TemplateKind::Legacy, pattern).await
    }

    async fn delete_templates(&self, kind: TemplateKind, pattern: &str) -> MetastoreResult<Vec<String>> {
        match self
            .propose(Command::DeleteTemplates {
                kind,
                pattern: pattern.to_string(),
            })
            .await?
        {
            Reply::Names(names) => Ok(names),
            other => Err(unexpected(other)),
        }
    }

    /// Create an index with its mode, canonical mapping and aliases in one
    /// step (templates already composed in by the caller). Returns the
    /// stream and whether it was created (false: it already existed and
    /// was left unchanged).
    pub async fn create_index(
        &self,
        name: &str,
        mode: StreamMode,
        mapping: Option<serde_json::Value>,
        aliases: BTreeMap<String, AliasProps>,
        settings: BTreeMap<String, serde_json::Value>,
    ) -> MetastoreResult<(StreamRecord, bool)> {
        match self
            .propose(Command::CreateIndex {
                name: name.to_string(),
                mode,
                mapping,
                aliases,
                settings,
            })
            .await?
        {
            Reply::StreamCreated(row, created) => Ok((row.into(), created)),
            other => Err(unexpected(other)),
        }
    }

    /// `POST /{alias}/_rollover`: create `new_index` (with everything
    /// `PUT /{index}` resolved) and move `alias`'s write role to it, only
    /// if `old_index` is still its write index. `Rejected` carries
    /// OpenSearch's errors (missing alias, no write index, name taken).
    #[allow(clippy::too_many_arguments)]
    pub async fn rollover_alias(
        &self,
        alias: &str,
        old_index: &str,
        new_index: &str,
        mode: StreamMode,
        mapping: Option<serde_json::Value>,
        aliases: BTreeMap<String, AliasProps>,
        settings: BTreeMap<String, serde_json::Value>,
    ) -> MetastoreResult<StreamRecord> {
        match self
            .propose(Command::RolloverAlias {
                alias: alias.to_string(),
                old_index: old_index.to_string(),
                new_index: new_index.to_string(),
                mode,
                mapping,
                aliases,
                settings,
            })
            .await?
        {
            Reply::StreamCreated(row, _) => Ok(row.into()),
            other => Err(unexpected(other)),
        }
    }
}
