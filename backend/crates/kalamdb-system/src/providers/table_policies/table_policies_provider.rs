use std::{
    collections::HashSet,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use dashmap::DashMap;
use kalamdb_commons::{
    models::rows::SystemTableRow, KSerializable, PolicyId, SystemTable, TableId, TablePolicy,
};
use kalamdb_store::{entity_store::EntityStore, IndexedEntityStore, StorageBackend};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use super::{CompiledTablePolicies, TablePolicyRecord};
use crate::{
    error::{SystemError, SystemResultExt},
    providers::keyed_provider::KeyedTableProvider,
    system_row_mapper::{model_to_system_row, system_row_to_model},
};

pub type TablePoliciesStore = IndexedEntityStore<PolicyId, SystemTableRow>;
type PolicyGenerationsStore = IndexedEntityStore<TableId, PolicyGenerationRecord>;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PolicyGenerationRecord {
    generation: u64,
}

impl KSerializable for PolicyGenerationRecord {}

#[derive(Clone)]
pub struct TablePoliciesTableProvider {
    sql: KeyedTableProvider<PolicyId, SystemTableRow>,
    generations: PolicyGenerationsStore,
    /// Per-table generation + compiled bundle (same key, one map).
    runtime: Arc<DashMap<TableId, TablePolicyRuntime>>,
    reverse_dependencies: Arc<DashMap<TableId, HashSet<PolicyId>>>,
    mutation_lock: Arc<RwLock<()>>,
    replay_generation: Arc<AtomicU64>,
}

#[derive(Clone)]
struct TablePolicyRuntime {
    generation: Arc<AtomicU64>,
    compiled: Option<Arc<CompiledTablePolicies>>,
}

impl TablePoliciesTableProvider {
    pub fn new(backend: Arc<dyn StorageBackend>) -> Self {
        let store = IndexedEntityStore::new(
            backend.clone(),
            SystemTable::TablePolicies
                .column_family_name()
                .expect("TablePolicies is a table, not a view"),
            Vec::new(),
        );
        let sql = KeyedTableProvider::from_stored_rows(
            store,
            TablePolicyRecord::definition(),
            SystemTable::TablePolicies.table_id(),
            SystemTable::TablePolicies.table_name(),
            "policy_id",
            parse_policy_id,
        );
        let generations =
            IndexedEntityStore::new(backend, "system_table_policy_generations", Vec::new());
        let provider = Self {
            sql,
            generations,
            runtime: Arc::new(DashMap::new()),
            reverse_dependencies: Arc::new(DashMap::new()),
            mutation_lock: Arc::new(RwLock::new(())),
            replay_generation: Arc::default(),
        };
        provider.rebuild_reverse_dependencies();
        provider
    }

    pub async fn create_policy(&self, mut policy: TablePolicy) -> Result<TablePolicy, SystemError> {
        let _guard = self.mutation_lock.write();
        if self.get_policy_sync(&policy.policy_id)?.is_some() {
            return Err(SystemError::AlreadyExists(policy.policy_id.to_string()));
        }
        self.ensure_acyclic(&policy)?;
        policy.policy_generation = self.bump_generation(&policy.table_id)?;
        self.write_policy(&policy)?;
        self.register_dependencies(&policy);
        Ok(policy)
    }

    pub async fn ensure_policy(&self, mut policy: TablePolicy) -> Result<TablePolicy, SystemError> {
        let _guard = self.mutation_lock.write();
        if let Some(existing) = self.get_policy_sync(&policy.policy_id)? {
            return Ok(existing);
        }
        self.ensure_acyclic(&policy)?;
        policy.policy_generation = self.bump_generation(&policy.table_id)?;
        self.write_policy(&policy)?;
        self.register_dependencies(&policy);
        Ok(policy)
    }

    pub async fn replace_policy(
        &self,
        mut policy: TablePolicy,
    ) -> Result<TablePolicy, SystemError> {
        let _guard = self.mutation_lock.write();
        let previous = self
            .get_policy_sync(&policy.policy_id)?
            .ok_or_else(|| SystemError::NotFound(policy.policy_id.to_string()))?;
        self.ensure_acyclic(&policy)?;
        policy.policy_generation = self.bump_generation(&policy.table_id)?;
        self.write_policy(&policy)?;
        self.unregister_dependencies(&previous);
        self.register_dependencies(&policy);
        Ok(policy)
    }

    pub async fn rename_policy(
        &self,
        policy_id: &PolicyId,
        new_name: &str,
    ) -> Result<TablePolicy, SystemError> {
        let _guard = self.mutation_lock.write();
        let previous = self
            .get_policy_sync(policy_id)?
            .ok_or_else(|| SystemError::NotFound(policy_id.to_string()))?;
        let new_id = PolicyId::new(previous.table_id.clone(), new_name)
            .map_err(SystemError::InvalidOperation)?;
        if self.get_policy_sync(&new_id)?.is_some() {
            return Err(SystemError::AlreadyExists(new_id.to_string()));
        }

        let mut renamed = previous.clone();
        renamed.policy_id = new_id;
        renamed.policy_name = new_name.to_string();
        renamed.policy_generation = self.bump_generation(&renamed.table_id)?;
        self.write_policy(&renamed)?;
        if let Err(error) = self.sql.store().delete(policy_id) {
            let _ = self.sql.store().delete(&renamed.policy_id);
            return Err(SystemError::Storage(format!("rename table policy: {error}")));
        }
        self.unregister_dependencies(&previous);
        self.register_dependencies(&renamed);
        Ok(renamed)
    }

    pub async fn get_policy(
        &self,
        policy_id: &PolicyId,
    ) -> Result<Option<TablePolicy>, SystemError> {
        self.get_policy_sync(policy_id)
    }

    pub fn list_for_table(&self, table_id: &TableId) -> Result<Vec<TablePolicy>, SystemError> {
        let mut policies = self
            .list_all()?
            .into_iter()
            .filter(|policy| &policy.table_id == table_id)
            .collect::<Vec<_>>();
        policies.sort_by(|left, right| left.policy_name.cmp(&right.policy_name));
        Ok(policies)
    }

    pub fn compiled_for_table(
        &self,
        table_id: &TableId,
        schema_generation: u64,
    ) -> Result<Arc<CompiledTablePolicies>, SystemError> {
        // A first USER policy changes the default from allow to deny. Never
        // cache the previous empty list under the newly published generation.
        let _guard = self.mutation_lock.read();
        let atomic = self.generation_atomic_locked(table_id)?;
        let policy_generation = atomic.load(Ordering::Acquire);
        if let Some(runtime) = self.runtime.get(table_id) {
            if let Some(compiled) = runtime.compiled.as_ref() {
                if compiled.policy_generation == policy_generation
                    && compiled.schema_generation == schema_generation
                {
                    return Ok(Arc::clone(compiled));
                }
            }
        }

        let policies = self.list_for_table(table_id)?.into();
        let compiled = Arc::new(CompiledTablePolicies {
            table_id: table_id.clone(),
            policy_generation,
            schema_generation,
            policies,
        });
        self.runtime.insert(
            table_id.clone(),
            TablePolicyRuntime {
                generation: atomic,
                compiled: Some(Arc::clone(&compiled)),
            },
        );
        Ok(compiled)
    }

    pub async fn delete_policy(
        &self,
        policy_id: &PolicyId,
        if_exists: bool,
    ) -> Result<(), SystemError> {
        let _guard = self.mutation_lock.write();
        let Some(policy) = self.get_policy_sync(policy_id)? else {
            return if if_exists {
                Ok(())
            } else {
                Err(SystemError::NotFound(policy_id.to_string()))
            };
        };
        self.bump_generation(&policy.table_id)?;
        self.unregister_dependencies(&policy);
        self.sql.store().delete(policy_id).into_system_error("delete table policy")
    }

    pub async fn delete_for_table(&self, table_id: &TableId) -> Result<usize, SystemError> {
        let _guard = self.mutation_lock.write();
        let policies = self.list_for_table(table_id)?;
        if policies.is_empty() {
            return Ok(0);
        }
        self.bump_generation(table_id)?;
        for policy in &policies {
            self.unregister_dependencies(policy);
        }
        let keys = policies.iter().map(|policy| policy.policy_id.clone()).collect::<Vec<_>>();
        self.sql
            .store()
            .delete_batch(&keys)
            .into_system_error("delete table policies")?;
        Ok(keys.len())
    }

    /// A routine may read arbitrary tables. Serialize its snapshot with policy DDL.
    pub fn replay_generation(&self) -> u64 {
        let _guard = self.mutation_lock.read();
        self.replay_generation.load(Ordering::Acquire)
    }

    pub fn policy_generation(&self, table_id: &TableId) -> Result<u64, SystemError> {
        let _guard = self.mutation_lock.read();
        Ok(self.generation_atomic_locked(table_id)?.load(Ordering::Acquire))
    }

    pub fn policy_generation_atomic(
        &self,
        table_id: &TableId,
    ) -> Result<Arc<AtomicU64>, SystemError> {
        let _guard = self.mutation_lock.read();
        self.generation_atomic_locked(table_id)
    }

    fn generation_atomic_locked(&self, table_id: &TableId) -> Result<Arc<AtomicU64>, SystemError> {
        if let Some(runtime) = self.runtime.get(table_id) {
            return Ok(Arc::clone(&runtime.generation));
        }
        let generation = self
            .generations
            .get(table_id)
            .into_system_error("read table policy generation")?
            .map_or(0, |record| record.generation);
        // Concurrent first readers share the catalog read lock. Publish exactly
        // one handle so every live guard observes all subsequent DDL bumps.
        let runtime = self.runtime.entry(table_id.clone()).or_insert_with(|| TablePolicyRuntime {
            generation: Arc::new(AtomicU64::new(generation)),
            compiled: None,
        });
        Ok(Arc::clone(&runtime.generation))
    }

    /// A newly bound provider must protect existing membership dependencies
    /// even before the first policy lookup has rebuilt its local scopes.
    pub fn is_membership_relation(&self, table: &TableId) -> bool {
        let _guard = self.mutation_lock.read();
        self.reverse_dependencies.contains_key(table)
    }

    pub fn dependent_policies(
        &self,
        relation_table: &TableId,
    ) -> Result<Vec<PolicyId>, SystemError> {
        let mut policies = self
            .reverse_dependencies
            .get(relation_table)
            .map(|entry| entry.iter().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        policies.sort_by(|left, right| left.as_str().cmp(right.as_str()));
        Ok(policies)
    }

    fn bump_generation(&self, table_id: &TableId) -> Result<u64, SystemError> {
        let atomic = self.generation_atomic_locked(table_id)?;
        let generation = atomic.load(Ordering::Acquire).saturating_add(1);
        self.generations
            .insert(table_id, &PolicyGenerationRecord { generation })
            .into_system_error("write table policy generation")?;
        self.replay_generation.fetch_add(1, Ordering::Release);
        atomic.store(generation, Ordering::Release);
        self.runtime.insert(
            table_id.clone(),
            TablePolicyRuntime {
                generation: atomic,
                compiled: None,
            },
        );
        Ok(generation)
    }

    fn write_policy(&self, policy: &TablePolicy) -> Result<(), SystemError> {
        let record = TablePolicyRecord::from(policy.clone());
        let row = model_to_system_row(&record, &TablePolicyRecord::definition())?;
        self.sql
            .store()
            .insert(&policy.policy_id, &row)
            .into_system_error("write table policy")
    }

    fn get_policy_sync(&self, policy_id: &PolicyId) -> Result<Option<TablePolicy>, SystemError> {
        self.sql
            .store()
            .get(policy_id)
            .into_system_error("read table policy")?
            .map(|row| {
                system_row_to_model::<TablePolicyRecord>(&row, &TablePolicyRecord::definition())
                    .map(TablePolicy::from)
            })
            .transpose()
    }

    fn list_all(&self) -> Result<Vec<TablePolicy>, SystemError> {
        self.sql
            .store()
            .scan_all_typed(None, None, None)
            .into_system_error("list table policies")?
            .into_iter()
            .map(|(_, row)| {
                system_row_to_model::<TablePolicyRecord>(&row, &TablePolicyRecord::definition())
                    .map(TablePolicy::from)
            })
            .collect()
    }

    fn register_dependencies(&self, policy: &TablePolicy) {
        for dependency in policy_dependencies(policy) {
            self.reverse_dependencies
                .entry(dependency)
                .or_default()
                .insert(policy.policy_id.clone());
        }
    }

    fn unregister_dependencies(&self, policy: &TablePolicy) {
        for dependency in policy_dependencies(policy) {
            if let Some(mut policies) = self.reverse_dependencies.get_mut(&dependency) {
                policies.remove(&policy.policy_id);
                if policies.is_empty() {
                    drop(policies);
                    self.reverse_dependencies.remove(&dependency);
                }
            }
        }
    }

    fn rebuild_reverse_dependencies(&self) {
        match self.list_all() {
            Ok(policies) => {
                for policy in &policies {
                    self.register_dependencies(policy);
                }
            },
            Err(error) => log::error!("failed rebuilding policy dependency registry: {error}"),
        }
    }

    fn ensure_acyclic(&self, candidate: &TablePolicy) -> Result<(), SystemError> {
        let policies = self
            .list_all()?
            .into_iter()
            .filter(|policy| policy.policy_id != candidate.policy_id)
            .chain(std::iter::once(candidate.clone()))
            .collect::<Vec<_>>();
        // A roster policy may name its own table. That lookup reads membership
        // rows without re-entering the policy, so it is not a cycle. A path
        // through another table that returns here still is.
        let mut pending = policy_dependencies(candidate)
            .into_iter()
            .filter(|table_id| table_id != &candidate.table_id)
            .collect::<Vec<_>>();
        let mut visited = HashSet::new();

        while let Some(table_id) = pending.pop() {
            if table_id == candidate.table_id {
                return Err(SystemError::InvalidOperation(format!(
                    "policy dependency cycle detected for {}",
                    candidate.table_id
                )));
            }
            if !visited.insert(table_id.clone()) {
                continue;
            }
            pending.extend(
                policies
                    .iter()
                    .filter(|policy| policy.table_id == table_id)
                    .flat_map(policy_dependencies),
            );
        }
        Ok(())
    }
}

fn parse_policy_id(value: &str) -> Option<PolicyId> {
    value
        .rsplit_once(':')
        .and_then(|(table_id, policy_name)| PolicyId::from_parts(table_id, policy_name).ok())
}

fn policy_dependencies(policy: &TablePolicy) -> Vec<TableId> {
    policy
        .using_program
        .iter()
        .chain(policy.check_program.iter())
        .filter_map(|program| program.relation().map(|relation| &relation.dependencies))
        .flatten()
        .cloned()
        .collect()
}

impl std::fmt::Debug for TablePoliciesTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TablePoliciesTableProvider").finish()
    }
}

crate::impl_keyed_table_provider!(TablePoliciesTableProvider);
