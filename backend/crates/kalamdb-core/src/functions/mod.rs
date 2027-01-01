//! SQL procedure CALL runtime (Wave 3 F7–F9).

mod acl;
mod bind;
mod convert;
mod dispatcher;
mod executor;
mod host;
pub(crate) mod lifecycle;
pub mod schedule_store;
mod sql_body;

use kalamdb_rls::AuthorizationMutationGuard;

pub use acl::require_execute;

/// None while a registered membership relation is changing.
pub fn membership_replay_generation() -> Option<u64> {
    AuthorizationMutationGuard::replay_generation()
}

pub use bind::{
    bind_domain_call_arguments, bind_domain_call_arguments_typed, resolve_pinned_descriptor,
    PinnedRoutineDescriptor,
};
pub use convert::{
    bind_call_arguments, domain_value_to_routine_value, json_to_routine_value,
    routine_value_as_json, routine_value_to_domain_value,
};
pub use dispatcher::{start_trigger_dispatcher, TriggerDispatcherRuntime};
pub use executor::{
    activate_module_artifact, function_storage, rebuild_active_function_set,
    rollback_module_revision, FunctionService,
};
pub(crate) use executor::{drop_staged_publishes, flush_staged_publishes};
pub use kalamdb_functions::{
    now_ms, ActiveFunctionSet, FunctionCallOrigin, FunctionCallResult, FunctionExecutionRoot,
    FunctionRuntimeState, HttpResponseOverrides, ImplementationRef, InlineArtifact, ProcedureSlot,
    RoutineValue, StagedTopicPublish,
};
