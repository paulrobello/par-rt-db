//! The single server integration-test binary (ARC-010).
//!
//! Every file under `server/tests/` is a module of this one binary rather than
//! its own test target. 55 separate targets meant 55 links of the whole server
//! crate on every `cargo test`, 55 processes each opening its own Postgres pool
//! against the shared dev database — the source of the `oauth_test`
//! PoolTimedOut flake — and 55 clippy passes in the pre-commit hook.
//!
//! Adding a test file means adding one `mod` line here. `common` holds the
//! shared fixtures; submodules reach it as `crate::common::…`.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod common;

mod admin_test;
mod adv_r3_data;
mod adv_r3_multi;
mod adv_r3_oauth;
mod adv_r3_router;
mod adv_r3_schema;
mod adv_r3_scope;
mod adv_r3_storage;
mod adv_r3_token_scope;
mod adv_r3_webhook;
mod adv_r3_ws;
mod adv_r4_imp050;
mod adv_r4_quota_mi;
mod adv_r4_storage;
mod adv_r4_webhook;
mod adv_r4_ws;
mod adv_r5_audit;
mod adv_r5_auth;
mod adv_r5_followups;
mod adv_r5_lifecycle;
mod adv_r5_limits;
mod adv_r5_schema;
mod adv_r5_storage;
mod adv_r5_webhook;
mod adv_r6_controlflow;
mod adv_r6_lows;
mod adv_r6_readscope;
mod adv_r6_revocation;
mod adv_r8_auth;
mod adv_r8_migrate;
mod adv_r8_storage;
mod aggregate_having_test;
mod anonymous_auth_test;
mod app_state_test;
mod audit_test;
mod auth_test;
mod auto_increment_test;
mod bearer_oauth_test;
mod bulk_test;
mod cascade_test;
mod change_feed_scope_test;
mod change_feed_test;
mod compression_test;
mod computed_test;
mod config_convergence_test;
mod dashboard_test;
mod db_cleanup_test;
mod deadline_test;
mod defaults_test;
mod error_envelope_test;
mod expect_no_match_test;
mod field_constraints_test;
mod field_guard_test;
mod golden_vector_test;
mod healthz_test;
mod host_auth_test;
mod hot_config_test;
mod http_api_test;
mod idle_reclaim_test;
mod image_transform_test;
mod insert_many_test;
mod insert_only_test;
mod insert_values_token_test;
mod json_schema_test;
mod listener_recovery_test;
mod lookup_test;
mod merge_test;
mod migration_test;
mod multi_instance_stage4_test;
mod multi_instance_subs_test;
mod mutation_dedup_test;
mod notify_test;
mod nul_input_test;
mod oauth_ms_apple_test;
mod oauth_test;
mod openapi_drift;
mod owner_scoped_tokens_test;
mod per_row_auth_test;
mod pool_bound_test;
mod presence_test;
mod presence_xreplica_test;
mod proptest_parity;
mod purge_test;
mod query_combinations;
mod query_introspect_test;
mod query_test;
mod quota_test;
mod rate_limit_test;
mod read_only_test;
mod relative_filter_test;
mod schedule_principal_test;
mod schedule_scope_test;
mod schedule_step_test;
mod scheduled_test;
mod scheduler_lifecycle_test;
mod schema_collision_test;
mod schema_evolution_test;
mod schema_history_test;
mod schema_scope_test;
mod schema_validators_test;
mod search_test;
mod semantics_corpus_test;
mod sessions_test;
mod share_grants_test;
mod shutdown_drain_test;
mod snapshot_stream_test;
mod storage_signed_url_test;
mod storage_test;
mod sub_invalidation_test;
mod subs_test;
mod tombstone_visibility_test;
mod ttl_test;
mod txn_test;
mod unauthenticated_routes_test;
mod updated_at_test;
mod vector_test;
mod verified_email_access_test;
mod webhook_test;
mod wire_corpus;
mod workflows_test;
mod ws_feed_test;
mod ws_test;
