# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""The implementation of the mzcompose system for Docker compositions.

For an overview of what mzcompose is and why it exists, see the [user-facing
documentation][user-docs].

[user-docs]: https://github.com/MaterializeInc/materialize/blob/main/doc/developer/mzbuild.md
"""

import os
import random
import subprocess
import sys
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any, Literal, TypeVar

import psycopg

from materialize import spawn, ui
from materialize.mz_version import MzVersion
from materialize.rustc_flags import Sanitizer
from materialize.ui import UIError

T = TypeVar("T")
say = ui.speaker("C> ")


# renovate: datasource=docker depName=confluentinc/cp-kafka versioning=docker
DEFAULT_CONFLUENT_PLATFORM_VERSION = "8.4.1"

DEFAULT_MZ_VOLUMES = [
    "mzdata:/mzdata",
    "mydata:/var/lib/mysql-files",
    "tmp:/share/tmp",
    "scratch:/scratch",
]


# Parameters which disable systems that periodically/unpredictably impact performance
# We try to keep this empty, so that we benchmark Materialize as we ship it. If
# a new feature causes benchmarks to become flaky, consider that this can also
# impact customers' experience and try to find a solution other than disabling
# the feature here!
ADDITIONAL_BENCHMARKING_SYSTEM_PARAMETERS = {
    # Benchmarks measure the production configuration. For hedged blob gets
    # that is on at the production tuning, not the CI-wide coverage tuning
    # below, whose short delay would add duplicate fetches to any measured
    # get slower than it. `enabled` is set explicitly even though it is the
    # default now, because benchmarks compare against older releases whose
    # default is off.
    "persist_blob_hedged_get_enabled": "true",
    "persist_blob_hedged_get_delay": "2s",
    "persist_blob_hedged_get_budget_ratio": "0.01",
    # The unified cluster defaults off in production, so benchmarks measure the
    # two-cluster topology we ship. Correctness coverage is unaffected: the
    # rest of CI still gets "true" from get_minimal_system_parameters().
    "enable_unified_cluster": "false",
}


def sanitizer_enabled() -> bool:
    """Whether the binaries under test were built with a sanitizer.

    Sanitizer builds run several times slower and use several times as much
    memory as ordinary ones, so tests that assert on timing, or that need
    jemalloc (which sanitizer builds drop, as it clashes with the sanitizer
    runtimes), have to account for them.
    """
    return Sanitizer[os.getenv("CI_SANITIZER", "none")] != Sanitizer.none


@dataclass(frozen=True)
class Override:
    """A CI value that intentionally differs from the code default.

    Plain strings must match the code default. Use `code_default=None` for
    parameters retained only for older binaries.
    """

    value: str
    code_default: str | None


def get_minimal_system_parameters(
    version: MzVersion,
) -> dict[str, str | Override]:
    """Settings we need in order to have tests run at all, but otherwise stay
    with the defaults: not changing performance or increasing coverage."""

    config: dict[str, str | Override] = {
        # -----
        # Unsafe functions
        "unsafe_enable_unsafe_functions": Override("true", code_default="off"),
        # -----
        # Others (ordered by name)
        "allow_real_time_recency": Override("true", code_default="off"),
        "constraint_based_timestamp_selection": Override("verify", code_default=None),
        "enable_compute_peek_response_stash": "true",
        "enable_0dt_deployment_panic_after_timeout": Override(
            "true", code_default="off"
        ),
        "enable_0dt_deployment_sources": (
            "true" if version >= MzVersion.parse_mz("v0.132.0-dev") else "false"
        ),
        "enable_alter_swap": "true",
        "enable_arrangement_dictionary_compression_alpha": Override(
            "false", code_default="on"
        ),
        "enable_case_literal_transform": "true",
        "enable_cast_elimination": "true",
        "enable_coalesce_case_transform": "true",
        "enable_columnation_lgalloc": Override("false", code_default="on"),
        "enable_compute_correction_v2": "true",
        "enable_compute_logical_backpressure": Override("true", code_default="off"),
        "enable_connection_validation_syntax": "true",
        "enable_create_table_from_source": "true",
        "enable_eager_delta_joins": Override("true", code_default="off"),
        "enable_envelope_debezium_in_subscribe": Override("true", code_default="off"),
        "enable_exclude_constraints_option": "true",
        "enable_expressions_in_limit_syntax": "true",
        "enable_fixed_correlated_cte_lowering": "true",
        "enable_frontend_transaction_completion": "true",
        "enable_introspection_subscribes": "true",
        "enable_lgalloc": Override("false", code_default="on"),
        "enable_load_generator_counter": Override("true", code_default="off"),
        "enable_logical_compaction_window": Override("true", code_default="off"),
        "enable_postgres_sink": Override("true", code_default="off"),
        "enable_postgres_source_failover": Override("true", code_default="off"),
        "enable_mcp_unified": Override("true", code_default="off"),
        "enable_metric_sink": "true",
        "enable_multi_worker_storage_persist_sink": "true",
        "enable_rbac_checks": "true",
        "enable_reduce_mfp_fusion": "true",
        "enable_refresh_every_mvs": Override("true", code_default="off"),
        "enable_replacement_materialized_views": "true",
        "enable_cluster_schedule_refresh": Override("true", code_default="off"),
        # Pinned explicitly so runs against older versions (which predate the
        # flag or defaulted it off) behave like current ones, where it defaults
        # on.
        "enable_background_alter_cluster": (
            "true" if version >= MzVersion.parse_mz("v26.29.0-dev") else "false"
        ),
        "enable_cluster_reconfiguration_lag_gate": (
            "true" if version >= MzVersion.parse_mz("v26.44.0-dev") else "false"
        ),
        "enable_s3_tables_region_check": "false",
        "enable_statement_lifecycle_logging": "true",
        "enable_try_cast": "true",
        # Introspection goldens depend on the replica topology, so tests need
        # one consistent value rather than a varying one.
        "enable_unified_cluster": (
            Override("true", code_default="off")
            if version >= MzVersion.parse_mz("v26.43.0-dev")
            else "false"
        ),
        "enable_compute_error_distinct": "true",
        "enable_union_cancellation_after_relation_cse": "true",
        "enable_variadic_left_join_lowering": "true",
        "enable_worker_core_affinity": Override("true", code_default="off"),
        "grpc_client_http2_keep_alive_timeout": Override("5s", code_default="1 min"),
        "ore_overflowing_behavior": Override("panic", code_default="soft_panic"),
        "unsafe_enable_table_keys": Override("true", code_default="off"),
        # Keep the 0dt stability soak out of the critical path for tests. The
        # production default is much higher. Dedicated workflows override this.
        "with_0dt_caught_up_check_stability_period": Override(
            "0s", code_default="10 min"
        ),
        "with_0dt_deployment_max_wait": Override(
            "18000s" if sanitizer_enabled() else "1800s", code_default="365 d"
        ),
        # End of list (ordered by name)
    }

    if version >= MzVersion.parse_mz("v26.40.0-dev"):
        # Exercise the row-limit check without constraining normal test queries.
        config["compute_peek_row_iteration_limit"] = Override(
            "1000000000", code_default="1000"
        )
        config["enable_compute_peek_row_iteration_limit"] = Override(
            "true", code_default="off"
        )

        # Exercise the peek offload path in tests. Binaries before v26.44
        # default it off, so this keeps mixed-version runs on the path current
        # versions take. The budgets stay at their code defaults so tests make
        # the same placement decisions production makes.
        config["enable_compute_index_peek_offload"] = "true"

    if version < MzVersion.parse_mz("v0.163.0-dev"):
        config["enable_compute_active_dataflow_cancelation"] = "true"

    if version < MzVersion.parse_mz("v26.24.0-dev"):
        config["enable_columnar_lgalloc"] = "false"
    if version < MzVersion.parse_mz("v26.25.0-dev"):
        config["enable_multi_replica_sources"] = "true"
    if version < MzVersion.parse_mz("v26.26.0-dev"):
        config["enable_iceberg_sink"] = "true"

    if version >= MzVersion.parse_mz("v26.40.0-dev"):
        config["hydration_history_collection_interval"] = "60s"

    if version >= MzVersion.parse_mz("v26.45.0-dev"):
        # For sources that support concurrent snapshot and CDC, the snapshot
        # and first CDC rows become visible about this much later. CI stays
        # below the compiled-in default to keep that wait short in tests. At
        # least one default_timestamp_interval (1s by default). The CDC feature
        # benchmarks measure that delay.
        config["storage_persist_sink_description_lookahead"] = Override(
            "2s", code_default="10 s"
        )

    # Keep older baselines and mixed-version runs on the same read-then-write
    # path as current binaries, where frontend OCC is unconditional.
    if version < MzVersion.parse_mz("v26.46.0-dev"):
        config["enable_adapter_frontend_occ_read_then_write"] = (
            "true" if version >= MzVersion.parse_mz("v26.36.0-dev") else "false"
        )

    # The cluster controller's break-glass gate. Removed in v26.38, where the
    # controller runs unconditionally. Older binaries still read it, and
    # defaulted it off before v26.29, so pin it on for them to keep mixed-version
    # runs exercising the same path as current versions.
    if version < MzVersion.parse_mz("v26.38.0-dev"):
        config["enable_cluster_controller"] = (
            "true" if version >= MzVersion.parse_mz("v26.29.0-dev") else "false"
        )

    # Frontend peek sequencing's flag, which current versions no longer have
    # because the frontend always sequences peeks. Older binaries that have it
    # still read it, so pin the value CI has been running them with.
    if version < MzVersion.parse_mz("v26.47.0-dev"):
        config["enable_frontend_peek_sequencing"] = (
            "true" if version >= MzVersion.parse_mz("v26.9.0-dev") else "false"
        )

    # Frontend subscribes' flag, which current versions no longer have because
    # the frontend always sequences subscribes. Older binaries that have it
    # still read it, so pin the value CI has been running them with.
    if version < MzVersion.parse_mz("v26.51.0-dev"):
        config["enable_frontend_subscribes"] = (
            "true" if version >= MzVersion.parse_mz("v26.18.0-dev") else "false"
        )

    # The `WITH (WAIT ...)` graceful-reconfiguration surface. Always accepted
    # from v26.42 on. Older binaries still gate it behind this feature flag, so
    # pin it on for them: the tests that use the surface no longer enable it
    # themselves, and in a mixed-version run some of their phases execute
    # against the old binary.
    if version < MzVersion.parse_mz("v26.42.0-dev"):
        config["enable_zero_downtime_cluster_reconfiguration"] = "true"

    # Temporal bucketing is unconditional from v26.47 on. Older binaries still
    # read this flag and default it off, so pin it on for them to keep benchmark
    # baselines and mixed-version runs bucketing like current versions.
    if version < MzVersion.parse_mz("v26.47.0-dev"):
        config["enable_compute_temporal_bucketing"] = "true"

    return config


@dataclass
class VariableSystemParameter:
    key: str
    default: str | Override
    values: list[str]


def get_variable_system_parameters(
    version: MzVersion,
    force_source_table_syntax: bool,
    metadata_store: str,
) -> list[VariableSystemParameter]:
    """Note: Only the default is tested unless we explicitly select "System Parameters: Random" in trigger-ci.
    These defaults are applied _after_ applying the settings from `get_minimal_system_parameters`.
    """

    # `persist_pg_consensus_read_committed` must stay off on CockroachDB, where
    # the lockless CRDB_* consensus queries are only linearizable under
    # SERIALIZABLE and persist asserts on the connection's isolation level. On
    # Postgres-backed consensus the query family is linearizable under READ
    # COMMITTED, so default it on and let it vary.
    read_committed_safe = metadata_store in ("postgres-metadata", "alloydb")
    persist_pg_consensus_read_committed = VariableSystemParameter(
        "persist_pg_consensus_read_committed",
        Override("true", code_default="off") if read_committed_safe else "false",
        ["true", "false"] if read_committed_safe else ["false"],
    )

    params = [
        # -----
        # To reduce CRDB load as we are struggling with it in CI (values based on load test environment):
        VariableSystemParameter(
            "persist_next_listen_batch_retryer_clamp",
            "16s",
            ["100ms", "1s", "10s", "100s"],
        ),
        VariableSystemParameter(
            "persist_next_listen_batch_retryer_initial_backoff",
            "100ms",
            ["10ms", "100ms", "1s", "10s"],
        ),
        VariableSystemParameter(
            "persist_next_listen_batch_retryer_fixed_sleep",
            "1200ms",
            ["100ms", "1s", "10s"],
        ),
        # -----
        # Persist internals changes, advance coverage
        VariableSystemParameter(
            "persist_source_fetch_concurrency", "1", ["1", "2", "8", "16"]
        ),
        VariableSystemParameter(
            "persist_blob_hedged_get_enabled", "true", ["true", "false"]
        ),
        # 'on' because CI's S3 endpoint is not GCS, so 'gcs' would never use
        # the pool.
        VariableSystemParameter(
            "persist_blob_http_pool",
            Override("on", code_default="gcs"),
            ["off", "gcs", "on"],
        ),
        # Only gcs:// blob locations read this, so it changes nothing where
        # CI's blob store is S3.
        VariableSystemParameter(
            "persist_gcs_multipart_upload_enabled",
            Override("true", code_default="off"),
            ["true", "false"],
        ),
        # 10ms (vs the 2s production default) makes hedges actually fire in
        # every CI run; 0s makes every blob get hedge under randomized seeds.
        VariableSystemParameter(
            "persist_blob_hedged_get_delay",
            Override("10ms", code_default="2 s"),
            ["0s", "10ms", "2s"],
        ),
        # The production ratio: with the 10ms delay above, a full refill
        # would hedge nearly every get and double CI blob traffic. The 1.0
        # variant lets randomized runs pair a full budget with delay=0s.
        VariableSystemParameter(
            "persist_blob_hedged_get_budget_ratio", "0.01", ["1.0", "0.01"]
        ),
        # -----
        # Others (ordered by name),
        VariableSystemParameter(
            "aws_prefetch_sts_connect_timeout",
            "3100ms",
            ["3100ms", "30s", "60s"],
        ),
        VariableSystemParameter(
            "compute_correction_v2_chain_proportionality",
            "3",
            ["2", "3"],
        ),
        VariableSystemParameter(
            "compute_correction_v2_chunk_size",
            "2097152",
            ["8192", "65536", "2097152"],
        ),
        VariableSystemParameter(
            "compute_dataflow_max_inflight_bytes",
            Override("134217728", code_default=""),
            ["1048576", "4194304", "16777216", "67108864"],
        ),  # 128 MiB
        VariableSystemParameter(
            "compute_hydration_concurrency",
            Override("2", code_default="4"),
            ["1", "2", "4"],
        ),
        VariableSystemParameter(
            "compute_replica_expiration_offset",
            Override("3d", code_default="0 s"),
            ["3d", "10d"],
        ),
        VariableSystemParameter(
            "compute_apply_column_demands", "true", ["true", "false"]
        ),
        # On by default so CI exercises the jq function, which is off in
        # production while it earns trust.
        VariableSystemParameter(
            "enable_jq", Override("true", code_default="off"), ["true", "false"]
        ),
        # On by default so CI exercises the columnar merge batcher, which is
        # off in production while it earns trust.
        VariableSystemParameter(
            "enable_columnar_merge_batcher",
            Override("true", code_default="off"),
            ["true", "false"],
        ),
        # Varied rather than defaulted on, unlike the two flags above. This one
        # takes precedence over `enable_columnar_merge_batcher`, so defaulting it
        # on would take the columnar arm's coverage away rather than add to it.
        VariableSystemParameter(
            "enable_column_paged_batcher", "false", ["true", "false"]
        ),
        # Varied for the same reason, and because it reaches past the arrange
        # sites: it installs the process buffer pool that storage's upsert stash
        # also draws from, so defaulting it on would move several subsystems'
        # memory behavior at once.
        VariableSystemParameter(
            "enable_column_paged_batcher_spill", "false", ["true", "false"]
        ),
        # On by default so CI exercises the file-backed extent store wherever
        # a replica has a scratch directory. Off in production while it earns
        # trust.
        *(
            [
                VariableSystemParameter(
                    "enable_column_paged_batcher_file_extents",
                    Override("true", code_default="off"),
                    ["true", "false"],
                )
            ]
            if version >= MzVersion.parse_mz("v26.51.0-dev")
            else []
        ),
        # On by default so CI exercises the columnar accumulable diff layout, which
        # is off in production while it earns trust.
        VariableSystemParameter(
            "enable_columnar_accumulable_diff", "true", ["true", "false"]
        ),
        VariableSystemParameter(
            "enable_compute_correction_v2_spill", "true", ["true", "false"]
        ),
        *(
            [
                VariableSystemParameter(
                    "column_paged_batcher_adaptive_budget", "true", ["true", "false"]
                )
            ]
            if version >= MzVersion.parse_mz("v26.55.0-dev")
            else []
        ),
        VariableSystemParameter(
            "compute_peek_response_stash_threshold_bytes",
            # 1 MiB, an in-between value
            Override("1048576", code_default="10240"),
            # force-enabled, the in-between, and the production value
            ["0", "1048576", "314572800", "67108864"],
        ),
        VariableSystemParameter(
            "compute_subscribe_snapshot_optimization",
            "true",
            ["true", "false"],
        ),
        VariableSystemParameter(
            "enable_case_literal_transform",
            "false",
            ["true", "false"],
        ),
        VariableSystemParameter(
            "enable_coalesce_case_transform",
            "true",
            ["true", "false"],
        ),
        VariableSystemParameter(
            "enable_cast_elimination",
            "true",
            ["true", "false"],
        ),
        VariableSystemParameter(
            "enable_fixed_correlated_cte_lowering",
            "true",
            ["true", "false"],
        ),
        VariableSystemParameter(
            "enable_compute_sync_mv_sink",
            Override("true", code_default="off"),
            ["true", "false"],
        ),
        VariableSystemParameter(
            "compute_mv_sink_shared_batch_max_bytes",
            "1048576",
            # 0 never shares, 64 KiB, 1 MiB, 128 MiB
            ["0", "65536", "1048576", "134217728"],
        ),
        VariableSystemParameter(
            "enable_password_auth",
            Override("true", code_default="off"),
            ["true", "false"],
        ),
        VariableSystemParameter(
            "enable_simplify_from_less_existence",
            "true",
            ["true", "false"],
        ),
        VariableSystemParameter(
            "enable_union_cancellation_after_relation_cse",
            "true",
            ["true", "false"],
        ),
        VariableSystemParameter(
            "enable_upsert_paged_spill",
            "true",
            ["true", "false"],
        ),
        # Varied so the v1 operator keeps coverage while it exists.
        VariableSystemParameter(
            "enable_upsert_v2",
            "true",
            ["true", "false"],
        ),
        VariableSystemParameter(
            "default_timestamp_interval",
            "1s",
            ["100ms", "1s"],
        ),
        VariableSystemParameter(
            "force_source_table_syntax",
            "true" if force_source_table_syntax else "false",
            ["true", "false"] if force_source_table_syntax else ["false"],
        ),
        # Low default so CI exercises the periodic recommit, which production
        # only reaches after ten minutes.
        VariableSystemParameter(
            "kafka_offset_commit_refresh_interval",
            Override("10s", code_default="10 min"),
            ["1s", "10s", "10min"],
        ),
        VariableSystemParameter(
            "kafka_sink_emit_sink_id_header", "true", ["true", "false"]
        ),
        VariableSystemParameter(
            "mysql_source_snapshot_parallelism", "true", ["true", "false"]
        ),
        # Low default so small tables exercise partitioning.
        VariableSystemParameter(
            "mysql_source_snapshot_partition_min_rows",
            Override("2", code_default="50000"),
            ["2", "50000"],
        ),
        VariableSystemParameter(
            "persist_batch_delete_enabled", "true", ["true", "false"]
        ),
        VariableSystemParameter(
            "persist_batch_structured_key_lower_len",
            "256",
            ["0", "1", "512", "1000"],
        ),
        VariableSystemParameter(
            "persist_batch_max_run_len",
            Override("4", code_default="18446744073709551615"),
            ["2", "3", "4", "16"],
        ),
        VariableSystemParameter(
            "persist_catalog_force_compaction_fuel",
            "1024",
            ["256", "1024", "4096"],
        ),
        VariableSystemParameter(
            "persist_catalog_force_compaction_wait",
            Override("1s", code_default="1 min"),
            ["100ms", "1s", "10s"],
        ),
        VariableSystemParameter(
            "persist_stats_audit_percent",
            Override("100", code_default="1"),
            [
                "0",
                "1",
                "2",
                "10",
                "100",
            ],
        ),
        VariableSystemParameter("persist_stats_audit_panic", "true", ["true", "false"]),
        VariableSystemParameter(
            "persist_shard_metrics",
            "summary",
            ["none", "summary", "per_shard", "both"],
        ),
        VariableSystemParameter(
            "persist_per_shard_metrics_enable_regex",
            "",
            ["", "^u1", ".*"],
        ),
        VariableSystemParameter(
            "persist_shard_info_metric",
            Override("true", code_default="off"),
            ["true", "false"],
        ),
        VariableSystemParameter(
            "persist_gc_remove_finalized_rollups",
            Override("true", code_default="off"),
            ["true", "false"],
        ),
        VariableSystemParameter(
            "persist_encoding_enable_dictionary", "true", ["true", "false"]
        ),
        VariableSystemParameter(
            "persist_fast_path_limit",
            Override("1000", code_default="25"),
            ["100", "1000", "10000"],
        ),
        VariableSystemParameter("persist_fast_path_order", "true", ["true", "false"]),
        VariableSystemParameter(
            "persist_gc_use_active_gc",
            (
                Override("true", code_default="off")
                if version > MzVersion.parse_mz("v0.143.0-dev")
                else "false"
            ),
            (
                ["true", "false"]
                if version > MzVersion.parse_mz("v0.127.0-dev")
                else ["false"]
            ),
        ),
        VariableSystemParameter(
            "persist_gc_min_versions",
            Override("16", code_default="32"),
            ["16", "256", "1024"],
        ),
        VariableSystemParameter(
            "persist_gc_max_versions",
            "128000",
            ["256", "128000"],
        ),
        VariableSystemParameter(
            "persist_inline_writes_single_max_bytes",
            "4096",
            ["256", "1024", "4096", "16384"],
        ),
        VariableSystemParameter(
            "persist_inline_writes_total_max_bytes",
            "1048576",
            ["65536", "262144", "1048576", "4194304"],
        ),
        VariableSystemParameter(
            "persist_pubsub_client_enabled", "true", ["true", "false"]
        ),
        VariableSystemParameter(
            "persist_pubsub_push_diff_enabled", "true", ["true", "false"]
        ),
        VariableSystemParameter(
            "persist_rollup_use_active_rollup",
            ("true" if version > MzVersion.parse_mz("v0.143.0-dev") else "false"),
            (
                ["true", "false"]
                if version > MzVersion.parse_mz("v0.127.0-dev")
                else ["false"]
            ),
        ),
        # 16 MiB - large enough to avoid a big perf hit, small enough to get more coverage...
        VariableSystemParameter(
            "persist_blob_target_size",
            Override("16777216", code_default="134217728"),
            ["4096", "1048576", "16777216", "134217728"],
        ),
        # 5 times the default part size - 4 is the bare minimum.
        VariableSystemParameter(
            "persist_compaction_memory_bound_bytes",
            Override("83886080", code_default="536870912"),
            ["67108864", "134217728", "536870912", "1073741824"],
        ),
        VariableSystemParameter(
            "persist_enable_incremental_compaction",
            ("true" if version >= MzVersion.parse_mz("v0.161.0-dev") else "false"),
            (
                ["true", "false"]
                if version >= MzVersion.parse_mz("v0.161.0-dev")
                else ["false"]
            ),
        ),
        VariableSystemParameter(
            "persist_use_critical_since_catalog",
            Override("true", code_default="off"),
            ["true", "false"],
        ),
        VariableSystemParameter(
            "persist_use_critical_since_snapshot",
            "false",  # always false, because we always have zero-downtime enabled
            ["false"],
        ),
        VariableSystemParameter(
            "persist_use_critical_since_source",
            "false",  # always false, because we always have zero-downtime enabled
            ["false"],
        ),
        # 0 disables; otherwise coalesce hydration frontier downgrades until
        # this many encoded bytes have been emitted (1 MiB, 16 MiB, 128 MiB).
        VariableSystemParameter(
            "persist_source_hydration_frontier_coalesce_bytes",
            "0",
            ["0", "1048576", "16777216", "134217728"],
        ),
        VariableSystemParameter(
            "persist_part_decode_format", "arrow", ["arrow", "row_with_validate"]
        ),
        # Empty decodes fetched parts whole, otherwise at most this many rows
        # at once. 7 makes batch boundaries split small test parts.
        *(
            [
                VariableSystemParameter(
                    "persist_part_decode_batch_rows", "16384", ["", "7", "16384"]
                )
            ]
            if version >= MzVersion.parse_mz("v26.46.0-dev")
            else []
        ),
        *(
            [
                VariableSystemParameter(
                    "persist_batch_sort_unordered_parts", "true", ["true", "false"]
                ),
                VariableSystemParameter(
                    "persist_consolidator_decode_batched", "true", ["true", "false"]
                ),
            ]
            if version >= MzVersion.parse_mz("v26.57.0-dev")
            else []
        ),
        VariableSystemParameter(
            "persist_blob_cache_scale_with_threads",
            Override("true", code_default="off"),
            ["true", "false"],
        ),
        persist_pg_consensus_read_committed,
        VariableSystemParameter(
            "persist_state_update_lease_timeout", "1s", ["0s", "1s", "10s"]
        ),
        VariableSystemParameter(
            "arrangement_size_history_collection_interval",
            Override("1h", code_default="0 s"),
            ["1s", "10s", "1h"],
        ),
        VariableSystemParameter(
            "arrangement_size_history_retention_period", "7d", ["1min", "1h", "7d"]
        ),
        *(
            [
                VariableSystemParameter(
                    "hydration_history_retention_period",
                    "30d",
                    ["1min", "1h", "30d"],
                )
            ]
            if version >= MzVersion.parse_mz("v26.40.0-dev")
            else []
        ),
        *(
            [
                VariableSystemParameter(
                    "replica_hydration_history_retention_period",
                    "120d",
                    ["0s", "1min", "120d"],
                )
            ]
            if version >= MzVersion.parse_mz("v26.44.0-dev")
            else []
        ),
        VariableSystemParameter(
            "persist_validate_part_bounds_on_read", "false", ["true", "false"]
        ),
        VariableSystemParameter(
            "persist_validate_part_bounds_on_write", "false", ["true", "false"]
        ),
        VariableSystemParameter(
            "statement_logging_default_sample_rate",
            Override("1.0", code_default="0.99"),
            ["0", "0.01", "0.5", "0.99", "1.0"],
        ),
        VariableSystemParameter(
            "statement_logging_max_data_credit",
            Override("", code_default="52428800"),
            ["", "0", "1024", "1048576", "1073741824"],
        ),
        VariableSystemParameter(
            "statement_logging_max_sample_rate",
            Override("1.0", code_default="0.99"),
            ["0", "0.01", "0.5", "0.99", "1.0"],
        ),
        VariableSystemParameter(
            "statement_logging_target_data_rate",
            Override("", code_default="2071"),
            ["", "0", "1", "1000", "2071", "1000000"],
        ),
        VariableSystemParameter(
            "storage_source_decode_fuel",
            "100000",
            ["10000", "100000", "1000000"],
        ),
        VariableSystemParameter(
            "storage_statistics_collection_interval",
            Override("1000", code_default="10 s"),
            ["100", "1000", "10000"],
        ),
        VariableSystemParameter(
            "storage_statistics_interval",
            Override("2000", code_default="1 min"),
            ["100", "1000", "10000"],
        ),
        VariableSystemParameter(
            "storage_use_continual_feedback_upsert", "true", ["true", "false"]
        ),
        # End of list (ordered by name)
    ]

    if version < MzVersion.parse_mz("v26.14.0-dev"):
        params.append(
            VariableSystemParameter(
                "storage_reclock_to_latest", "true", ["true", "false"]
            )
        )
    if version < MzVersion.parse_mz("v26.23.0-dev"):
        params.append(
            VariableSystemParameter(
                "persist_enable_arrow_lgalloc_noncc_sizes", "true", ["true", "false"]
            )
        )
        params.append(
            VariableSystemParameter(
                "persist_enable_s3_lgalloc_noncc_sizes", "true", ["true", "false"]
            )
        )

    return params


def get_ci_system_parameters(
    version: MzVersion, force_source_table_syntax: bool, metadata_store: str
) -> dict[str, str | Override]:
    """Return standard CI defaults with override annotations for linting."""
    params = get_minimal_system_parameters(version)
    for param in get_variable_system_parameters(
        version, force_source_table_syntax, metadata_store
    ):
        params[param.key] = param.default
    return params


def get_default_system_parameters(
    version: MzVersion | None = None,
    force_source_table_syntax: bool = False,
    metadata_store: str | None = None,
) -> dict[str, str]:
    """For upgrade tests we only want parameters set when all environmentd /
    clusterd processes have reached a specific version (or higher)

    `metadata_store` selects backend-specific defaults. It defaults to the
    globally configured metadata store, but callers that target a different
    backend than the global (e.g. a local CockroachDB) must pass their own.
    """

    if not version:
        version = MzVersion.parse_cargo()

    if metadata_store is None:
        from materialize.mzcompose.services.metadata_store import METADATA_STORE

        metadata_store = METADATA_STORE

    system_param_setting = os.getenv("CI_SYSTEM_PARAMETERS", "")
    if system_param_setting == "":
        settings = get_ci_system_parameters(
            version, force_source_table_syntax, metadata_store
        )
    elif system_param_setting in ("minimal", "random"):
        settings = get_minimal_system_parameters(version)
    else:
        raise ValueError(
            f"Unknown value for CI_SYSTEM_PARAMETERS: {system_param_setting}"
        )

    params = {
        key: value.value if isinstance(value, Override) else value
        for key, value in settings.items()
    }
    if system_param_setting == "random":
        seed = os.getenv("CI_SYSTEM_PARAMETERS_SEED", os.getenv("BUILDKITE_JOB_ID", 1))
        rng = random.Random(seed)
        for param in get_variable_system_parameters(
            version, force_source_table_syntax, metadata_store
        ):
            params[param.key] = rng.choice(param.values)
        print(
            f"System parameters with seed CI_SYSTEM_PARAMETERS_SEED={seed}: {params}",
            file=sys.stderr,
        )
    return params


# If you are adding a new config flag in Materialize, consider setting values
# for it in get_variable_system_parameters if it can be varied in tests. Set it
# in get_minimal_system_parameters if it's required for tests to succeed at
# all. Only add it in UNINTERESTING_SYSTEM_PARAMETERS if none of the above
# apply.
UNINTERESTING_SYSTEM_PARAMETERS = [
    # Off by default so tests exercise the refusal to drop in-use indexes.
    "enable_drop_in_use_index",
    "enable_mz_join_core",
    "linear_join_yielding",
    "column_chunk_compress_min_depth",
    "compute_correction_v2_compress_min_depth",
    "column_paged_batcher_budget_fraction",
    "column_paged_batcher_spill_worker_fraction",
    "column_paged_batcher_eager_backing",
    "column_paged_batcher_pool_rss_target_fraction",
    "column_paged_batcher_adaptive_target_fraction",
    "column_paged_batcher_adaptive_ceiling_fraction",
    "column_paged_batcher_adaptive_shed_window",
    "column_paged_batcher_file_release_interval",
    "column_paged_batcher_file_release_bytes",
    "enable_lgalloc_eager_reclamation",
    "lgalloc_background_interval",
    "lgalloc_file_growth_dampener",
    "lgalloc_local_buffer_bytes",
    "lgalloc_slow_clear_bytes",
    "memory_limiter_interval",
    "memory_limiter_usage_bias",
    "memory_limiter_burst_factor",
    "catalog_info_metrics_reconcile_interval",
    "compute_server_maintenance_interval",
    "compute_dataflow_max_inflight_bytes_cc",
    "compute_flat_map_fuel",
    "compute_temporal_bucketing_summary",
    "consolidating_vec_growth_dampener",
    "copy_to_s3_parquet_row_group_file_ratio",
    "copy_to_s3_arrow_builder_buffer_ratio",
    "copy_to_s3_multipart_part_size_bytes",
    "enable_replica_targeted_materialized_views",
    "compute_mv_sink_advance_persist_frontiers",
    "compute_prometheus_introspection_scrape_interval",
    "enable_compute_replica_expiration",
    "compute_logical_backpressure_max_retained_capabilities",
    "compute_logical_backpressure_inflight_slack",
    "persist_fetch_semaphore_cost_adjustment",
    "persist_fetch_semaphore_permit_adjustment",
    "persist_optimize_ignored_data_fetch",
    "persist_pubsub_same_process_delegate_enabled",
    "persist_pubsub_connect_attempt_timeout",
    "persist_pubsub_request_timeout",
    "persist_pubsub_connect_max_backoff",
    "persist_pubsub_client_sender_channel_size",
    "persist_pubsub_client_receiver_channel_size",
    "persist_pubsub_server_connection_channel_size",
    "persist_pubsub_state_cache_shard_ref_channel_size",
    "persist_pubsub_reconnect_backoff",
    "persist_encoding_compression_format",
    "persist_batch_max_runs",
    "persist_write_combine_inline_writes",
    "persist_reader_lease_duration",
    "persist_consensus_connection_pool_max_size",
    "persist_consensus_connection_pool_max_wait",
    "persist_consensus_connection_pool_ttl",
    "persist_consensus_connection_pool_ttl_stagger",
    "persist_use_postgres_tuned_queries",
    "crdb_connect_timeout",
    "crdb_tcp_user_timeout",
    "crdb_keepalives_idle",
    "crdb_keepalives_interval",
    "crdb_keepalives_retries",
    "pg_timestamp_oracle_statement_timeout",
    "persist_use_critical_since_txn",
    "use_global_txn_cache_source",
    "persist_batch_builder_max_outstanding_parts",
    "persist_compaction_heuristic_min_inputs",
    "persist_compaction_heuristic_min_parts",
    "persist_compaction_heuristic_min_updates",
    "persist_gc_blob_delete_concurrency_limit",
    "persist_state_versions_recent_live_diffs_limit",
    "persist_usage_state_fetch_concurrency_limit",
    "persist_blob_operation_timeout",
    "persist_blob_operation_attempt_timeout",
    "persist_blob_connect_timeout",
    "persist_blob_read_timeout",
    "persist_blob_hedged_get_max_concurrent",
    "persist_blob_hedged_get_warm_interval",
    "persist_blob_http_pool_max_in_flight_per_client",
    "persist_stats_collection_enabled",
    "persist_stats_filter_enabled",
    "persist_stats_budget_bytes",
    "persist_stats_untrimmable_columns_equals",
    "persist_stats_untrimmable_columns_prefix",
    "persist_stats_untrimmable_columns_suffix",
    "persist_expression_cache_force_compaction_fuel",
    "persist_expression_cache_force_compaction_wait",
    "persist_blob_cache_mem_limit_bytes",
    "persist_blob_cache_scale_factor_bytes",
    "persist_claim_unclaimed_compactions",
    "persist_claim_compaction_percent",
    "persist_claim_compaction_min_version",
    "persist_next_listen_batch_retryer_multiplier",
    "persist_rollup_threshold",
    "persist_rollup_fallback_threshold_ms",
    "persist_gc_fallback_threshold_ms",
    "persist_compaction_minimum_timeout",
    "persist_compaction_check_process_flag",
    "balancerd_sigterm_connection_wait",
    "balancerd_sigterm_listen_wait",
    "balancerd_inject_proxy_protocol_header_http",
    "balancerd_max_connections",
    "balancerd_connection_high_watermark",
    "balancerd_connection_low_watermark",
    "balancerd_pre_resolved_timeout",
    "balancerd_log_filter",
    "balancerd_opentelemetry_filter",
    "balancerd_log_filter_defaults",
    "balancerd_opentelemetry_filter_defaults",
    "balancerd_sentry_filters",
    "persist_enable_s3_lgalloc_cc_sizes",
    "persist_enable_arrow_lgalloc_cc_sizes",
    "controller_past_generation_replica_cleanup_retry_interval",
    "wallclock_lag_recording_interval",
    "wallclock_lag_histogram_period_interval",
    "enable_timely_zero_copy",
    "enable_timely_zero_copy_lgalloc",
    "timely_zero_copy_limit",
    "arrangement_exert_proportionality",
    "txn_wal_apply_ensure_schema_match",
    "persist_txns_data_shard_retryer_initial_backoff",
    "persist_txns_data_shard_retryer_multiplier",
    "persist_txns_data_shard_retryer_clamp",
    "storage_cluster_shutdown_grace_period",
    "storage_dataflow_delay_sources_past_rehydration",
    "storage_dataflow_suspendable_sources",
    "storage_downgrade_since_during_finalization",
    "replica_metrics_history_retention_interval",
    "wallclock_lag_history_retention_interval",
    "wallclock_global_lag_histogram_retention_interval",
    "kafka_client_id_enrichment_rules",
    "kafka_poll_max_wait",
    "kafka_default_aws_privatelink_endpoint_identification_algorithm",
    "kafka_buffered_event_resize_threshold_elements",
    "kafka_low_watermark_check",
    "mysql_replication_heartbeat_interval",
    # Not varied here because statistics tests assert exact
    # snapshot_records_known values, which only hold on the exact-count path.
    # The estimated path is covered explicitly in mysql-cdc/statistics.td and
    # by parallel-workload.
    "mysql_source_snapshot_exact_count_max_rows",
    "mysql_source_snapshot_partition_probed_prefixes_per_billion_rows",
    "postgres_fetch_slot_resume_lsn_interval",
    "pg_schema_validation_interval",
    "pg_source_replication_slot_creation_timeout",
    "pg_source_validate_timeline",
    "sql_server_source_validate_restore_history",
    "storage_enforce_external_addresses",
    "storage_upsert_prevent_snapshot_buffering",
    "storage_rocksdb_use_merge_operator",
    "storage_upsert_max_snapshot_batch_buffering",
    "storage_rocksdb_cleanup_tries",
    "storage_suspend_and_restart_delay",
    "storage_server_maintenance_interval",
    "storage_sink_progress_search",
    "storage_sink_ensure_topic_config",
    "sql_server_max_lsn_wait",
    "sql_server_snapshot_progress_report_interval",
    "sql_server_cdc_cleanup_change_table",
    "sql_server_cdc_cleanup_change_table_max_deletes",
    "allow_user_sessions",
    "group_commit_max_attempts",
    "with_0dt_deployment_ddl_check_interval",
    "enable_0dt_caught_up_check",
    "with_0dt_caught_up_check_allowed_lag",
    "with_0dt_caught_up_check_cutoff",
    "enable_0dt_caught_up_replica_status_check",
    "enable_0dt_caught_up_stability_check",
    "enable_0dt_hydrate_migrated_builtin_mvs",
    "plan_insights_notice_fast_path_clusters_optimize_duration",
    "enable_expression_cache",
    "mz_metrics_lgalloc_map_refresh_interval",
    "mz_metrics_lgalloc_refresh_interval",
    "mz_metrics_rusage_refresh_interval",
    "mz_metrics_usage_refresh_interval",
    "compute_peek_response_stash_batch_max_runs",
    # The offload's budgets, left at their code defaults so tests exercise the
    # placement decisions production makes. parallel-workload varies them.
    "compute_index_peek_inline_budget",
    "compute_index_peek_activation_budget",
    "compute_index_peek_yield_granularity",
    "compute_index_peek_permit_fraction",
    "compute_peek_response_stash_batch_bytes",
    "compute_peek_response_stash_read_batch_size_bytes",
    "compute_peek_response_stash_read_memory_budget_bytes",
    "storage_statistics_retention_duration",
    "enable_paused_cluster_readhold_downgrade",
    "kafka_retry_backoff",
    "kafka_retry_backoff_max",
    "kafka_reconnect_backoff",
    "kafka_reconnect_backoff_max",
    "kafka_sink_message_max_bytes",
    "kafka_sink_batch_size",
    "kafka_sink_batch_num_messages",
    "kafka_source_fetch_message_max_bytes",
    "kafka_source_receive_message_max_bytes",
    "oidc_issuer",
    "oidc_audience",
    "oidc_authentication_claim",
    "oidc_group_role_sync_enabled",
    "oidc_group_claim",
    "oidc_group_role_sync_strict",
    "console_oidc_client_id",
    "console_oidc_scopes",
    "enable_public_metrics_endpoint",
    "enable_mcp_agent",
    "enable_mcp_agent_query_tool",
    "enable_mcp_agent_read_data_product_tool",
    "enable_mcp_developer",
    "enable_mcp_developer_query_tool",
    "mcp_max_response_size",
    "mcp_request_timeout",
    "user_id_pool_batch_size",
    "webhook_max_request_size_bytes",
    "webhook_validation_memory_budget_bytes",
    "subscribe_max_buffered_bytes",
    "cluster_controller_tick_interval",
    "default_cluster_reconfiguration_timeout",
    "read_then_write_max_dependencies",
    "enable_hydration_burst",
    "default_hydration_burst_linger",
    "cluster_reconfiguration_allowed_lag",
]


DEFAULT_CRDB_ENVIRONMENT = [
    "COCKROACH_ENGINE_MAX_SYNC_DURATION_DEFAULT=120s",
    "COCKROACH_LOG_MAX_SYNC_DURATION=120s",
]


# TODO(benesch): change to `docker-mzcompose` once v0.39 ships.
DEFAULT_CLOUD_PROVIDER = "mzcompose"
DEFAULT_CLOUD_REGION = "us-east-1"
DEFAULT_ORG_ID = "00000000-0000-0000-0000-000000000000"
DEFAULT_ORDINAL = "0"
DEFAULT_MZ_ENVIRONMENT_ID = f"{DEFAULT_CLOUD_PROVIDER}-{DEFAULT_CLOUD_REGION}-{DEFAULT_ORG_ID}-{DEFAULT_ORDINAL}"


# TODO(benesch): replace with Docker health checks.
def _check_tcp(
    cmd: list[str], host: str, port: int, timeout_secs: int, kind: str = ""
) -> list[str]:
    cmd.extend(
        [
            "timeout",
            str(timeout_secs),
            "bash",
            "-c",
            f"until [ cat < /dev/null > /dev/tcp/{host}/{port} ] ; do sleep 0.1 ; done",
        ]
    )
    try:
        spawn.capture(cmd, stderr=subprocess.STDOUT)
    except subprocess.CalledProcessError as e:
        ui.log_in_automation(
            f"wait-for-tcp ({kind}{host}:{port}): error running {ui.shell_quote(cmd)}: {e}, stdout:\n{e.stdout}\nstderr:\n{e.stderr}"
        )
        raise
    return cmd


# TODO(benesch): replace with Docker health checks.
def _wait_for_pg(
    timeout_secs: int,
    query: str,
    dbname: str,
    port: int,
    host: str,
    user: str,
    password: str | None,
    expected: Iterable[Any] | Literal["any"],
    print_result: bool = False,
    sslmode: str = "disable",
) -> None:
    """Wait for a pg-compatible database (includes materialized)"""
    obfuscated_password = password[0:1] if password is not None else ""
    args = f"dbname={dbname} host={host} port={port} user={user} password='{obfuscated_password}...'"
    ui.progress(f"waiting for {args} to handle {query!r}", "C")
    error = None
    for remaining in ui.timeout_loop(timeout_secs, tick=0.5):
        try:
            conn = psycopg.connect(
                dbname=dbname,
                host=host,
                port=port,
                user=user,
                password=password,
                connect_timeout=1,
                sslmode=sslmode,
            )
            # The default (autocommit = false) wraps everything in a transaction.
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(query.encode())
                if expected == "any" and cur.rowcount == -1:
                    ui.progress(" success!", finish=True)
                    return
                result = list(cur.fetchall())
                if expected == "any" or result == expected:
                    if print_result:
                        say(f"query result: {result}")
                    else:
                        ui.progress(" success!", finish=True)
                    return
                else:
                    say(
                        f"host={host} port={port} did not return rows matching {expected} got: {result}"
                    )
        except Exception as e:
            ui.progress(f"{e if print_result else ''} {int(remaining)}")
            error = e
    ui.progress(finish=True)
    raise UIError(f"never got correct result for {args}: {error}")


def bootstrap_cluster_replica_size() -> str:
    return "bootstrap"


def cluster_replica_size_map() -> dict[str, dict[str, Any]]:
    """scale=<n>,workers=<n>[,mem=<n>GiB][,legacy|,swap]"""

    def replica_size(
        scale: int,
        workers: int,
        disabled: bool = False,
        is_cc: bool = True,
        memory_limit: str = "4 GiB",
    ) -> dict[str, Any]:
        return {
            "cpu_exclusive": False,
            "cpu_limit": None,
            "credits_per_hour": f"{workers * scale}",
            "disabled": disabled,
            "disk_limit": None,
            "is_cc": is_cc,
            "memory_limit": memory_limit,
            "scale": scale,
            "workers": workers,
            # "selectors": {},
        }

    replica_sizes = {
        bootstrap_cluster_replica_size(): replica_size(1, 1),
        "scale=2,workers=4": replica_size(2, 4),
        "scale=1,workers=1,legacy": replica_size(1, 1, is_cc=False),
        "scale=1,workers=2,legacy": replica_size(1, 2, is_cc=False),
        # Intentionally not following the naming scheme
        "free": replica_size(1, 1, disabled=True),
    }

    for i in range(0, 6):
        workers = 1 << i
        replica_sizes[f"scale=1,workers={workers}"] = replica_size(1, workers)
        for mem in [4, 8, 16, 32]:
            replica_sizes[f"scale=1,workers={workers},mem={mem}GiB"] = replica_size(
                1, workers, memory_limit=f"{mem} GiB"
            )

        replica_sizes[f"scale={workers},workers=1"] = replica_size(workers, 1)
        replica_sizes[f"scale={workers},workers={workers}"] = replica_size(
            workers, workers
        )
        replica_sizes[f"scale=1,workers={workers},mem={workers}GiB"] = replica_size(
            1, workers, memory_limit=f"{workers} GiB"
        )

    # The controller runs the compute memory limiter only on swap sizes, with a
    # heap limit of `memory_limit + disk_limit`. Swap sizes get no scratch
    # directory either, so upsert state and buffer pool extents stay in process
    # memory, where the limiter counts them.
    for name, size in list(replica_sizes.items()):
        if name.startswith("scale=") and size["is_cc"]:
            replica_sizes[f"{name},swap"] = {
                **size,
                "disk_limit": size["memory_limit"],
                "swap_enabled": True,
            }

    return replica_sizes
