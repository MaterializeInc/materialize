// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use bincode::Options;
use mz_ore::metric;
use mz_ore::metrics::{DeregisterOnDropVec, MetricVecExt, MetricsRegistry};
use mz_rocksdb::config::SharedWriteBufferManager;
use mz_rocksdb::{
    InstanceOptions, KeyUpdate, RocksDBConfig, RocksDBInstance, RocksDBInstanceMetrics,
    RocksDBSharedMetrics, StubMergeOperator, ValueIterator,
};
use mz_rocksdb_types::RocksDBTuningParameters;
use prometheus::{HistogramOpts, HistogramVec, IntCounterVec};
use rocksdb::DB;

// Same type as mz_rocksdb::Diff, but it's private.
type Diff = mz_ore::Overflowing<i64>;

fn shared_metrics_for_tests() -> Result<Box<RocksDBSharedMetrics>, anyhow::Error> {
    let fake_hist_vec =
        HistogramVec::new(HistogramOpts::new("fake", "fake_help"), &["fake_label"])?;

    Ok(Box::new(RocksDBSharedMetrics {
        multi_get_latency: fake_hist_vec.get_delete_on_drop_metric(vec!["one".to_string()]),
        multi_put_latency: fake_hist_vec.get_delete_on_drop_metric(vec!["four".to_string()]),
    }))
}

fn instance_metrics_for_tests() -> Result<Box<RocksDBInstanceMetrics>, anyhow::Error> {
    let face_counter_vec: DeregisterOnDropVec<IntCounterVec> =
        MetricsRegistry::new().register(metric!(
            name: "fake_counter",
            help: "fake_help",
            var_labels: ["fake_label"],
        ));

    Ok(Box::new(RocksDBInstanceMetrics {
        multi_get_size: face_counter_vec.get_deregister_on_drop_metric(vec!["two".to_string()]),
        multi_get_result_count: face_counter_vec
            .get_deregister_on_drop_metric(vec!["three".to_string()]),
        multi_get_result_bytes: face_counter_vec
            .get_deregister_on_drop_metric(vec!["four".to_string()]),
        multi_get_count: face_counter_vec.get_deregister_on_drop_metric(vec!["five".to_string()]),
        multi_put_count: face_counter_vec.get_deregister_on_drop_metric(vec!["six".to_string()]),
        multi_put_size: face_counter_vec.get_deregister_on_drop_metric(vec!["seven".to_string()]),
    }))
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rocksdb_create_default_env` on OS `linux`
async fn basic() -> Result<(), anyhow::Error> {
    // If the test aborts, this may not be cleaned up.
    let t = tempfile::tempdir()?;

    let mut instance = RocksDBInstance::<String, String>::new(
        t.path(),
        InstanceOptions::<bincode::DefaultOptions, String, StubMergeOperator<String>>::new(
            rocksdb::Env::new()?,
            2,
            None,
            bincode::DefaultOptions::new(),
        ),
        RocksDBConfig::new(Default::default(), None),
        shared_metrics_for_tests()?,
        instance_metrics_for_tests()?,
    )?;

    let mut ret = vec![Default::default(); 1];
    instance
        .multi_get(vec!["one".to_string()], ret.iter_mut(), |value| value)
        .await?;

    assert_eq!(
        ret.into_iter()
            .map(|v| v.map(|v| v.value))
            .collect::<Vec<_>>(),
        vec![None]
    );

    instance
        .multi_update(vec![
            ("one".to_string(), KeyUpdate::Put("onev".to_string()), None),
            // Deleting a non-existent key shouldn't do anything
            ("two".to_string(), KeyUpdate::Delete, None),
        ])
        .await?;

    let mut ret = vec![Default::default(); 2];
    instance
        .multi_get(
            vec!["one".to_string(), "two".to_string()],
            ret.iter_mut(),
            |value| value,
        )
        .await?;

    assert_eq!(
        ret.into_iter()
            .map(|v| v.map(|v| v.value))
            .collect::<Vec<_>>(),
        vec![Some("onev".to_string()), None]
    );

    instance
        .multi_update(vec![
            // Double-writing a key should keep the last one.
            ("two".to_string(), KeyUpdate::Put("twov1".to_string()), None),
            ("two".to_string(), KeyUpdate::Put("twov2".to_string()), None),
        ])
        .await?;

    let mut ret = vec![Default::default(); 2];
    instance
        .multi_get(
            vec!["one".to_string(), "two".to_string()],
            ret.iter_mut(),
            |value| value,
        )
        .await?;

    assert_eq!(
        ret.into_iter()
            .map(|v| v.map(|v| v.value))
            .collect::<Vec<_>>(),
        vec![Some("onev".to_string()), Some("twov2".to_string())]
    );

    instance.close().await?;

    Ok(())
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rocksdb_create_default_env` on OS `linux`
async fn associative_merge_operator_test() -> Result<(), anyhow::Error> {
    // If the test aborts, this may not be cleaned up.
    let t = tempfile::tempdir()?;

    // A simple merge operator that adds all merge values to the existing key
    // value, if any.
    fn merge(_key: &[u8], operands: ValueIterator<bincode::DefaultOptions, u32>) -> u32 {
        let mut val = 0;

        for op in operands {
            val += op;
        }
        val
    }

    let static_options = InstanceOptions::new(
        rocksdb::Env::new()?,
        2,
        Some(("test".to_string(), merge)),
        bincode::DefaultOptions::new(),
    );

    let mut instance = RocksDBInstance::<String, u32>::new(
        t.path(),
        static_options,
        RocksDBConfig::new(Default::default(), None),
        shared_metrics_for_tests()?,
        instance_metrics_for_tests()?,
    )?;

    let mut rolling_sum = 0;
    let key = "a".to_string();

    // Send a bunch of merge operations to the key, each merge transaction
    // should add 25 million to the key value
    for _ in 1..100 {
        let merges = vec![5u32, 5_000_000];
        rolling_sum += merges.iter().sum::<u32>();

        instance
            .multi_update(
                merges
                    .into_iter()
                    .map(|v| (key.clone(), KeyUpdate::Merge(v), Some(Diff::ONE))),
            )
            .await?;
    }

    // Validate the Get operation returns the correct sum
    let mut ret = vec![Default::default(); 1];
    instance
        .multi_get(vec![key.clone()], ret.iter_mut(), |value| value)
        .await?;
    assert_eq!(
        ret.into_iter()
            .map(|v| v.map(|v| v.value))
            .collect::<Vec<_>>(),
        vec![Some(rolling_sum)]
    );

    // Send more merge operations, this time setting the value using a Put operation
    // in between merges every few operations (but not the last few)
    for i in 1..100 {
        let merges = vec![5u32, 5_000_000];
        rolling_sum += merges.iter().sum::<u32>();

        instance
            .multi_update(
                merges
                    .into_iter()
                    .map(|v| (key.clone(), KeyUpdate::Merge(v), Some(Diff::ONE))),
            )
            .await?;

        if i % 7 == 0 {
            rolling_sum += 3;
            instance
                .multi_update(vec![(key.clone(), KeyUpdate::Put(rolling_sum), None)])
                .await?;
        }
    }

    // Validate the Get operation returns the correct sum
    let mut ret = vec![Default::default(); 1];
    instance
        .multi_get(vec![key.clone()], ret.iter_mut(), |value| value)
        .await?;
    assert_eq!(
        ret.into_iter()
            .map(|v| v.map(|v| v.value))
            .collect::<Vec<_>>(),
        vec![Some(rolling_sum)]
    );

    // Send more merge operations, this time compacting between operations
    for _ in 1..100 {
        let merges = vec![5u32, 5_000_000];
        rolling_sum += merges.iter().sum::<u32>();

        instance
            .multi_update(
                merges
                    .into_iter()
                    .map(|v| (key.clone(), KeyUpdate::Merge(v), Some(Diff::ONE))),
            )
            .await?;

        instance.manual_compaction().await?;
    }

    // Validate the Get operation returns the correct sum
    let mut ret = vec![Default::default(); 1];
    instance
        .multi_get(vec![key.clone()], ret.iter_mut(), |value| value)
        .await?;
    assert_eq!(
        ret.into_iter()
            .map(|v| v.map(|v| v.value))
            .collect::<Vec<_>>(),
        vec![Some(rolling_sum)]
    );

    instance.close().await?;

    Ok(())
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rocksdb_create_default_env` on OS `linux`
async fn update_operation_stats_test() -> Result<(), anyhow::Error> {
    // If the test aborts, this may not be cleaned up.
    let t = tempfile::tempdir()?;

    let mut instance = RocksDBInstance::<String, String>::new(
        t.path().join("5").as_path(),
        InstanceOptions::<bincode::DefaultOptions, String, StubMergeOperator<String>>::new(
            rocksdb::Env::new()?,
            2,
            None,
            bincode::DefaultOptions::new(),
        ),
        RocksDBConfig::new(Default::default(), None),
        shared_metrics_for_tests()?,
        instance_metrics_for_tests()?,
    )?;

    let stats = instance
        .multi_update(vec![
            (
                "two".to_string(),
                KeyUpdate::Put("twov1".to_string()),
                Some(Diff::ONE),
            ),
            (
                "two".to_string(),
                KeyUpdate::Put("twov1".to_string()),
                Some(Diff::MINUS_ONE),
            ),
            (
                "two".to_string(),
                KeyUpdate::Put("twov2".to_string()),
                Some(Diff::ONE),
            ),
        ])
        .await?;
    assert_eq!(stats.processed_updates, 3);
    assert_eq!(
        Diff::try_from(stats.size_written).unwrap(),
        Diff::from(3) * stats.size_diff.unwrap()
    );

    instance.close().await?;

    Ok(())
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rocksdb_create_default_env` on OS `linux`
async fn shared_write_buffer_manager() -> Result<(), anyhow::Error> {
    // If the test aborts, this may not be cleaned up.
    let t = tempfile::tempdir()?;

    let write_buffer_memory_bytes = 10000;

    let shared_write_buffer_manager: SharedWriteBufferManager = SharedWriteBufferManager::default();
    let mut tuning_parameters: RocksDBTuningParameters = RocksDBTuningParameters {
        write_buffer_manager_memory_bytes: Some(write_buffer_memory_bytes),
        ..Default::default()
    };
    let mut rocksdb_config = RocksDBConfig::new(shared_write_buffer_manager.clone(), None);
    rocksdb_config.apply(tuning_parameters.clone());

    let instance1 = RocksDBInstance::<String, String>::new(
        t.path().join("1").as_path(),
        InstanceOptions::<bincode::DefaultOptions, String, StubMergeOperator<String>>::new(
            rocksdb::Env::new()?,
            2,
            None,
            bincode::DefaultOptions::new(),
        ),
        rocksdb_config.clone(),
        shared_metrics_for_tests()?,
        instance_metrics_for_tests()?,
    )?;

    // this is a no-op, but it won't return until instance1 has started
    instance1.manual_compaction().await?;

    {
        // Arc will be dropped by the end of this scope
        let buf = shared_write_buffer_manager.get().unwrap();
        assert!(buf.enabled());
        assert_eq!(write_buffer_memory_bytes, buf.get_buffer_size());
    }

    let updated_bytes = 20000;
    tuning_parameters.write_buffer_manager_memory_bytes = Some(updated_bytes);
    rocksdb_config.apply(tuning_parameters);

    let instance2 = RocksDBInstance::<String, String>::new(
        t.path().join("2").as_path(),
        InstanceOptions::<bincode::DefaultOptions, String, StubMergeOperator<String>>::new(
            rocksdb::Env::new()?,
            2,
            None,
            bincode::DefaultOptions::new(),
        ),
        rocksdb_config.clone(),
        shared_metrics_for_tests()?,
        instance_metrics_for_tests()?,
    )?;

    // this is a no-op, but it won't return until instance2 has started
    instance2.manual_compaction().await?;

    instance1.close().await?;
    // The shared write buffer manager should still have a reference
    // since instance2 is still active and should be using existing write_buffer_manager
    assert!(shared_write_buffer_manager.get().is_some());
    {
        let buf = shared_write_buffer_manager.get().unwrap();
        assert!(buf.enabled());
        assert_eq!(write_buffer_memory_bytes, buf.get_buffer_size());
    }

    instance2.close().await?;
    // After both the instances are closed, the shared write buffer manager
    // should now be cleaned up
    assert!(shared_write_buffer_manager.get().is_none());

    let instance3 = RocksDBInstance::<String, String>::new(
        t.path().join("3").as_path(),
        InstanceOptions::<bincode::DefaultOptions, String, StubMergeOperator<String>>::new(
            rocksdb::Env::new()?,
            2,
            None,
            bincode::DefaultOptions::new(),
        ),
        rocksdb_config,
        shared_metrics_for_tests()?,
        instance_metrics_for_tests()?,
    )?;

    // this is a no-op, but it won't return until instance3 has started
    instance3.manual_compaction().await?;

    {
        let buf = shared_write_buffer_manager.get().unwrap();
        assert!(buf.enabled());
        // The new instance will now use the updated write buffer manager
        assert_eq!(updated_bytes, buf.get_buffer_size());
    }

    instance3.close().await?;
    assert!(shared_write_buffer_manager.get().is_none());

    Ok(())
}

/// Regression test for stale state leaking across instances in an in-memory
/// `Env`. When an instance is closed and another opens the same path in the
/// same in-memory `Env`, cleanup must destroy state inside that `Env`, host
/// filesystem checks and default-`Env` destroys do not see it. The second
/// instance must start empty.
#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rocksdb_create_mem_env` on OS `linux`
async fn mem_env_cleanup_on_reopen() -> Result<(), anyhow::Error> {
    let mem_env = rocksdb::Env::mem_env()?;
    // A path that does not initially exist on the host filesystem, so cleanup
    // cannot rely on host filesystem state.
    let t = tempfile::tempdir()?;
    let instance_path = t.path().join("does-not-exist-on-host").join("instance");

    let open = || {
        RocksDBInstance::<String, String>::new(
            &instance_path,
            InstanceOptions::<bincode::DefaultOptions, String, StubMergeOperator<String>>::new(
                mem_env.clone(),
                2,
                None,
                bincode::DefaultOptions::new(),
            ),
            RocksDBConfig::new(Default::default(), None),
            shared_metrics_for_tests().unwrap(),
            instance_metrics_for_tests().unwrap(),
        )
    };

    // First instance: write a key, then close, which runs shutdown cleanup.
    let mut instance = open()?;
    instance
        .multi_update(vec![(
            "k".to_string(),
            KeyUpdate::Put("stale".to_string()),
            None,
        )])
        .await?;
    instance.close().await?;

    // Second instance: same `Env`, same path, mirroring an in-process restart.
    let mut instance = open()?;
    let mut ret = vec![Default::default(); 1];
    instance
        .multi_get(vec!["k".to_string()], ret.iter_mut(), |value| value)
        .await?;
    let got = ret.into_iter().next().unwrap().map(|v| v.value);
    instance.close().await?;

    assert_eq!(got, None, "stale state survived cleanup and reopen");

    Ok(())
}

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rocksdb_create_default_env` on OS `linux`
async fn zero_cleanup_tries_still_cleans_up() -> Result<(), anyhow::Error> {
    let t = tempfile::tempdir()?;

    // State that a crashed predecessor left behind. Only the cleanup on
    // creation removes it, because no shutdown cleanup ran.
    {
        let db = DB::open_default(t.path())?;
        db.put("k", bincode::DefaultOptions::new().serialize("stale")?)?;
    }

    let mut instance = RocksDBInstance::<String, String>::new(
        t.path(),
        InstanceOptions::<bincode::DefaultOptions, String, StubMergeOperator<String>>::new(
            rocksdb::Env::new()?,
            0,
            None,
            bincode::DefaultOptions::new(),
        ),
        RocksDBConfig::new(Default::default(), None),
        shared_metrics_for_tests()?,
        instance_metrics_for_tests()?,
    )?;

    let mut ret = vec![Default::default(); 1];
    instance
        .multi_get(vec!["k".to_string()], ret.iter_mut(), |value| value)
        .await?;
    let got = ret.into_iter().next().unwrap().map(|v| v.value);
    instance.close().await?;

    assert_eq!(got, None, "stale state survived cleanup with zero tries");

    Ok(())
}

/// A small validation test; Ensure that if a directory is empty, we don't fail to destroy.
#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rocksdb_create_default_env` on OS `linux`
async fn destroy() -> Result<(), anyhow::Error> {
    let t = tempfile::tempdir()?;
    DB::destroy(&Default::default(), t.path())?;
    Ok(())
}
