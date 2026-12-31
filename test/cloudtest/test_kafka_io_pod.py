# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Development-only test of the Kafka I/O pod boundary."""

import tempfile
from pathlib import Path
from textwrap import dedent

import pytest
import yaml

from materialize.cloudtest.app.materialize_application import MaterializeApplication


def test_kafka_io_pod(mz: MaterializeApplication) -> None:
    """Ingest through the worker, lose it, then resume without duplicates."""
    if not mz.kafka_io_test:
        pytest.skip("requires --kafka-io-pod")
    manifest = mz.mz_root / "misc/kafka-io-prototype/kubernetes.yaml"
    resources = list(yaml.safe_load_all(manifest.read_text()))
    deployment, _, policy = resources
    pod = deployment["spec"]["template"]["spec"]
    pod.pop("nodeSelector")
    container = pod["containers"][0]
    container["image"] = mz.environmentd.image("persistd", release_mode=mz.release_mode)
    container["imagePullPolicy"] = "IfNotPresent"
    for env in container["env"]:
        if env["name"] == "MZ_KAFKA_IO_BROKERS":
            env["value"] = mz.testdrive.kafka_addr
    policy["spec"]["egress"][0]["to"][0]["podSelector"]["matchLabels"]["app"] = (
        "redpanda"
    )
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "kafkad.yaml"
        path.write_text(yaml.safe_dump_all(resources))
        mz.kubectl("apply", "-f", str(path))
    try:
        mz.kubectl("rollout", "status", "deployment/kafkad", "--timeout=120s")
        cluster_id = mz.get_cluster_id("quickstart")
        endpoint = mz.get_pod_value(
            cluster_id,
            '{.items[*].spec.containers[*].env[?(@.name=="MZ_KAFKA_IO_ENDPOINT")].value}',
        ).strip()
        assert endpoint == "kafkad:19747", f"Unexpected Kafka I/O endpoint: {endpoint!r}"
        seed = 98123
        mz.testdrive.run(
            input=dedent("""
                $ kafka-create-topic topic=io-prototype partitions=2

                $ kafka-ingest format=bytes topic=io-prototype repeat=1000
                before-${kafka-ingest.iteration}

                > CREATE CONNECTION io_conn TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT);

                > BEGIN
                > CREATE SOURCE io_src IN CLUSTER quickstart FROM KAFKA CONNECTION io_conn (TOPIC 'testdrive-io-prototype-${testdrive.seed}');
                > CREATE TABLE io_tbl FROM SOURCE io_src (REFERENCE "testdrive-io-prototype-${testdrive.seed}") FORMAT BYTES ENVELOPE NONE;
                > COMMIT

                > SELECT count(*), count(DISTINCT data) FROM io_tbl
                1000 1000

                > SELECT count(*) FROM mz_internal.mz_source_status_history h
                  JOIN mz_objects o ON h.source_id = o.id
                  WHERE o.name IN ('io_src', 'io_tbl') AND h.error LIKE '%Kafka I/O%';
                0
                """),
            seed=seed,
        )
        # A halting error can be superseded by a starting status during a
        # retry. Require a new recorded RPC error while the worker is absent
        # to distinguish remote consumption from accidental native fallback.
        worker_name = mz.kubectl(
            "get", "pod", "-l", "app=kafkad", "-o", "jsonpath={.items[0].metadata.name}"
        ).strip()
        mz.kubectl("scale", "deployment/kafkad", "--replicas=0")
        mz.kubectl("wait", "--for=delete", f"pod/{worker_name}", "--timeout=120s")
        mz.testdrive.run(
            input=dedent("""
                > SELECT count(*) > 0 FROM mz_internal.mz_source_status_history h
                  JOIN mz_objects o ON h.source_id = o.id
                  WHERE o.name IN ('io_src', 'io_tbl') AND h.error LIKE '%Kafka I/O%';
                true

                $ kafka-ingest format=bytes topic=io-prototype repeat=1000
                during-${kafka-ingest.iteration}
                """),
            seed=seed,
            no_reset=True,
        )
        mz.kubectl("scale", "deployment/kafkad", "--replicas=1")
        mz.kubectl("rollout", "status", "deployment/kafkad", "--timeout=120s")
        mz.testdrive.run(
            input=dedent("""
                > SELECT count(*), count(DISTINCT data) FROM io_tbl
                2000 2000

                $ kafka-ingest format=bytes topic=io-prototype repeat=1000
                after-${kafka-ingest.iteration}

                > SELECT count(*), count(DISTINCT data) FROM io_tbl
                3000 3000

                > SELECT count(*) FROM io_tbl
                  WHERE convert_from(data, 'utf8') NOT IN (
                    SELECT phase || '-' || i::text
                    FROM (VALUES ('before'), ('during'), ('after')) AS phases(phase),
                         generate_series(0, 999) AS iterations(i)
                  )
                0
                """),
            seed=seed,
            no_reset=True,
        )
    finally:
        mz.kubectl(
            "delete",
            "deployment/kafkad",
            "service/kafkad",
            "networkpolicy/kafkad-isolation",
            "--ignore-not-found=true",
        )
