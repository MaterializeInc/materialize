# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.
from textwrap import dedent

from materialize.checks.actions import Testdrive
from materialize.checks.checks import Check, externally_idempotent

# The first version that does not declare the key columns as a unique key, as
# `mz_version_num()` reports it. The bootstrap schema evolution in
# `Coordinator::bootstrap_storage_collections` is removed when this guard is.
FIRST_FIXED_VERSION = 2605700

SCHEMAS = dedent("""
    $ set include-key-none-keyschema={
        "type": "record",
        "name": "Key",
        "fields": [
            {"name": "k", "type": "long"}
        ]
      }

    $ set include-key-none-schema={
        "type": "record",
        "name": "row",
        "fields": [
            {"name": "v", "type": "long"}
        ]
      }
    """)


@externally_idempotent(False)
class KafkaIncludeKeyEnvelopeNone(Check):
    """An unnamed included key under ENVELOPE NONE, with keys that repeat.

    Versions before FIRST_FIXED_VERSION declared the key columns as a unique
    key of the relation, which made the results of DISTINCT and GROUP BY on
    them wrong and is part of the schema registered for the shard. The
    assertions that depend on the key being gone are guarded by version,
    because some scenarios validate on the base version.
    """

    def initialize(self) -> Testdrive:
        return Testdrive(SCHEMAS + dedent(f"""
                $ kafka-create-topic topic=include-key-none partitions=1

                $ kafka-ingest format=avro key-format=avro topic=include-key-none key-schema=${{include-key-none-keyschema}} schema=${{include-key-none-schema}}
                {{"k": 1}} {{"v": 10}}
                {{"k": 1}} {{"v": 11}}

                > CREATE SOURCE include_key_none_src1
                  FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-include-key-none-${{testdrive.seed}}')
                > CREATE TABLE include_key_none_tbl1 FROM SOURCE include_key_none_src1 (REFERENCE "testdrive-include-key-none-${{testdrive.seed}}")
                  KEY FORMAT AVRO USING SCHEMA '${{include-key-none-keyschema}}'
                  VALUE FORMAT AVRO USING SCHEMA '${{include-key-none-schema}}'
                  INCLUDE KEY
                  ENVELOPE NONE

                > CREATE SOURCE include_key_none_old_syntax
                  FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-include-key-none-${{testdrive.seed}}')
                  KEY FORMAT AVRO USING SCHEMA '${{include-key-none-keyschema}}'
                  VALUE FORMAT AVRO USING SCHEMA '${{include-key-none-schema}}'
                  INCLUDE KEY
                  ENVELOPE NONE

                > CREATE MATERIALIZED VIEW include_key_none_copy1 AS
                  SELECT * FROM include_key_none_tbl1

                > CREATE MATERIALIZED VIEW include_key_none_counts1 AS
                  SELECT k, count(*) AS c FROM include_key_none_tbl1 GROUP BY k

                > CREATE MATERIALIZED VIEW include_key_none_old_syntax_counts AS
                  SELECT k, count(*) AS c FROM include_key_none_old_syntax GROUP BY k

                > CREATE DEFAULT INDEX ON include_key_none_tbl1

                # The declared key let the optimizer prove that this left join
                # always matches, which made `c` non-nullable.
                > CREATE MATERIALIZED VIEW include_key_none_left_join AS
                  SELECT a.k, a.v, b.c
                  FROM (SELECT * FROM include_key_none_tbl1 WHERE k IS NOT NULL) a
                  LEFT JOIN (SELECT k, count(*) AS c FROM include_key_none_tbl1 GROUP BY k) b USING (k)

                # A sink created before the fix validated its key against the
                # key that the relation no longer declares, and has to keep
                # booting. Fixed versions reject that statement.
                >[version<{FIRST_FIXED_VERSION}] CREATE SINK include_key_none_sink FROM include_key_none_tbl1
                  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-include-key-none-sink-${{testdrive.seed}}')
                  KEY (k)
                  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
                  ENVELOPE UPSERT

                >[version>={FIRST_FIXED_VERSION}] CREATE SINK include_key_none_sink FROM include_key_none_tbl1
                  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-include-key-none-sink-${{testdrive.seed}}')
                  KEY (k) NOT ENFORCED
                  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
                  ENVELOPE UPSERT
                """))

    def manipulate(self) -> list[Testdrive]:
        return [
            Testdrive(SCHEMAS + dedent(s))
            for s in [
                """
                $ kafka-ingest format=avro key-format=avro topic=include-key-none key-schema=${include-key-none-keyschema} schema=${include-key-none-schema}
                {"k": 2} {"v": 20}
                {"k": 2} {"v": 21}

                > CREATE SOURCE include_key_none_src2
                  FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-include-key-none-${testdrive.seed}')
                > CREATE TABLE include_key_none_tbl2 FROM SOURCE include_key_none_src2 (REFERENCE "testdrive-include-key-none-${testdrive.seed}")
                  KEY FORMAT AVRO USING SCHEMA '${include-key-none-keyschema}'
                  VALUE FORMAT AVRO USING SCHEMA '${include-key-none-schema}'
                  INCLUDE KEY
                  ENVELOPE NONE

                > CREATE MATERIALIZED VIEW include_key_none_counts2 AS
                  SELECT k, count(*) AS c FROM include_key_none_tbl2 GROUP BY k
                """,
                """
                $ kafka-ingest format=avro key-format=avro topic=include-key-none key-schema=${include-key-none-keyschema} schema=${include-key-none-schema}
                {"k": 3} {"v": 30}
                {"k": 3} {"v": 31}

                > CREATE MATERIALIZED VIEW include_key_none_counts3 AS
                  SELECT k, count(*) AS c FROM include_key_none_tbl2 GROUP BY k
                """,
            ]
        ]

    def validate(self) -> Testdrive:
        fixed = f"[version>={FIRST_FIXED_VERSION}]"
        return Testdrive(dedent(f"""
                > SELECT k, v FROM include_key_none_tbl1
                1 10
                1 11
                2 20
                2 21
                3 30
                3 31

                > SELECT k, v FROM include_key_none_tbl2
                1 10
                1 11
                2 20
                2 21
                3 30
                3 31

                > SELECT k, v FROM include_key_none_old_syntax
                1 10
                1 11
                2 20
                2 21
                3 30
                3 31

                > SELECT k, v FROM include_key_none_copy1
                1 10
                1 11
                2 20
                2 21
                3 30
                3 31

                # Before the fix, the number of rows depends on how the
                # optimizer used the declared key.
                > SELECT min(k), max(k), min(v), max(v) FROM include_key_none_left_join
                1 3 10 31

                >{fixed} SELECT k, v, c FROM include_key_none_left_join
                1 10 2
                1 11 2
                2 20 2
                2 21 2
                3 30 2
                3 31 2

                > SELECT status FROM mz_internal.mz_sink_statuses WHERE name = 'include_key_none_sink'
                running

                >{fixed} SELECT DISTINCT k FROM include_key_none_tbl1
                1
                2
                3

                >{fixed} SELECT DISTINCT k FROM include_key_none_old_syntax
                1
                2
                3

                >{fixed} SELECT * FROM include_key_none_counts1
                1 2
                2 2
                3 2

                >{fixed} SELECT * FROM include_key_none_old_syntax_counts
                1 2
                2 2
                3 2

                >{fixed} SELECT * FROM include_key_none_counts2
                1 2
                2 2
                3 2

                >{fixed} SELECT * FROM include_key_none_counts3
                1 2
                2 2
                3 2

                # New statements enforce the key, so a sink whose key was
                # accepted before the fix cannot move to a relation that does
                # not declare it.
                $ skip-if
                SELECT mz_version_num() < {FIRST_FIXED_VERSION} OR (SELECT create_sql LIKE '%NOT ENFORCED%' FROM mz_sinks WHERE name = 'include_key_none_sink')

                ! ALTER SINK include_key_none_sink SET FROM include_key_none_tbl2
                contains:upsert key could not be validated as unique

                $ skip-end
                """))
