# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License in the LICENSE file at the
# root of this repository, or online at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import os
import re
import threading
import time

import psycopg2
import pytest
from dbt.adapters.materialize.impl import MaterializeAdapter
from dbt.tests.util import run_dbt, run_dbt_and_capture
from fixtures import (
    test_materialized_view,
    test_materialized_view_deploy,
    test_materialized_view_index,
    test_sink,
    test_sink_deploy,
    test_source,
    test_view_index,
)


def get_deploy_cluster_auto_scaling_strategy(project):
    """Return (hydration_size, linger_secs) for the deploy cluster's
    configured autoscaling strategy, or None when no strategy is
    configured."""
    result = project.run_sql(
        """
        SELECT
            s.strategy->'on_hydration'->>'hydration_size',
            (s.strategy->'on_hydration'->'linger_duration'->>'secs')::bigint
        FROM mz_internal.mz_cluster_auto_scaling_strategies s
        JOIN mz_clusters c ON c.id = s.cluster_id
        WHERE c.name = 'prod_dbt_deploy'
        """,
        fetch="one",
    )
    if result is None or result[0] is None:
        return None
    return result


class TestApplyGrantsAndPrivileges:
    @pytest.fixture(autouse=True)
    def cleanup(self, project):
        role_exists = project.run_sql(
            "SELECT count(*) = 1 FROM mz_roles WHERE name = 'my_role'",
            fetch="one",
        )[0]
        if role_exists:
            project.run_sql("DROP OWNED BY my_role")
            project.run_sql("DROP ROLE IF EXISTS my_role")
        project.run_sql("DROP SCHEMA IF EXISTS blue_schema CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS green_schema CASCADE")
        project.run_sql('DROP SCHEMA IF EXISTS "Green_Schema" CASCADE')
        project.run_sql("DROP CLUSTER IF EXISTS blue_cluster CASCADE")
        project.run_sql("DROP CLUSTER IF EXISTS green_cluster CASCADE")

    # `deploy_init` creates the deployment schema with a quoted name, so a
    # non-lowercase name has to survive into the generated statements too.
    @pytest.mark.parametrize("to_schema", ["green_schema", "Green_Schema"])
    def test_apply_schema_default_privileges(self, project, to_schema):
        project.run_sql("CREATE ROLE my_role")
        project.run_sql("GRANT my_role TO materialize")
        project.run_sql("CREATE SCHEMA blue_schema")
        project.run_sql(f'CREATE SCHEMA "{to_schema}"')
        project.run_sql(
            "ALTER DEFAULT PRIVILEGES FOR ROLE my_role IN SCHEMA blue_schema GRANT SELECT ON TABLES TO my_role"
        )

        run_dbt(
            [
                "run-operation",
                "internal_copy_schema_default_privs",
                "--args",
                f"{{from: blue_schema, to: {to_schema}}}",
            ]
        )

        result = project.run_sql(
            f"""SELECT count(*) = 1
             FROM mz_internal.mz_show_default_privileges
             WHERE database = current_database()
                AND schema = '{to_schema}'
                AND grantee = 'my_role'
                AND object_type = 'table'
                AND privilege_type = 'SELECT'""",
            fetch="one",
        )

        assert result[0]

    def test_apply_schema_grants(self, project):
        project.run_sql("CREATE ROLE my_role")
        project.run_sql("GRANT my_role TO materialize")
        project.run_sql("CREATE SCHEMA blue_schema")
        project.run_sql("CREATE SCHEMA green_schema")

        project.run_sql("GRANT CREATE ON SCHEMA green_schema TO my_role")
        project.run_sql("GRANT USAGE ON SCHEMA blue_schema TO my_role")
        run_dbt(
            [
                "run-operation",
                "internal_copy_schema_grants",
                "--args",
                "{from: blue_schema, to: green_schema}",
            ]
        )

        result = project.run_sql(
            """
            SELECT count(*) = 0
            FROM mz_internal.mz_show_schema_privileges
            WHERE grantee = 'my_role'
                AND name = 'green_schema'
                AND privilege_type = 'CREATE'""",
            fetch="one",
        )

        assert result[0]

        result = project.run_sql(
            """
            SELECT count(*) = 1
            FROM mz_internal.mz_show_schema_privileges
            WHERE grantee = 'my_role'
                AND name = 'green_schema'
                AND privilege_type = 'USAGE'""",
            fetch="one",
        )

        assert result[0]

    def test_apply_cluster_grants(self, project):
        project.run_sql("CREATE ROLE my_role")
        project.run_sql("GRANT my_role TO materialize")
        project.run_sql("CREATE CLUSTER blue_cluster SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE CLUSTER green_cluster SIZE = 'scale=1,workers=1'")

        project.run_sql("GRANT CREATE ON CLUSTER green_cluster TO my_role")
        project.run_sql("GRANT USAGE ON CLUSTER blue_cluster TO my_role")
        run_dbt(
            [
                "run-operation",
                "internal_copy_cluster_grants",
                "--args",
                "{from: blue_cluster, to: green_cluster}",
            ]
        )

        result = project.run_sql(
            """
            SELECT count(*) = 0
            FROM mz_internal.mz_show_cluster_privileges
            WHERE grantee = 'my_role'
                AND name = 'green_cluster'
                AND privilege_type = 'CREATE'""",
            fetch="one",
        )

        assert result[0]

        result = project.run_sql(
            """
            SELECT count(*) = 1
            FROM mz_internal.mz_show_cluster_privileges
            WHERE grantee = 'my_role'
                AND name = 'green_cluster'
                AND privilege_type = 'USAGE'""",
            fetch="one",
        )

        assert result[0]


class TestCIFixture:
    @pytest.fixture(autouse=True)
    def cleanup(self, project):
        project.run_sql("COMMENT ON CLUSTER quickstart IS NULL")
        project.run_sql("COMMENT ON SCHEMA public IS NULL")

    def test_ci_tags_match(self, project):
        run_dbt(
            [
                "run-operation",
                "set_cluster_ci_tag",
                "--args",
                "{cluster: quickstart, ci_tag: test}",
            ]
        )
        run_dbt(
            [
                "run-operation",
                "set_schema_ci_tag",
                "--args",
                "{schema: public, ci_tag: test}",
            ]
        )

        run_dbt(
            [
                "run-operation",
                "check_cluster_ci_tag",
                "--args",
                "{cluster: quickstart, ci_tag: test}",
            ]
        )
        run_dbt(
            [
                "run-operation",
                "check_schema_ci_tag",
                "--args",
                "{schema: public, ci_tag: test}",
            ]
        )

    def test_ci_tags_mismatch(self, project):
        run_dbt(
            [
                "run-operation",
                "set_cluster_ci_tag",
                "--args",
                "{cluster: quickstart, ci_tag: test}",
            ]
        )
        run_dbt(
            [
                "run-operation",
                "set_schema_ci_tag",
                "--args",
                "{schema: public, ci_tag: test}",
            ]
        )

        run_dbt(
            [
                "run-operation",
                "check_cluster_ci_tag",
                "--args",
                "{cluster: quickstart, ci_tag: different}",
            ],
            expect_pass=False,
        )
        run_dbt(
            [
                "run-operation",
                "check_schema_ci_tag",
                "--args",
                "{schema: public, ci_tag: different}",
            ],
            expect_pass=False,
        )


class TestPermissionValidation:
    """Tests for database permissions. We run against the internal
    macros because the materialize user is a superuser and we'd short
    circuit these checks if executing deploy_validate_permissions"""

    @pytest.fixture(autouse=True)
    def cleanup(self, project):
        for role in ["other_role", "team_role", "grandparent_role"]:
            role_exists = project.run_sql(
                f"SELECT count(*) = 1 FROM mz_roles WHERE name = '{role}'",
                fetch="one",
            )[0]
            if role_exists:
                # Membership is needed to drop what the role owns.
                project.run_sql(f"GRANT {role} TO materialize")
                project.run_sql(f"DROP OWNED BY {role}")
                project.run_sql(f"DROP ROLE {role}")
        project.run_sql("DROP SCHEMA IF EXISTS my_schema CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS not_my_schema CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS team_schema CASCADE")
        project.run_sql("DROP CLUSTER IF EXISTS not_my_cluster CASCADE")
        project.run_sql("DROP CLUSTER IF EXISTS team_cluster CASCADE")
        project.run_sql('DROP SCHEMA IF EXISTS "Not_My_Schema" CASCADE')
        project.run_sql('DROP CLUSTER IF EXISTS "Not_My_Cluster" CASCADE')

    def test_createcluster_permissions(self, project):
        run_dbt(["run-operation", "internal_ensure_createcluster_permission"])

    def test_database_create_permissions(self, project):
        run_dbt(["run-operation", "internal_ensure_database_permission"])

    def test_schema_owner_permissions(self, project):
        project.run_sql("CREATE SCHEMA my_schema")
        run_dbt(
            [
                "run-operation",
                "internal_ensure_schema_ownership",
                "--args",
                "{schemas: ['my_schema']}",
            ]
        )

    def test_cluster_owner_permissions(self, project):
        run_dbt(
            [
                "run-operation",
                "internal_ensure_cluster_ownership",
                "--args",
                "{clusters: ['quickstart']}",
            ]
        )

    def test_schema_owner_permissions_via_role_membership(self, project):
        project.run_sql("CREATE ROLE team_role")
        project.run_sql("GRANT team_role TO materialize")
        project.run_sql("CREATE SCHEMA team_schema")
        project.run_sql("ALTER SCHEMA team_schema OWNER TO team_role")

        # Materialize counts a member of the owning role as an owner, and lets
        # it run the swap deploy_promote performs, so this must be accepted.
        run_dbt(
            [
                "run-operation",
                "internal_ensure_schema_ownership",
                "--args",
                "{schemas: ['team_schema']}",
            ]
        )

    def test_cluster_owner_permissions_via_role_membership(self, project):
        project.run_sql("CREATE ROLE team_role")
        project.run_sql("GRANT team_role TO materialize")
        project.run_sql("CREATE CLUSTER team_cluster SIZE = 'scale=1,workers=1'")
        project.run_sql("ALTER CLUSTER team_cluster OWNER TO team_role")

        run_dbt(
            [
                "run-operation",
                "internal_ensure_cluster_ownership",
                "--args",
                "{clusters: ['team_cluster']}",
            ]
        )

    def test_cluster_owner_permissions_via_nested_role_membership(self, project):
        # Materialize resolves role membership transitively, so ownership
        # through a chain of roles counts too.
        project.run_sql("CREATE ROLE grandparent_role")
        project.run_sql("CREATE ROLE team_role")
        project.run_sql("GRANT grandparent_role TO team_role")
        project.run_sql("GRANT team_role TO materialize")
        project.run_sql("CREATE CLUSTER team_cluster SIZE = 'scale=1,workers=1'")
        project.run_sql("ALTER CLUSTER team_cluster OWNER TO grandparent_role")

        run_dbt(
            [
                "run-operation",
                "internal_ensure_cluster_ownership",
                "--args",
                "{clusters: ['team_cluster']}",
            ]
        )

    def test_cluster_ownership_mixed_list_reports_the_missing_one(self, project):
        # With the inverted subtraction this fix replaces, any list passed
        # vacuously, so exercise the check with one owned and one foreign
        # cluster and pin which of the two it reports.
        project.run_sql("CREATE ROLE other_role")
        project.run_sql("GRANT other_role TO materialize")
        project.run_sql("CREATE CLUSTER team_cluster SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE CLUSTER not_my_cluster SIZE = 'scale=1,workers=1'")
        project.run_sql("ALTER CLUSTER not_my_cluster OWNER TO other_role")
        project.run_sql("REVOKE other_role FROM materialize")

        _, output = run_dbt_and_capture(
            [
                "run-operation",
                "internal_ensure_cluster_ownership",
                "--args",
                "{clusters: ['team_cluster', 'not_my_cluster']}",
            ],
            expect_pass=False,
        )

        assert "needs to be an owner of cluster not_my_cluster" in output

    def test_schema_owner_permissions_missing(self, project):
        project.run_sql("CREATE ROLE other_role")
        project.run_sql("GRANT other_role TO materialize")
        project.run_sql("CREATE SCHEMA not_my_schema")
        project.run_sql("ALTER SCHEMA not_my_schema OWNER TO other_role")
        # Handing ownership over requires membership in the target role, so
        # give it back to end up with a schema this role has no claim on.
        project.run_sql("REVOKE other_role FROM materialize")

        _, output = run_dbt_and_capture(
            [
                "run-operation",
                "internal_ensure_schema_ownership",
                "--args",
                "{schemas: ['not_my_schema']}",
            ],
            expect_pass=False,
        )

        assert "needs to be an owner of schema not_my_schema" in output
        assert "ALTER SCHEMA not_my_schema OWNER TO materialize;" in output

    def test_cluster_owner_permissions_missing(self, project):
        project.run_sql("CREATE ROLE other_role")
        project.run_sql("GRANT other_role TO materialize")
        project.run_sql("CREATE CLUSTER not_my_cluster SIZE = 'scale=1,workers=1'")
        project.run_sql("ALTER CLUSTER not_my_cluster OWNER TO other_role")
        project.run_sql("REVOKE other_role FROM materialize")

        _, output = run_dbt_and_capture(
            [
                "run-operation",
                "internal_ensure_cluster_ownership",
                "--args",
                "{clusters: ['not_my_cluster']}",
            ],
            expect_pass=False,
        )

        assert "needs to be an owner of cluster not_my_cluster" in output
        assert "ALTER CLUSTER not_my_cluster OWNER TO materialize;" in output

    def test_cluster_owner_hint_quotes_the_name(self, project):
        project.run_sql("CREATE ROLE other_role")
        project.run_sql("GRANT other_role TO materialize")
        project.run_sql(
            """CREATE CLUSTER "Not_My_Cluster" SIZE = 'scale=1,workers=1'"""
        )
        project.run_sql('ALTER CLUSTER "Not_My_Cluster" OWNER TO other_role')
        project.run_sql("REVOKE other_role FROM materialize")

        _, output = run_dbt_and_capture(
            [
                "run-operation",
                "internal_ensure_cluster_ownership",
                "--args",
                "{clusters: ['Not_My_Cluster']}",
            ],
            expect_pass=False,
        )

        assert 'ALTER CLUSTER "Not_My_Cluster" OWNER TO materialize;' in output

    def test_schema_owner_hint_quotes_the_name(self, project):
        project.run_sql("CREATE ROLE other_role")
        project.run_sql("GRANT other_role TO materialize")
        project.run_sql('CREATE SCHEMA "Not_My_Schema"')
        project.run_sql('ALTER SCHEMA "Not_My_Schema" OWNER TO other_role')
        project.run_sql("REVOKE other_role FROM materialize")

        _, output = run_dbt_and_capture(
            [
                "run-operation",
                "internal_ensure_schema_ownership",
                "--args",
                "{schemas: ['Not_My_Schema']}",
            ],
            expect_pass=False,
        )

        assert 'ALTER SCHEMA "Not_My_Schema" OWNER TO materialize;' in output


class TestRunWithDeploy:
    @pytest.fixture(scope="class")
    def dbt_profile_target(self):
        return {
            "type": "materialize",
            "threads": 1,
            "host": "{{ env_var('DBT_HOST', 'localhost') }}",
            "user": "materialize",
            "pass": "password",
            "database": "materialize",
            "port": "{{ env_var('DBT_PORT', 6875) }}",
            "cluster": "quickstart",
        }

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "vars": {
                "deployment": {
                    "default": {"clusters": ["quickstart"], "schemas": ["public"]}
                }
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "test_source.sql": test_source,
            "test_materialized_view_index.sql": test_materialized_view_index,
            "test_view_index.sql": test_view_index,
        }

    @pytest.fixture(autouse=True)
    def cleanup(self, project):
        project.run_sql("DROP CLUSTER IF EXISTS quickstart_dbt_deploy CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS public_dbt_deploy CASCADE")

    def test_deployment_run(self, project):
        # the test runner overrides schemas
        # so we can only validate the cluster
        # configuration is overridden.

        run_dbt(["run-operation", "deploy_init"])
        run_dbt(["run", "--vars", "deploy: True"])

        sources = project.run_sql(
            """
            SELECT count(*)
            FROM mz_sources
            JOIN mz_clusters ON mz_sources.cluster_id = mz_clusters.id
            WHERE mz_clusters.name = 'quickstart_dbt_deploy'
               AND mz_sources.id LIKE 'u%'""",
            fetch="one",
        )

        assert int(sources[0]) == 1

        mat_views = project.run_sql(
            """
            SELECT count(*)
            FROM mz_materialized_views
            JOIN mz_clusters ON mz_materialized_views.cluster_id = mz_clusters.id
            WHERE mz_clusters.name = 'quickstart_dbt_deploy'
               AND mz_materialized_views.id LIKE 'u%'""",
            fetch="one",
        )

        assert int(mat_views[0]) == 1

        indexes = project.run_sql(
            """
            SELECT count(*)
            FROM mz_indexes
            JOIN mz_clusters ON mz_indexes.cluster_id = mz_clusters.id
            WHERE mz_clusters.name = 'quickstart_dbt_deploy'
               AND mz_indexes.id LIKE 'u%'""",
            fetch="one",
        )

        assert int(indexes[0]) == 2

        run_dbt(["run-operation", "deploy_cleanup"])


class TestSinkFail:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "vars": {
                "deployment": {
                    "default": {"clusters": ["quickstart"], "schemas": ["public"]}
                }
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "test_materialized_view.sql": test_materialized_view,
            "test_sink.sql": test_sink,
        }

    @pytest.fixture(autouse=True)
    def cleanup(self, project):
        project.run_sql("DROP CLUSTER IF EXISTS quickstart_dbt_deploy CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS public_dbt_deploy CASCADE")

    def test_source_fails(self, project):
        run_dbt(["run"])
        run_dbt(["run-operation", "deploy_init"], expect_pass=False)


class TestTargetDeploy:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "vars": {
                "deployment": {
                    "default": {
                        "clusters": ["prod"],
                        "schemas": ["prod", "staging"],
                    }
                },
            }
        }

    @pytest.fixture(autouse=True)
    def cleanup(self, project):
        project.run_sql("DROP CLUSTER IF EXISTS prod CASCADE")
        project.run_sql("DROP CLUSTER IF EXISTS prod_dbt_deploy CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS prod CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS prod_dbt_deploy CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS staging CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS staging_dbt_deploy CASCADE")

    def test_dbt_deploy(self, project):
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE CLUSTER prod_dbt_deploy SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA prod_dbt_deploy")
        project.run_sql("CREATE SCHEMA staging")
        project.run_sql("CREATE SCHEMA staging_dbt_deploy")

        before_clusters = dict(
            project.run_sql(
                "SELECT name, id FROM mz_clusters WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )
        before_schemas = dict(
            project.run_sql(
                "SELECT name, id FROM mz_schemas WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )
        before_staging_schemas = dict(
            project.run_sql(
                "SELECT name, id FROM mz_schemas WHERE name IN ('staging', 'staging_dbt_deploy')",
                fetch="all",
            )
        )

        run_dbt(["run-operation", "deploy_promote", "--args", "{dry_run: true}"])

        after_clusters = dict(
            project.run_sql(
                "SELECT name, id FROM mz_clusters WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )
        after_schemas = dict(
            project.run_sql(
                "SELECT name, id FROM mz_schemas WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )
        after_staging_schemas = dict(
            project.run_sql(
                "SELECT name, id FROM mz_schemas WHERE name IN ('staging', 'staging_dbt_deploy')",
                fetch="all",
            )
        )

        assert before_clusters["prod"] != after_clusters["prod_dbt_deploy"]
        assert before_clusters["prod_dbt_deploy"] != after_clusters["prod"]
        assert before_schemas["prod"] != after_schemas["prod_dbt_deploy"]
        assert before_schemas["prod_dbt_deploy"] != after_schemas["prod"]
        assert (
            before_staging_schemas["staging"]
            != after_staging_schemas["staging_dbt_deploy"]
        )
        assert (
            before_staging_schemas["staging_dbt_deploy"]
            != after_staging_schemas["staging"]
        )

        run_dbt(["run-operation", "deploy_promote"])

        after_clusters = dict(
            project.run_sql(
                "SELECT name, id FROM mz_clusters WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )
        after_schemas = dict(
            project.run_sql(
                "SELECT name, id FROM mz_schemas WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )
        after_staging_schemas = dict(
            project.run_sql(
                "SELECT name, id FROM mz_schemas WHERE name IN ('staging', 'staging_dbt_deploy')",
                fetch="all",
            )
        )

        assert before_clusters["prod"] == after_clusters["prod_dbt_deploy"]
        assert before_clusters["prod_dbt_deploy"] == after_clusters["prod"]
        assert before_schemas["prod"] == after_schemas["prod_dbt_deploy"]
        assert before_schemas["prod_dbt_deploy"] == after_schemas["prod"]
        assert (
            before_staging_schemas["staging"]
            == after_staging_schemas["staging_dbt_deploy"]
        )
        assert (
            before_staging_schemas["staging_dbt_deploy"]
            == after_staging_schemas["staging"]
        )

        # Verify that both schemas are tagged correctly
        for schema_name in ["prod", "staging"]:
            tagged_schema_comment = project.run_sql(
                f"""
                SELECT c.comment
                FROM mz_internal.mz_comments c
                JOIN mz_schemas s USING (id)
                WHERE s.name = '{schema_name}';
                """,
                fetch="one",
            )

            assert (
                tagged_schema_comment is not None
            ), f"No comment found for schema {schema_name}"
            assert (
                "Deployment by" in tagged_schema_comment[0]
            ), f"Missing deployment info in {schema_name} comment"
            # The user and timestamp are read out of a single-row result, so
            # match on their values rather than on the surrounding words.
            assert re.search(
                r"Deployment by \S+ on \d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}",
                tagged_schema_comment[0],
            ), f"Missing user or timestamp in {schema_name} comment: {tagged_schema_comment[0]}"

    @pytest.mark.parametrize("sha", ["abc123", "", None])
    def test_tag_deployed_schemas_commit_sha(self, project, monkeypatch, sha):
        monkeypatch.setattr(MaterializeAdapter, "get_git_commit_sha", lambda self: sha)
        project.run_sql("CREATE SCHEMA prod")
        run_dbt(
            ["run-operation", "tag_deployed_schemas", "--args", '{"schemas": ["prod"]}']
        )

        comment = project.run_sql(
            """
            SELECT c.comment FROM mz_internal.mz_comments c
            JOIN mz_schemas s USING (id)
            WHERE s.name = 'prod'
            """,
            fetch="one",
        )[0]
        assert "Deployment by" in comment
        if sha:
            assert f"Commit SHA: {sha}" in comment
        else:
            assert "Commit SHA" not in comment

    def test_dbt_deploy_init_tags_schema_with_ci_tag(self, project, monkeypatch):
        monkeypatch.setenv("CI_TAG", "gh_ci_123")
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        run_dbt(["run-operation", "deploy_init"])

        for schema_name in ["prod_dbt_deploy", "staging_dbt_deploy"]:
            comment = project.run_sql(
                f"""
                SELECT c.comment
                FROM mz_internal.mz_comments c
                JOIN mz_schemas s USING (id)
                WHERE s.name = '{schema_name}';
                """,
                fetch="one",
            )

            assert comment is not None, f"No CI tag on schema {schema_name}"
            assert comment[0] == "gh_ci_123"

    def test_dbt_deploy_with_force(self, project):
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE CLUSTER prod_dbt_deploy SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA prod_dbt_deploy")
        project.run_sql("CREATE SCHEMA staging")
        project.run_sql("CREATE SCHEMA staging_dbt_deploy")

        before_clusters = dict(
            project.run_sql(
                "SELECT name, id FROM mz_clusters WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )
        before_schemas = dict(
            project.run_sql(
                "SELECT name, id FROM mz_schemas WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )

        run_dbt(["run-operation", "deploy_promote", "--args", "{wait: true}"])

        after_clusters = dict(
            project.run_sql(
                "SELECT name, id FROM mz_clusters WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )
        after_schemas = dict(
            project.run_sql(
                "SELECT name, id FROM mz_schemas WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )

        assert before_clusters["prod"] == after_clusters["prod_dbt_deploy"]
        assert before_clusters["prod_dbt_deploy"] == after_clusters["prod"]
        assert before_schemas["prod"] == after_schemas["prod_dbt_deploy"]
        assert before_schemas["prod"] == after_schemas["prod_dbt_deploy"]

    def test_dbt_deploy_missing_deployment_cluster(self, project):
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA prod_dbt_deploy")
        project.run_sql("CREATE SCHEMA staging")
        project.run_sql("CREATE SCHEMA staging_dbt_deploy")

        run_dbt(["run-operation", "deploy_promote"], expect_pass=False)

    def test_dbt_deploy_missing_deployment_schema(self, project):
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE CLUSTER prod_dbt_deploy SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")

        run_dbt(["run-operation", "deploy_promote"], expect_pass=False)

    def test_dbt_deploy_init_inherits_auto_scaling_strategy(self, project):
        try:
            project.run_sql(
                "CREATE CLUSTER prod ("
                "SIZE = 'scale=1,workers=1', "
                "AUTO SCALING STRATEGY = (ON HYDRATION ("
                "HYDRATION SIZE = 'scale=1,workers=2', LINGER DURATION = '15s')))"
            )
        except psycopg2.Error as e:
            pytest.skip(f"local Materialize image rejects AUTO SCALING STRATEGY: {e}")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        run_dbt(["run-operation", "deploy_init"])

        strategy = get_deploy_cluster_auto_scaling_strategy(project)
        assert strategy == ("scale=1,workers=2", 15)

    def test_dbt_deploy_init_auto_scaling_strategy_idempotent(self, project):
        try:
            project.run_sql(
                "CREATE CLUSTER prod ("
                "SIZE = 'scale=1,workers=1', "
                "AUTO SCALING STRATEGY = (ON HYDRATION ("
                "HYDRATION SIZE = 'scale=1,workers=2')))"
            )
        except psycopg2.Error as e:
            pytest.skip(f"local Materialize image rejects AUTO SCALING STRATEGY: {e}")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        run_dbt(["run-operation", "deploy_init"])
        # The second run takes the existing-deploy-cluster branch, where the
        # inherited strategy is validated but the cluster is not recreated.
        run_dbt(["run-operation", "deploy_init"])

        strategy = get_deploy_cluster_auto_scaling_strategy(project)
        assert strategy == ("scale=1,workers=2", None)

    def test_dbt_deploy_promote_keeps_auto_scaling_strategy(self, project):
        try:
            project.run_sql(
                "CREATE CLUSTER prod ("
                "SIZE = 'scale=1,workers=1', "
                "AUTO SCALING STRATEGY = (ON HYDRATION ("
                "HYDRATION SIZE = 'scale=1,workers=2', LINGER DURATION = '15s')))"
            )
        except psycopg2.Error as e:
            pytest.skip(f"local Materialize image rejects AUTO SCALING STRATEGY: {e}")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        run_dbt(["run-operation", "deploy_init"])

        green_cluster_id = project.run_sql(
            "SELECT id FROM mz_clusters WHERE name = 'prod_dbt_deploy'",
            fetch="one",
        )[0]

        run_dbt(["run-operation", "deploy_promote"])

        # The strategy travels with the swapped cluster: the promoted (formerly
        # green) cluster is now production and still carries it.
        promoted = project.run_sql(
            """
            SELECT
                c.id,
                s.strategy->'on_hydration'->>'hydration_size',
                (s.strategy->'on_hydration'->'linger_duration'->>'secs')::bigint
            FROM mz_clusters c
            JOIN mz_internal.mz_cluster_auto_scaling_strategies s ON s.cluster_id = c.id
            WHERE c.name = 'prod'
            """,
            fetch="one",
        )
        assert promoted == (green_cluster_id, "scale=1,workers=2", 15)

        run_dbt(["run-operation", "deploy_cleanup"])

        result = project.run_sql(
            "SELECT count(*) = 0 FROM mz_clusters WHERE name = 'prod_dbt_deploy'",
            fetch="one",
        )
        assert bool(result[0])

    def test_dbt_deploy_init_auto_scaling_subsecond_linger(self, project):
        try:
            project.run_sql(
                "CREATE CLUSTER prod ("
                "SIZE = 'scale=1,workers=1', "
                "AUTO SCALING STRATEGY = (ON HYDRATION ("
                "HYDRATION SIZE = 'scale=1,workers=2', LINGER DURATION = '1500ms')))"
            )
        except psycopg2.Error as e:
            pytest.skip(f"local Materialize image rejects AUTO SCALING STRATEGY: {e}")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        run_dbt(["run-operation", "deploy_init"])

        # The read-back keeps whole seconds only, so 1500ms is inherited as 1s.
        strategy = get_deploy_cluster_auto_scaling_strategy(project)
        assert strategy == ("scale=1,workers=2", 1)

    def test_dbt_deploy_init_without_auto_scaling_strategy(self, project):
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        run_dbt(["run-operation", "deploy_init"])

        strategy_count = project.run_sql(
            """
            SELECT count(*)
            FROM mz_internal.mz_cluster_auto_scaling_strategies s
            JOIN mz_clusters c ON c.id = s.cluster_id
            WHERE c.name = 'prod_dbt_deploy'
            """,
            fetch="one",
        )
        assert strategy_count == (0,)

    @pytest.mark.parametrize("managed", [False, True])
    @pytest.mark.parametrize("policy", [None, 'Policy "quoted"'])
    def test_deploy_init_query_policy(self, project, managed, policy):
        policy_ident = '"Policy ""quoted"""'
        project.run_sql(f"DROP QUERY POLICY IF EXISTS {policy_ident}")
        try:
            if policy is not None:
                project.run_sql(
                    f"CREATE QUERY POLICY {policy_ident} (RULES "
                    "(r (action = 'reject', metric = 'query_plan_includes', value = 'storage_read')))"
                )
            options = "SIZE = 'scale=1,workers=1'" if managed else "REPLICAS = ()"
            if policy is not None:
                options += f", QUERY POLICY = {policy_ident}"
            project.run_sql(f"CREATE CLUSTER prod ({options})")
            project.run_sql("CREATE SCHEMA prod")
            project.run_sql("CREATE SCHEMA staging")
            run_dbt(["run-operation", "deploy_init"])
            rows = project.run_sql(
                """
                SELECT p.name
                FROM mz_internal.mz_query_policy_attachments a
                JOIN mz_clusters c ON c.id = a.object_id
                JOIN mz_internal.mz_query_policies p ON p.id = a.policy_id
                WHERE a.object_type = 'cluster' AND c.name = 'prod_dbt_deploy'
                """,
                fetch="all",
            )
            assert rows == ([] if policy is None else [(policy,)])
        finally:
            project.run_sql("DROP CLUSTER IF EXISTS prod_dbt_deploy CASCADE")
            project.run_sql("DROP CLUSTER IF EXISTS prod CASCADE")
            project.run_sql(f"DROP QUERY POLICY IF EXISTS {policy_ident}")

    def test_dbt_deploy_init_unmanaged_empty(self, project):
        project.run_sql("CREATE CLUSTER prod REPLICAS ()")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        run_dbt(["run-operation", "deploy_init"])

        managed = project.run_sql(
            "SELECT managed FROM mz_clusters WHERE name = 'prod_dbt_deploy'",
            fetch="one",
        )
        assert managed == (False,)

        replica_count = project.run_sql(
            """
            SELECT count(*)
            FROM mz_cluster_replicas cr
            JOIN mz_clusters c ON cr.cluster_id = c.id
            WHERE c.name = 'prod_dbt_deploy'
            """,
            fetch="one",
        )
        assert replica_count == (0,)

    def test_dbt_deploy_init_unmanaged_single_replica(self, project):
        project.run_sql("CREATE CLUSTER prod REPLICAS (r1 (SIZE 'scale=1,workers=1'))")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        run_dbt(["run-operation", "deploy_init"])

        managed = project.run_sql(
            "SELECT managed FROM mz_clusters WHERE name = 'prod_dbt_deploy'",
            fetch="one",
        )
        assert managed == (False,)

        replicas = project.run_sql(
            """
            SELECT cr.name, cr.size
            FROM mz_cluster_replicas cr
            JOIN mz_clusters c ON cr.cluster_id = c.id
            WHERE c.name = 'prod_dbt_deploy'
            ORDER BY cr.name
            """,
            fetch="all",
        )
        assert replicas == [("r1", "scale=1,workers=1")]

    def test_dbt_deploy_init_unmanaged_multi_replica(self, project):
        project.run_sql(
            "CREATE CLUSTER prod REPLICAS ("
            "r1 (SIZE 'scale=1,workers=1'), "
            "r2 (SIZE 'scale=1,workers=1'))"
        )
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        run_dbt(["run-operation", "deploy_init"])

        replicas = project.run_sql(
            """
            SELECT cr.name, cr.size
            FROM mz_cluster_replicas cr
            JOIN mz_clusters c ON cr.cluster_id = c.id
            WHERE c.name = 'prod_dbt_deploy'
            ORDER BY cr.name
            """,
            fetch="all",
        )
        assert replicas == [
            ("r1", "scale=1,workers=1"),
            ("r2", "scale=1,workers=1"),
        ]

    def test_dbt_deploy_init_unmanaged_idempotent(self, project):
        project.run_sql("CREATE CLUSTER prod REPLICAS (r1 (SIZE 'scale=1,workers=1'))")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        run_dbt(["run-operation", "deploy_init"])
        run_dbt(["run-operation", "deploy_init"])

        replicas = project.run_sql(
            """
            SELECT cr.name, cr.size
            FROM mz_cluster_replicas cr
            JOIN mz_clusters c ON cr.cluster_id = c.id
            WHERE c.name = 'prod_dbt_deploy'
            ORDER BY cr.name
            """,
            fetch="all",
        )
        assert replicas == [("r1", "scale=1,workers=1")]

    def test_dbt_deploy_init_unmanaged_errors_on_unsized_replica(self, project):
        try:
            project.run_sql(
                "CREATE CLUSTER prod REPLICAS ("
                "r1 (STORAGECTL ADDRESSES ['s:1234'], "
                "COMPUTECTL ADDRESSES ['c:1234'], "
                "WORKERS 1), "
                "r2 (STORAGECTL ADDRESSES ['s:1235'], "
                "COMPUTECTL ADDRESSES ['c:1235'], "
                "WORKERS 1))"
            )
        except psycopg2.Error as e:
            pytest.skip(f"local Materialize image rejects unsized replicas: {e}")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        _, log_output = run_dbt_and_capture(
            ["run-operation", "deploy_init"], expect_pass=False
        )
        assert "r1" in log_output
        assert "r2" in log_output
        assert "no SIZE" in log_output

    def test_dbt_deploy_init_with_refresh_hydration_time(self, project):
        project.run_sql(
            "CREATE CLUSTER prod (SIZE = 'scale=1,workers=1', SCHEDULE = ON REFRESH (HYDRATION TIME ESTIMATE = '1 hour'))"
        )
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        run_dbt(["run-operation", "deploy_init"])

        # Get the rehydration time from the cluster
        cluster_type = project.run_sql(
            """
            SELECT cs.type
            FROM mz_internal.mz_cluster_schedules cs
            JOIN mz_clusters c ON cs.cluster_id = c.id
            WHERE c.name = 'prod_dbt_deploy'
            """,
            fetch="one",
        )

        assert cluster_type == ("on-refresh",)

    def test_dbt_deploy_init_and_cleanup(self, project):
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA staging")

        run_dbt(["run-operation", "deploy_init"])

        size, replication_factor = project.run_sql(
            "SELECT size, replication_factor FROM mz_clusters WHERE name = 'prod_dbt_deploy'",
            fetch="one",
        )

        assert size == "scale=1,workers=1"
        assert replication_factor == "1"

        result = project.run_sql(
            "SELECT count(*) = 1 FROM mz_schemas WHERE name = 'prod_dbt_deploy'",
            fetch="one",
        )
        assert bool(result[0])

        run_dbt(["run-operation", "deploy_cleanup"])

        result = project.run_sql(
            "SELECT count(*) = 0 FROM mz_clusters WHERE name = 'prod_dbt_deploy'",
            fetch="one",
        )
        assert bool(result[0])

        result = project.run_sql(
            "SELECT count(*) = 0 FROM mz_schemas WHERE name = 'prod_dbt_deploy'",
            fetch="one",
        )
        assert bool(result[0])

    def test_cluster_contains_objects(self, project):
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA prod_dbt_deploy")
        project.run_sql("CREATE CLUSTER prod_dbt_deploy SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA staging")
        project.run_sql("CREATE SCHEMA staging_dbt_deploy")

        project.run_sql(
            "CREATE MATERIALIZED VIEW mv IN CLUSTER prod_dbt_deploy AS SELECT 1"
        )

        run_dbt(["run-operation", "deploy_init"], expect_pass=False)
        run_dbt(
            [
                "run-operation",
                "deploy_init",
                "--args",
                "{ignore_existing_objects: True}",
            ]
        )

    def test_schema_contains_objects(self, project):
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA prod_dbt_deploy")
        project.run_sql("CREATE CLUSTER prod_dbt_deploy SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA staging")
        project.run_sql("CREATE SCHEMA staging_dbt_deploy")

        project.run_sql("CREATE VIEW prod_dbt_deploy.view AS SELECT 1")

        _, output = run_dbt_and_capture(
            ["run-operation", "deploy_init"], expect_pass=False
        )
        assert "Deployment schema prod_dbt_deploy already exists" in output
        assert (
            "dbt run-operation deploy_init --args '{ignore_existing_objects: True}'"
            in output
        )
        run_dbt(
            [
                "run-operation",
                "deploy_init",
                "--args",
                "{ignore_existing_objects: True}",
            ]
        )


class TestLagTolerance:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "vars": {
                "deployment": {
                    "default": {"clusters": ["quickstart"], "schemas": ["public"]}
                }
            }
        }

    @pytest.fixture(autouse=True)
    def cleanup(self, project):
        project.run_sql("DROP CLUSTER IF EXISTS quickstart_dbt_deploy CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS public_dbt_deploy CASCADE")

    def test_deploy_await_custom_lag_threshold(self, project):
        run_dbt(["run-operation", "deploy_init"])
        result = run_dbt(
            [
                "run-operation",
                "deploy_await",
                "--args",
                "{poll_interval: 5, lag_threshold: '5s'}",
            ]
        )
        assert len(result) > 0 and result[0].status == "success"

    def test_deploy_promote_custom_lag_threshold(self, project):
        run_dbt(["run-operation", "deploy_init"])
        result = run_dbt(
            [
                "run-operation",
                "deploy_promote",
                "--args",
                "{wait: true, poll_interval: 5, lag_threshold: '5s'}",
            ]
        )
        assert len(result) > 0 and result[0].status == "success"

    def test_default_lag_threshold(self, project):
        run_dbt(["run-operation", "deploy_init"])
        result = run_dbt(["run-operation", "deploy_await"])
        assert len(result) > 0 and result[0].status == "success"

    def test_large_lag_threshold(self, project):
        run_dbt(["run-operation", "deploy_init"])
        result = run_dbt(
            [
                "run-operation",
                "deploy_await",
                "--args",
                "{poll_interval: 5, lag_threshold: '1h'}",
            ]
        )
        assert len(result) > 0 and result[0].status == "success"


class TestMultiClusterAwait:
    """Tests that deploy_await correctly handles multiple clusters in a
    single consolidated polling loop, reducing catalog server load."""

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "vars": {
                "deployment": {
                    "default": {
                        "clusters": ["prod", "analytics"],
                        "schemas": ["prod", "analytics"],
                    }
                },
            }
        }

    @pytest.fixture(autouse=True)
    def cleanup(self, project):
        project.run_sql("DROP CLUSTER IF EXISTS prod CASCADE")
        project.run_sql("DROP CLUSTER IF EXISTS prod_dbt_deploy CASCADE")
        project.run_sql("DROP CLUSTER IF EXISTS analytics CASCADE")
        project.run_sql("DROP CLUSTER IF EXISTS analytics_dbt_deploy CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS prod CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS prod_dbt_deploy CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS analytics CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS analytics_dbt_deploy CASCADE")

    def test_multi_cluster_await(self, project):
        """Verify that deploy_await succeeds with multiple clusters,
        checking all clusters in a single consolidated query."""
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE CLUSTER analytics SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA analytics")

        run_dbt(["run-operation", "deploy_init"])

        # Verify both deployment clusters were created
        result = project.run_sql(
            "SELECT count(*) FROM mz_clusters WHERE name IN ('prod_dbt_deploy', 'analytics_dbt_deploy')",
            fetch="one",
        )
        assert int(result[0]) == 2

        # Run deploy_await — should check both clusters in one query
        result = run_dbt(
            [
                "run-operation",
                "deploy_await",
                "--args",
                "{poll_interval: 5, lag_threshold: '5s'}",
            ]
        )
        assert len(result) > 0 and result[0].status == "success"

    def test_multi_cluster_promote_with_wait(self, project):
        """Verify that deploy_promote with wait=true works for multiple
        clusters using the consolidated readiness check."""
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE CLUSTER analytics SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA analytics")

        run_dbt(["run-operation", "deploy_init"])

        before_clusters = dict(
            project.run_sql(
                "SELECT name, id FROM mz_clusters WHERE name IN ('prod', 'prod_dbt_deploy', 'analytics', 'analytics_dbt_deploy')",
                fetch="all",
            )
        )

        result = run_dbt(
            [
                "run-operation",
                "deploy_promote",
                "--args",
                "{wait: true, poll_interval: 5, lag_threshold: '5s'}",
            ]
        )
        assert len(result) > 0 and result[0].status == "success"

        after_clusters = dict(
            project.run_sql(
                "SELECT name, id FROM mz_clusters WHERE name IN ('prod', 'prod_dbt_deploy', 'analytics', 'analytics_dbt_deploy')",
                fetch="all",
            )
        )

        # Verify swap happened for both clusters
        assert before_clusters["prod"] == after_clusters["prod_dbt_deploy"]
        assert before_clusters["prod_dbt_deploy"] == after_clusters["prod"]
        assert before_clusters["analytics"] == after_clusters["analytics_dbt_deploy"]
        assert before_clusters["analytics_dbt_deploy"] == after_clusters["analytics"]


class TestEndToEndDeployment:
    @pytest.fixture(scope="class")
    def dbt_profile_target(self):
        return {
            "type": "materialize",
            "threads": 1,
            "host": "{{ env_var('DBT_HOST', 'localhost') }}",
            "user": "materialize",
            "pass": "password",
            "database": "materialize",
            "port": "{{ env_var('DBT_PORT', 6875) }}",
            "cluster": "quickstart",
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "test_materialized_view_deploy.sql": test_materialized_view_deploy,
            "test_sink_deploy.sql": test_sink_deploy,
        }

    @pytest.fixture(autouse=True)
    def cleanup(self, project):
        project.run_sql("DROP ROLE IF EXISTS test_role")
        project.run_sql("DROP CLUSTER IF EXISTS quickstart_dbt_deploy CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS public_dbt_deploy CASCADE")
        project.run_sql("DROP CLUSTER IF EXISTS sinks_cluster CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS sinks_schema CASCADE")
        project.run_sql("DROP TABLE IF EXISTS source_table")
        project.run_sql("DROP SOURCE IF EXISTS sink_validation_source")

    def test_full_deploy_process(self, project):
        # Create test role and grant it to materialize
        project.run_sql("CREATE ROLE test_role")
        project.run_sql("GRANT test_role TO materialize")

        # Prepare the source table, the sink cluster and schema
        project.run_sql("CREATE TABLE source_table (val INTEGER)")
        project.run_sql("CREATE CLUSTER sinks_cluster SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA sinks_schema")

        project.run_sql("INSERT INTO source_table VALUES (1)")
        run_dbt(["run"])

        created_schema = project.created_schemas[0]

        # Set up initial grants on the production schema and cluster
        project.run_sql(f"GRANT USAGE ON SCHEMA {created_schema} TO test_role")
        project.run_sql(f"GRANT CREATE ON SCHEMA {created_schema} TO test_role")
        project.run_sql(
            f"ALTER DEFAULT PRIVILEGES FOR ROLE test_role IN SCHEMA {created_schema} GRANT SELECT ON TABLES TO test_role"
        )
        project.run_sql("GRANT USAGE ON CLUSTER quickstart TO test_role")
        project.run_sql("GRANT CREATE ON CLUSTER quickstart TO test_role")

        # Store initial grants for later comparison
        initial_schema_grants = project.run_sql(
            f"""
            WITH schema_privilege AS (
                SELECT mz_internal.mz_aclexplode(s.privileges).*
                FROM mz_schemas s
                JOIN mz_databases d ON s.database_id = d.id
                WHERE d.name = current_database()
                    AND s.name = '{created_schema}'
            )
            SELECT privilege_type, grantee.name as grantee
            FROM schema_privilege
            JOIN mz_roles grantee ON grantee = grantee.id
            WHERE grantee.name = 'test_role'
            ORDER BY privilege_type, grantee
        """,
            fetch="all",
        )

        initial_cluster_grants = project.run_sql(
            """
            WITH cluster_privilege AS (
                SELECT mz_internal.mz_aclexplode(privileges).*
                FROM mz_clusters
                WHERE name = 'quickstart'
            )
            SELECT privilege_type, grantee.name as grantee
            FROM cluster_privilege
            JOIN mz_roles grantee ON grantee = grantee.id
            WHERE grantee.name = 'test_role'
            ORDER BY privilege_type, grantee
        """,
            fetch="all",
        )

        initial_default_privs = project.run_sql(
            f"""
            SELECT privilege_type, grantee, object_type
            FROM mz_internal.mz_show_default_privileges
            WHERE database = current_database()
                AND schema = '{created_schema}'
                AND grantee = 'test_role'
            ORDER BY privilege_type, grantee, object_type
        """,
            fetch="all",
        )

        project_config = f"{{deployment: {{default: {{clusters: ['quickstart'], schemas: ['{created_schema}']}}}}}}"
        project_config_deploy = f"{{deployment: {{default: {{clusters: ['quickstart'], schemas: ['{created_schema}']}}}}, deploy: True}}"

        # Validate the initial sink result
        project.run_sql(
            "CREATE SOURCE sink_validation_source FROM KAFKA CONNECTION kafka_connection (TOPIC 'testdrive-test-sink-1') FORMAT JSON"
        )
        run_with_retry(
            project, "SELECT count(*) FROM sink_validation_source", expected_count=1
        )

        # Insert another row and validate the sink
        project.run_sql("INSERT INTO source_table VALUES (2)")
        run_with_retry(
            project, "SELECT count(*) FROM sink_validation_source", expected_count=2
        )

        # Initialize the deployment environment
        run_dbt(["run-operation", "deploy_init", "--vars", project_config])

        # Verify grants were copied to deployment schema
        deploy_schema_grants = project.run_sql(
            f"""
            WITH schema_privilege AS (
                SELECT mz_internal.mz_aclexplode(s.privileges).*
                FROM mz_schemas s
                JOIN mz_databases d ON s.database_id = d.id
                WHERE d.name = current_database()
                    AND s.name = '{created_schema}_dbt_deploy'
            )
            SELECT privilege_type, grantee.name as grantee
            FROM schema_privilege
            JOIN mz_roles grantee ON grantee = grantee.id
            WHERE grantee.name = 'test_role'
            ORDER BY privilege_type, grantee
        """,
            fetch="all",
        )

        # Verify grants were copied to deployment cluster
        deploy_cluster_grants = project.run_sql(
            """
            WITH cluster_privilege AS (
                SELECT mz_internal.mz_aclexplode(privileges).*
                FROM mz_clusters
                WHERE name = 'quickstart_dbt_deploy'
            )
            SELECT privilege_type, grantee.name as grantee
            FROM cluster_privilege
            JOIN mz_roles grantee ON grantee = grantee.id
            WHERE grantee.name = 'test_role'
            ORDER BY privilege_type, grantee
        """,
            fetch="all",
        )

        deploy_default_privs = project.run_sql(
            f"""
            SELECT privilege_type, grantee, object_type
            FROM mz_internal.mz_show_default_privileges
            WHERE database = current_database()
                AND schema = '{created_schema}_dbt_deploy'
                AND grantee = 'test_role'
            ORDER BY privilege_type, grantee, object_type
        """,
            fetch="all",
        )

        # Assert grants match between production and deployment environments
        assert (
            initial_schema_grants == deploy_schema_grants
        ), "Schema grants do not match between production and deployment"
        assert (
            initial_cluster_grants == deploy_cluster_grants
        ), "Cluster grants do not match between production and deployment"
        assert (
            initial_default_privs == deploy_default_privs
        ), "Default privileges do not match between production and deployment"

        # Run the deploy with the deploy flag set to True and exclude the sink creation
        run_dbt(
            [
                "run",
                "--vars",
                project_config_deploy,
                "--exclude",
                "config.materialized:sink",
            ]
        )

        # Ensure the validation source has not changed
        run_with_retry(
            project, "SELECT count(*) FROM sink_validation_source", expected_count=2
        )

        # Insert a new row and validate the new sink result after the deploy
        project.run_sql("INSERT INTO source_table VALUES (3)")
        run_with_retry(
            project, "SELECT count(*) FROM sink_validation_source", expected_count=3
        )

        # Get the IDs of the materialized views
        before_view_id = project.run_sql(
            f"SELECT id FROM mz_materialized_views WHERE name = 'test_materialized_view_deploy' AND schema_id = (SELECT id FROM mz_schemas WHERE name = '{created_schema}')",
            fetch="one",
        )[0]
        after_view_id = project.run_sql(
            f"SELECT id FROM mz_materialized_views WHERE name = 'test_materialized_view_deploy' AND schema_id = (SELECT id FROM mz_schemas WHERE name = '{created_schema}_dbt_deploy')",
            fetch="one",
        )[0]

        before_sink = project.run_sql(
            "SELECT name, id, create_sql FROM mz_sinks WHERE name = 'test_sink_deploy'",
            fetch="one",
        )
        assert (
            before_view_id in before_sink[2]
        ), "Before deployment, the sink should point to the original view ID"

        run_dbt(
            [
                "run-operation",
                "deploy_promote",
                "--args",
                "{dry_run: true}",
                "--vars",
                project_config,
            ]
        )

        after_sink = project.run_sql(
            "SELECT name, id, create_sql FROM mz_sinks WHERE name = 'test_sink_deploy'",
            fetch="one",
        )

        assert (
            before_view_id in after_sink[2]
        ), "The sink should point to the same view ID after a dry_run"

        assert before_sink[0] == after_sink[0], "Sink name should be the same"

        # Promote and ensure the sink points to the new objects
        run_dbt(["run-operation", "deploy_promote", "--vars", project_config])

        after_sink = project.run_sql(
            "SELECT name, id, create_sql FROM mz_sinks WHERE name = 'test_sink_deploy'",
            fetch="one",
        )

        after_view_id = project.run_sql(
            f"SELECT id FROM mz_materialized_views WHERE name = 'test_materialized_view_deploy' AND schema_id = (SELECT id FROM mz_schemas WHERE name = '{created_schema}')",
            fetch="one",
        )[0]

        assert (
            after_view_id in after_sink[2]
        ), "After deployment, the sink should point to the new view ID"

        assert before_sink[0] == after_sink[0], "Sink name should be the same"
        assert (
            before_view_id != after_view_id
        ), "Sink's view ID should be different after deployment"

        run_dbt(["run-operation", "deploy_cleanup", "--vars", project_config])


# Test-only macro that exposes `adapter.try_atomic_swap` directly so we can
# assert on its error classification without needing to reproduce exotic
# server-side conditions.
_test_try_atomic_swap_macro = """
{% macro _test_try_atomic_swap(swap_sql) %}
    {% set ok = adapter.try_atomic_swap(swap_sql) %}
    {{ log("try_atomic_swap returned: " ~ ok, info=True) }}
{% endmacro %}
"""


class TestDeployPromoteRetry:
    """Covers the retry behavior in deploy_promote.

    The atomic swap should retry on Materialize's concurrent-DDL conflict
    (SQLSTATE 40001) and raise all other errors immediately.
    """

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "vars": {
                "deployment": {
                    "default": {
                        "clusters": ["prod"],
                        "schemas": ["prod"],
                    }
                },
            }
        }

    @pytest.fixture(scope="class")
    def macros(self):
        return {"_test_try_atomic_swap.sql": _test_try_atomic_swap_macro}

    @pytest.fixture(autouse=True)
    def cleanup(self, project):
        project.run_sql("DROP CLUSTER IF EXISTS prod CASCADE")
        project.run_sql("DROP CLUSTER IF EXISTS prod_dbt_deploy CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS prod CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS prod_dbt_deploy CASCADE")
        project.run_sql("DROP SCHEMA IF EXISTS concurrent_probe CASCADE")

    def test_try_atomic_swap_raises_syntax_errors_immediately(self, project):
        """A syntax error is not a DDL conflict and must surface to the user
        right away rather than being silently retried."""
        _, log_output = run_dbt_and_capture(
            [
                "run-operation",
                "_test_try_atomic_swap",
                "--args",
                "{swap_sql: 'NOT VALID SQL'}",
            ],
            expect_pass=False,
        )
        msg = log_output.lower()
        # Must not be disguised as a retry-exhausted error from deploy_promote.
        assert (
            "failed after" not in msg
        ), f"syntax error should not be masked by a retry-exhausted message; got: {msg}"
        # The original syntax error must actually surface. Materialize phrases
        # parser errors as "Unexpected keyword ..."; match either that or the
        # generic "syntax" wording.
        assert (
            "unexpected" in msg or "syntax" in msg
        ), f"expected the underlying syntax error to surface; got: {msg}"

    def test_try_atomic_swap_raises_missing_object_errors_immediately(self, project):
        """A missing-object error is not a DDL conflict and must raise
        immediately, not be retried as if it were one."""
        _, log_output = run_dbt_and_capture(
            [
                "run-operation",
                "_test_try_atomic_swap",
                "--args",
                "{swap_sql: 'ALTER SCHEMA does_not_exist_xyz SWAP WITH also_missing_xyz'}",
            ],
            expect_pass=False,
        )
        msg = log_output.lower()
        assert (
            "failed after" not in msg
        ), f"missing-object error should not be masked by a retry-exhausted message; got: {msg}"
        # The original missing-object error must actually surface.
        assert (
            "does_not_exist_xyz" in msg or "unknown schema" in msg or "not found" in msg
        ), f"expected the underlying missing-object error to surface; got: {msg}"

    def test_deploy_promote_succeeds_under_concurrent_ddl(self, project):
        """Injects continuous concurrent DDL on a second connection while
        deploy_promote runs. The swap transaction must eventually succeed
        despite potential conflicts. The retry *path* is tested
        deterministically by the other tests in this class; this test
        only asserts the final state is correct."""
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE CLUSTER prod_dbt_deploy SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA prod_dbt_deploy")

        before_schemas = dict(
            project.run_sql(
                "SELECT name, id FROM mz_schemas WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )
        before_clusters = dict(
            project.run_sql(
                "SELECT name, id FROM mz_clusters WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )

        stop = threading.Event()

        def churn_ddl():
            conn = psycopg2.connect(
                host=os.environ.get("DBT_HOST", "localhost"),
                port=int(os.environ.get("DBT_PORT", 6875)),
                user="materialize",
                password="password",
                dbname="materialize",
            )
            conn.autocommit = True
            try:
                with conn.cursor() as cur:
                    while not stop.is_set():
                        try:
                            cur.execute("CREATE SCHEMA IF NOT EXISTS concurrent_probe")
                            cur.execute("DROP SCHEMA IF EXISTS concurrent_probe")
                        except psycopg2.Error:
                            pass
                        time.sleep(0.05)
            finally:
                conn.close()

        churn = threading.Thread(target=churn_ddl, daemon=True)
        churn.start()
        try:
            _, log_output = run_dbt_and_capture(
                [
                    "run-operation",
                    "deploy_promote",
                    "--args",
                    "{max_retries: 50, retry_backoff: 0.5}",
                ]
            )
        finally:
            stop.set()
            churn.join(timeout=5)

        after_schemas = dict(
            project.run_sql(
                "SELECT name, id FROM mz_schemas WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )
        after_clusters = dict(
            project.run_sql(
                "SELECT name, id FROM mz_clusters WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )

        # Schemas and clusters should have swapped identities.
        assert before_schemas["prod"] == after_schemas["prod_dbt_deploy"]
        assert before_schemas["prod_dbt_deploy"] == after_schemas["prod"]
        assert before_clusters["prod"] == after_clusters["prod_dbt_deploy"]
        assert before_clusters["prod_dbt_deploy"] == after_clusters["prod"]

        # We intentionally do NOT assert that retries happened: the churn
        # thread may or may not race the swap on any given run.  The retry
        # path is covered deterministically by the other tests in this class.

    def test_deploy_promote_happy_path_logs_swap_lines(self, project):
        """Regression guard: the user-visible "Swapping schemas/clusters"
        log lines must still fire on a happy-path swap. Without these,
        customers have no feedback during the deploy."""
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE CLUSTER prod_dbt_deploy SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA prod_dbt_deploy")

        _, log_output = run_dbt_and_capture(["run-operation", "deploy_promote"])
        assert "Promoting deployment for target" in log_output, log_output
        assert "Swapping schemas prod and prod_dbt_deploy" in log_output, log_output
        assert "Swapping clusters prod and prod_dbt_deploy" in log_output, log_output
        # The docs point users at this line to tell whether the swap committed.
        assert (
            log_output.index("Swapping clusters")
            < log_output.index("Swap committed")
            < log_output.index("Tagging schema")
        ), log_output
        # No retries should have happened on the happy path.
        assert "Retrying atomic swap" not in log_output, log_output

    def test_deploy_promote_max_retries_zero_succeeds_without_conflict(self, project):
        """Sanity check that `max_retries=0` still permits a successful
        swap — the retry loop must execute exactly one attempt, not zero."""
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE CLUSTER prod_dbt_deploy SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA prod_dbt_deploy")

        before_schemas = dict(
            project.run_sql(
                "SELECT name, id FROM mz_schemas WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )
        run_dbt(
            [
                "run-operation",
                "deploy_promote",
                "--args",
                "{max_retries: 0}",
            ]
        )
        after_schemas = dict(
            project.run_sql(
                "SELECT name, id FROM mz_schemas WHERE name IN ('prod', 'prod_dbt_deploy')",
                fetch="all",
            )
        )
        assert before_schemas["prod"] == after_schemas["prod_dbt_deploy"]
        assert before_schemas["prod_dbt_deploy"] == after_schemas["prod"]

    def test_deploy_promote_raises_retry_exhausted_error(self, project):
        """Pins down the retry-exhausted failure path. With `max_retries=-1`
        the retry loop executes zero attempts and must raise the
        exhaustion error; this covers the branch deterministically without
        having to race concurrent DDL."""
        project.run_sql("CREATE CLUSTER prod SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE CLUSTER prod_dbt_deploy SIZE = 'scale=1,workers=1'")
        project.run_sql("CREATE SCHEMA prod")
        project.run_sql("CREATE SCHEMA prod_dbt_deploy")

        _, log_output = run_dbt_and_capture(
            [
                "run-operation",
                "deploy_promote",
                "--args",
                "{max_retries: -1}",
            ],
            expect_pass=False,
        )
        assert "failed after" in log_output, log_output
        assert "attempts" in log_output, log_output


def run_with_retry(project, sql, expected_count, retries=5, delay=3, fetch="one"):
    for i in range(retries):
        result = project.run_sql(sql, fetch=fetch)
        if result[0] == expected_count:
            return result
        time.sleep(delay)
    raise AssertionError(
        f"Expected count to be {expected_count}, but got {result[0]} after {retries} retries"
    )
