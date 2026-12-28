# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.


import datetime
import json
import os
import threading
import time
import traceback
import urllib.parse
from collections.abc import Callable
from textwrap import dedent

import psycopg
import requests
from psycopg import Connection, Cursor
from psycopg.errors import IdleInTransactionSessionTimeout, OperationalError
from requests.exceptions import ConnectionError, ReadTimeout

from materialize.cloudtest.util.jwt_key import fetch_jwt
from materialize.mz_env_util import (
    connect_and_print_environment_id,
    get_cloud_hostname,
)
from materialize.mzcompose.composition import (
    Composition,
    Service,
    WorkflowArgumentParser,
)
from materialize.mzcompose.services.mz import Mz
from materialize.mzcompose.services.testdrive import Testdrive
from materialize.mzcompose.test_result import (
    FailedTestExecutionError,
    TestFailureDetails,
)
from materialize.ui import CommandFailureCausedUIError

SERVICES = [
    Testdrive(),  # Overridden below
    Mz(app_password=""),  # Overridden below
]

CONNECTION_ERROR_STRINGS = [
    "Read timed out",
    "closed connection",
    "connection closed",
    "Connection aborted",
    "Connection reset by peer",
    "terminating connection due to idle-in-transaction timeout",
    "consuming input failed: SSL SYSCALL error: EOF detected",
    "unexpected eof while reading",
    "consuming input failed: SSL connection has been closed unexpectedly",
    "upstream server not available",
]


def is_connection_error(msg: str) -> bool:
    return any(s in msg for s in CONNECTION_ERROR_STRINGS)


class WebhookSender:
    """Sends one webhook per second with the current timestamp in a background thread."""

    def __init__(self, host: str) -> None:
        self.webhook_url = f"https://{host}/api/webhook/qa_canary_environment/public_webhook/webhook_source"
        self._pending: list[str] = []
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)

    def take_pending(self) -> list[str]:
        """Return and clear the list of created_at timestamps not yet validated."""
        with self._lock:
            pending = self._pending
            self._pending = []
            return pending

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                now = datetime.datetime.now(tz=datetime.UTC)
                ts = now.isoformat()
                payload = {
                    "event_type": "canary_heartbeat",
                    "created_at": ts,
                }
                r = requests.post(
                    self.webhook_url,
                    headers={"Content-Type": "application/json"},
                    data=json.dumps(payload),
                    timeout=10,
                )
                if r.status_code == 200:
                    with self._lock:
                        self._pending.append(ts)
                else:
                    print(f"Webhook POST returned {r.status_code}: {r.text}")
            except Exception as e:
                print(f"Webhook send failed: {e}")
            self._stop.wait(timeout=1)


def workflow_default(c: Composition, parser: WorkflowArgumentParser) -> None:
    REGION = "aws/us-east-1"
    ENVIRONMENT = os.getenv("ENVIRONMENT", "production")
    USERNAME = os.getenv(
        "CANARY_LOADTEST_USERNAME", "infra+qacanaryload@materialize.io"
    )
    PASSWORD = os.environ["CANARY_LOADTEST_PASSWORD"]
    APP_PASSWORD = os.environ["CANARY_LOADTEST_APP_PASSWORD"]

    parser.add_argument("--runtime", default=600, type=int, help="Runtime in seconds")
    # A validation takes 15s, 26s at p99.9, which leaves over 30s for the outage.
    parser.add_argument(
        "--recovery-timeout",
        default=60,
        type=int,
        help="Maximum seconds after a connection error to complete a successful validation",
    )
    args = parser.parse_args()

    start_time = time.time()

    host = get_cloud_hostname(
        c, region=REGION, environment=ENVIRONMENT, app_password=APP_PASSWORD
    )

    connect_and_print_environment_id(host, USERNAME, APP_PASSWORD)

    with c.override(
        Testdrive(
            no_reset=True,
            no_consistency_checks=True,  # No access to HTTP for coordinator check
            materialize_url=f"postgres://{urllib.parse.quote(USERNAME)}:{urllib.parse.quote(APP_PASSWORD)}@{host}:6875/materialize",
            default_timeout="1200s",
        ),
    ):
        c.up(Service("testdrive", idle=True))

        webhook_sender = WebhookSender(host)
        webhook_sender.start()

        failures: list[TestFailureDetails] = []
        connection_failures: list[tuple[str, str]] = []
        recovery_deadline: float | None = None
        missed_recovery = TestFailureDetails(
            message="No successful validation after connection errors",
            details=f"Recovery must complete within {args.recovery_timeout}s and before the run ends.",
        )
        boot: tuple[str, datetime.datetime] | None = None

        try:
            count_chunk = 0
            while time.time() - start_time < args.runtime:
                count_chunk = count_chunk + 1
                try:
                    c.testdrive(dedent("""
                                > DELETE FROM qa_canary_environment.public_table.table
                            """))

                    # Connection errors are tolerated for upgrade cutovers. A
                    # restart that kept the version was something else, e.g. a crash.
                    prev, boot = boot, environmentd_boot(host, USERNAME, APP_PASSWORD)
                    if prev and boot[1] != prev[1] and boot[0] == prev[0]:
                        failures.append(
                            TestFailureDetails(
                                message=f"environmentd restarted at {boot[1]} without a version change",
                                details=None,
                            )
                        )

                    conn1, cursor_on_table = create_connection_and_cursor(
                        host,
                        USERNAME,
                        APP_PASSWORD,
                        "DECLARE subscribe_table CURSOR FOR SUBSCRIBE (SELECT * FROM qa_canary_environment.public_table.table)",
                    )
                    conn2, cursor_on_mv = create_connection_and_cursor(
                        host,
                        USERNAME,
                        APP_PASSWORD,
                        "DECLARE subscribe_mv CURSOR FOR SUBSCRIBE (SELECT * FROM qa_canary_environment.public_table.table_mv)",
                    )

                    i = 0
                    while time.time() - start_time < args.runtime:
                        print(f"Running iteration {i} of chunk {count_chunk}")
                        c.override_current_testcase_name(
                            f"iteration {i} of chunk {count_chunk} in workflow_default"
                        )
                        perform_test(
                            c,
                            host,
                            USERNAME,
                            PASSWORD,
                            cursor_on_table,
                            cursor_on_mv,
                            i,
                            webhook_sender,
                        )
                        if (
                            recovery_deadline is not None
                            and time.monotonic() >= recovery_deadline
                        ):
                            failures.append(missed_recovery)
                        recovery_deadline = None
                        i += 1

                    close_connection_and_cursor(
                        conn1, cursor_on_table, "subscribe_table"
                    )
                    close_connection_and_cursor(conn2, cursor_on_mv, "subscribe_mv")

                except (
                    OperationalError,
                    ReadTimeout,
                    ConnectionError,
                    IdleInTransactionSessionTimeout,
                ) as e:
                    error_msg_str = str(e)
                    if is_connection_error(error_msg_str):
                        if recovery_deadline is None:
                            recovery_deadline = time.monotonic() + args.recovery_timeout
                        now = datetime.datetime.now(tz=datetime.UTC).isoformat()
                        connection_failures.append((now, error_msg_str))
                        print(f"Connection failure at {now}: {e}; retrying")
                    else:
                        raise
                except FailedTestExecutionError as e:
                    assert len(e.errors) > 0, "Exception contains no errors"
                    for error in e.errors:
                        # TODO(def-): Remove when database-issues#6825 is fixed
                        if "Non-positive multiplicity in DistinctBy" in error.message:
                            continue
                        # testdrive puts the actual error in details.
                        if is_connection_error(f"{error.message}\n{error.details}"):
                            if recovery_deadline is None:
                                recovery_deadline = (
                                    time.monotonic() + args.recovery_timeout
                                )
                            now = datetime.datetime.now(tz=datetime.UTC).isoformat()
                            connection_failures.append((now, error.message))
                            print(
                                f"Connection failure at {now}: {error.message}; continuing."
                            )
                            continue
                        print(
                            f"Test failure occurred ({error.message}), collecting it, and continuing."
                        )
                        # collect, continue, and rethrow at the end
                        failures.append(error)
                except CommandFailureCausedUIError as e:
                    msg = (e.stdout or "") + (e.stderr or "")
                    # TODO(def-): Remove when database-issues#6825 is fixed
                    if "Non-positive multiplicity in DistinctBy" in msg:
                        continue
                    if is_connection_error(msg):
                        if recovery_deadline is None:
                            recovery_deadline = time.monotonic() + args.recovery_timeout
                        now = datetime.datetime.now(tz=datetime.UTC).isoformat()
                        connection_failures.append((now, msg))
                        print(f"Connection failure at {now}: {msg}; continuing.")
                        continue
                    print(
                        f"Test failure occurred ({msg}), collecting it, and continuing."
                    )
                    # collect, continue, and rethrow at the end
                    failures.append(TestFailureDetails(message=msg, details=None))
        except Exception as e:
            # Propagating would replace the failures collected so far and skip
            # the open recovery window and the connection failure summary.
            traceback.print_exc()
            failures.extend(
                c.extract_test_errors(
                    e, f"{e.__class__.__module__}.{e.__class__.__name__}: {e}"
                )
            )
        finally:
            webhook_sender.stop()

        if recovery_deadline is not None:
            failures.append(missed_recovery)

        if connection_failures:
            print("\n--- Connection failure summary ---")
            print(f"Total connection failures: {len(connection_failures)}")
            for ts, msg in connection_failures:
                print(f"  {ts}: {msg}")
            print("--- End connection failure summary ---\n")

        if len(failures) > 0:
            # reset test case name to remove current iteration and chunk, which does not apply to collected errors
            c.override_current_testcase_name("workflow_default")
            raise FailedTestExecutionError(
                error_summary="SQL failures occurred",
                errors=failures,
            )


def fetch_token(user_name: str, password: str) -> str:
    return fetch_jwt(
        email=user_name,
        password=password,
        host="admin.cloud.materialize.com/frontegg",
        scheme="https",
        max_tries=10,
    )


def http_sql_query(
    host: str,
    query: str,
    token: str,
    retries: int = 10,
    refresh_token: Callable[[], str] | None = None,
) -> list[list[str]]:
    try:
        r = requests.post(
            f'https://{host}/api/sql?options={{"application_name":"canary-load","cluster":"qa_canary_environment_compute"}}',
            headers={"authorization": f"Bearer {token}"},
            json={"queries": [{"params": [], "query": query}]},
            timeout=60,
        )
    except requests.exceptions.HTTPError as e:
        res = e.response
        print(f"{e}\n{res}\n{res.text}")
        raise
    except (requests.exceptions.Timeout, requests.exceptions.ReadTimeout):
        # TODO: This should be an error once database-issues#8737 is fixed
        if retries > 0:
            print("Timed out after 60s, retrying")
            return http_sql_query(host, query, token, retries - 1, refresh_token)
        raise
    if r.status_code == 401 and refresh_token is not None:
        print("Got 401, refreshing token and retrying")
        new_token = refresh_token()
        return http_sql_query(host, query, new_token, retries, refresh_token=None)
    if r.status_code == 502:
        # The main loop tolerates this. An AssertionError would abort the run.
        raise ConnectionError(r.text)
    assert r.status_code == 200, f"{r}\n{r.text}"
    results = r.json()["results"]
    assert len(results) == 1, results

    if "rows" not in results[0].keys():
        assert "error" in results[0].keys()
        error = results[0]["error"]

        details = f"Occurred at {datetime.datetime.now(datetime.UTC)}."
        if "notices" in results[0].keys():
            notices = results[0]["notices"]
            if not (type(notices) == list and len(notices) == 0):
                details = f"{details} Notices: {notices}"

        raise FailedTestExecutionError(
            error_summary="SQL query failed",
            errors=[TestFailureDetails(message=error, details=details)],
        )

    return results[0]["rows"]


def environmentd_boot(
    host: str, user_name: str, app_password: str
) -> tuple[str, datetime.datetime]:
    """Version and boot time of the environmentd serving `host`."""
    with psycopg.connect(
        host=host, user=user_name, password=app_password, port=6875, sslmode="require"
    ) as conn:
        row = conn.execute("SELECT mz_version(), now() - mz_uptime()").fetchone()
    assert row is not None
    return row[0], row[1]


def create_connection_and_cursor(
    host: str, user_name: str, app_password: str, cursor_statement: str
) -> tuple[Connection, Cursor]:
    conn = psycopg.connect(
        host=host,
        user=user_name,
        password=app_password,
        port=6875,
        sslmode="require",
    )
    cursor = conn.cursor()
    cursor.execute("BEGIN")
    cursor.execute(cursor_statement.encode())

    return conn, cursor


def close_connection_and_cursor(
    connection: Connection, cursor: Cursor, object_to_close: str
) -> None:
    cursor.execute(f"CLOSE {object_to_close}".encode())
    cursor.execute("ROLLBACK")
    cursor.close()
    connection.close()


def perform_test(
    c: Composition,
    host: str,
    user_name: str,
    password: str,
    cursor_on_table: Cursor,
    cursor_on_mv: Cursor,
    i: int,
    webhook_sender: WebhookSender,
) -> None:
    current_time = time.time()
    update_data(c, i)

    validate_updated_data(c, i)
    validate_cursor_on_table(cursor_on_table, current_time, i)
    validate_cursor_on_mv(cursor_on_mv, current_time, i)

    # Token can run out, so refresh it occasionally
    token = fetch_token(user_name, password)
    refresh_token = lambda: fetch_token(user_name, password)

    validate_data_through_http_connection(
        host,
        token,
        i,
        refresh_token,
    )

    validate_webhook(host, token, webhook_sender, refresh_token)


def update_data(c: Composition, i: int) -> None:
    c.testdrive(dedent(f"""
                > SELECT 1
                1

                > INSERT INTO qa_canary_environment.public_table.table VALUES {", ".join(f"({i*100+j})" for j in range(100))}
            """))


def validate_updated_data(c: Composition, i: int) -> None:
    c.testdrive(dedent(f"""
                > SELECT COUNT(DISTINCT l_returnflag) FROM qa_canary_environment.public_tpch.tpch_q01 WHERE sum_charge < 0
                0

                > SELECT COUNT(DISTINCT c_name) FROM qa_canary_environment.public_tpch.tpch_q18 WHERE o_orderdate >= '2023-01-01'
                0

                > SELECT COUNT(DISTINCT a_name) FROM qa_canary_environment.public_pg_cdc.pg_wmr WHERE degree > 10
                0

                > SELECT COUNT(DISTINCT a_name) FROM qa_canary_environment.public_mysql_cdc.mysql_wmr WHERE degree > 10
                0

                > SELECT COUNT(DISTINCT count_star) FROM qa_canary_environment.public_loadgen.sales_product_product_category WHERE count_distinct_product_id < 0
                0

                > SELECT * FROM qa_canary_environment.public_table.table_mv
                {i * 100 + 99}

                > SELECT min(c), max(c), count(*) FROM qa_canary_environment.public_table.table
                0 {i * 100 + 99} {(i + 1) * 100}
            """))


def validate_cursor_on_table(
    cursor_on_table: Cursor,
    current_time: float,
    i: int,
) -> None:
    cursor_on_table.execute("FETCH ALL subscribe_table WITH (timeout='5s')")
    results = cursor_on_table.fetchall()
    assert len(results) == 100, f"Unexpected results: {results}"
    for result in results:
        assert int(result[0]) >= current_time, f"Unexpected results: {results}"
        assert int(result[1]) == 1, f"Unexpected results: {results}"
        assert (
            i * 100 <= int(result[2]) < (i + 1) * 100
        ), f"Unexpected results: {results}"


def validate_cursor_on_mv(
    cursor_on_mv: Cursor,
    current_time: float,
    i: int,
) -> None:
    cursor_on_mv.execute("FETCH ALL subscribe_mv WITH (timeout='5s')")
    results = cursor_on_mv.fetchall()
    # First the removal, then the addition if it happens at the same timestamp
    r = list(sorted(list(results)))
    if i == 0:
        assert len(r) == 1, f"Unexpected results: {r}"
    else:
        assert len(r) % 2 == 0, f"Unexpected results: {r}"
        assert len(r) >= 2
        assert int(r[-2][0]) >= current_time, f"Unexpected results: {r}"
        assert int(r[-2][1]) == -1, f"Unexpected results: {r}"
        assert int(r[-2][2]) == i * 100 - 1, f"Unexpected results: {r}"
    assert int(r[-1][0]) >= current_time, f"Unexpected results: {r}"
    assert int(r[-1][1]) == 1, f"Unexpected results: {r}"
    assert int(r[-1][2]) == (i + 1) * 100 - 1, f"Unexpected results: {r}"


def validate_data_through_http_connection(
    host: str,
    token: str,
    i: int,
    refresh_token: Callable[[], str] | None = None,
) -> None:
    result = http_sql_query(host, "SELECT 1", token, refresh_token=refresh_token)
    assert result == [["1"]]

    result = http_sql_query(
        host,
        "SELECT COUNT(DISTINCT l_returnflag) FROM qa_canary_environment.public_tpch.tpch_q01 WHERE sum_charge < 0",
        token,
        refresh_token=refresh_token,
    )
    assert result == [["0"]]

    result = http_sql_query(
        host,
        "SELECT COUNT(DISTINCT c_name) FROM qa_canary_environment.public_tpch.tpch_q18 WHERE o_orderdate >= '2023-01-01'",
        token,
        refresh_token=refresh_token,
    )
    assert result == [["0"]]

    result = http_sql_query(
        host,
        "SELECT COUNT(DISTINCT a_name) FROM qa_canary_environment.public_pg_cdc.pg_wmr WHERE degree > 10",
        token,
        refresh_token=refresh_token,
    )
    assert result == [["0"]]

    result = http_sql_query(
        host,
        "SELECT COUNT(DISTINCT a_name) FROM qa_canary_environment.public_mysql_cdc.mysql_wmr WHERE degree > 10",
        token,
        refresh_token=refresh_token,
    )
    assert result == [["0"]]

    result = http_sql_query(
        host,
        "SELECT COUNT(DISTINCT count_star) FROM qa_canary_environment.public_loadgen.sales_product_product_category WHERE count_distinct_product_id < 0",
        token,
        refresh_token=refresh_token,
    )
    assert result == [["0"]]

    result = http_sql_query(
        host,
        "SELECT * FROM qa_canary_environment.public_table.table_mv",
        token,
        refresh_token=refresh_token,
    )
    assert result == [[f"{i * 100 + 99}"]]

    result = http_sql_query(
        host,
        "SELECT min(c), max(c), count(*) FROM qa_canary_environment.public_table.table",
        token,
        refresh_token=refresh_token,
    )
    assert result == [["0", f"{i * 100 + 99}", f"{(i + 1) * 100}"]]


def validate_webhook(
    host: str,
    token: str,
    webhook_sender: WebhookSender,
    refresh_token: Callable[[], str] | None = None,
) -> None:
    # Drain the pending queue so we only check the window since last call.
    pending = webhook_sender.take_pending()
    if len(pending) == 0:
        return

    sent_timestamps = set(pending)
    oldest = min(pending)

    # Retry a few times because there is a small delay between the webhook HTTP
    # 200 (data persisted) and the data becoming visible via SELECT (read
    # frontier advancement through the dataflow).
    missing: list[str] = []
    for attempt in range(4):
        if attempt > 0:
            time.sleep(2)
        result = http_sql_query(
            host,
            f"SELECT body->>'created_at' FROM qa_canary_environment.public_webhook.webhook_source "
            f"WHERE body->>'event_type' = 'canary_heartbeat' AND body->>'created_at' >= '{oldest}'",
            token,
            refresh_token=refresh_token,
        )
        received_timestamps = {row[0] for row in result}
        missing = sorted(sent_timestamps - received_timestamps)
        if len(missing) == 0:
            break

    assert (
        len(missing) == 0
    ), f"Webhook events lost: {len(missing)} missing out of {len(pending)} sent. Missing created_at values: {missing[:20]}"

    latest_ts = max(received_timestamps)
    latest_dt = datetime.datetime.fromisoformat(latest_ts)
    if latest_dt.tzinfo is None:
        latest_dt = latest_dt.replace(tzinfo=datetime.UTC)
    age = datetime.datetime.now(tz=datetime.UTC) - latest_dt
    assert (
        age.total_seconds() < 120
    ), f"Webhook ingestion stall: latest event is {age} old (ts={latest_ts}), expected < 120s"

    print(
        f"Webhook validation passed: {len(pending)} events sent, all present, latest_ts={latest_ts}, age={age}"
    )
