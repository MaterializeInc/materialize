# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.
#
# ci_annotate_errors.py - Detect errors in junit xml as well as log files
# during CI and find associated open GitHub issues in Materialize repository.

import argparse
import html
import json
import mmap
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
import traceback
import urllib.parse
from collections import deque
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from itertools import chain
from textwrap import dedent
from typing import Any
from xml.etree.ElementTree import ParseError

from junitparser.junitparser import Error, Failure, JUnitXml

from materialize import ci_util, ui
from materialize.buildkite import (
    add_annotation_raw,
    get_artifact_url,
)
from materialize.buildkite_insights.buildkite_api import (
    builds_api,
    generic_api,
    logs_api,
)
from materialize.buildkite_insights.buildkite_api.buildkite_constants import (
    BUILDKITE_RELEVANT_COMPLETED_BUILD_STEP_STATES,
)
from materialize.buildkite_insights.data.build_history import (
    BuildHistory,
    BuildHistoryEntry,
)
from materialize.buildkite_insights.data.build_step import BuildStepMatcher
from materialize.buildkite_insights.util.build_step_utils import (
    extract_build_step_outcomes,
)
from materialize.cli.mzcompose import JUNIT_ERROR_DETAILS_SEPARATOR
from materialize.github import (
    KnownGitHubIssue,
    for_github_re,
    get_known_issues_from_github,
)
from materialize.linear import get_known_issues_from_linear
from materialize.observed_error import ObservedBaseError, WithIssue
from materialize.test_analytics.config.test_analytics_db_config import (
    create_test_analytics_config_with_hostname,
)
from materialize.test_analytics.connector.test_analytics_connector import (
    TestAnalyticsUploadError,
)
from materialize.test_analytics.data.build_annotation import build_annotation_storage
from materialize.test_analytics.data.build_annotation.build_annotation_storage import (
    AnnotationErrorEntry,
)
from materialize.test_analytics.test_analytics_db import TestAnalyticsDb

# Unexpected failures, report them
ERROR_RE = re.compile(
    rb"""
    ^ .*
    ( segfault\ at
    | trap\ invalid\ opcode
    | general\ protection
    | has\ overflowed\ its\ stack
    | internal\ error:
    | \*\ FATAL:
    | was\ provided\ more\ than\ once,\ but\ cannot\ be\ used\ multiple\ times
    | (^|\ )fatal: # used in frontegg-mock
    | [Oo]ut\ [Oo]f\ [Mm]emory
    | memory\ allocation\ of\ [0-9]+\ bytes\ failed
    | memory\ utilization\ exceeded\ configured\ limits
    | cannot\ migrate\ from\ catalog
    | halting\ process: # Rust unwrap
    | fatal\ runtime\ error: # stack overflow
    # glibc heap-consistency aborts
    | (malloc|free|realloc|munmap_chunk)\(\):
    | double\ free\ or\ corruption
    | corrupted\ (size\ vs\.\ prev_size|double-linked\ list)
    | stack\ smashing\ detected
    | \[SQLsmith\] # Unknown errors are logged
    | \[SQLancer\] # Unknown errors are logged
    | \[SQLancer\+\+\] # Unknown errors are logged
    | environmentd:\ fatal: # startup failure
    | clusterd:\ fatal: # startup failure
    | error:\ Found\ argument\ '.*'\ which\ wasn't\ expected,\ or\ isn't\ valid\ in\ this\ context
    | environmentd\ .*\ unrecognized\ configuration\ parameter
    | cannot\ load\ unknown\ system\ parameter\ from\ catalog\ storage
    | SUMMARY:\ .*Sanitizer
    | primary\ source\ \w+\ seemingly\ dropped\ before\ subsource
    | :\ test\ timed\ out
    | :\ ci-cleanup\ workflow\ failed
    | very\ slow\ coordinator\ message
    | malicious\ package: # ci/lint-malicious-deps.sh
    | \ ANOM_ABEND\ .* (
        \ sig=(2|5|7|8|11|13) # INT, TRAP, BUS, FPE, SEGV, PIPE
        # These binaries unwind on panic. comm can name a worker thread.
        | \bexe="/usr/local/bin/(testdrive|balancerd)"\ .*\bsig=6\b
      )
    # \s\S is any character including newlines, so this matches multiline strings
    # non-greedy using ? so that we don't match all the result comparison issues into one block
    | ----------\ RESULT\ COMPARISON\ ISSUE\ START\ ----------[\s\S]*?----------\ RESULT\ COMPARISON\ ISSUE\ END\ ------------
    # cargo-fuzz crash, emitted by the cargo-fuzz mzcompose runner (one block
    # per failing target, with the crash input and a reproduce command)
    | ----------\ CARGO-FUZZ\ FAILURE\ START\ ----------[\s\S]*?----------\ CARGO-FUZZ\ FAILURE\ END\ ----------
    # failing property of an Antithesis run, emitted by test/antithesis-results
    | ----------\ ANTITHESIS\ FAILURE\ START\ ----------[\s\S]*?----------\ ANTITHESIS\ FAILURE\ END\ ----------
    # output consistency tests
    # | possibly\ invalid\ operation\ specification # disabled
    # for miri test summary
    | (FAIL|TIMEOUT)\s+\[\s*\d+\.\d+s\]
    # parallel-workload
    | Threads\ have\ not\ stopped\ within\ [0-9]+\ minutes,\ exiting\ hard
    # source-table migration
    | source-table-migration\ issue
    # sql logic tests
    | Rewrite\ SLT\ files\ locally\ with:\ [\s\S]*? ^EOF$
    | ^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z\s+thread\ '.*?'\ panicked\ at\ .*\n.*
    # rdkafka assertions
    | Assertion\ `.*'\ failed\.
    | Invalid\ data\ in\ source\ errors,\ saw\ retractions
    | \+\+\+\ Expected\ builds\ to\ be\ available,\ the\ build\ probably\ failed
    )
    .* $
    """,
    re.VERBOSE | re.MULTILINE,
)

# An Antithesis failure of ERROR_RE that links its report, as
# test/antithesis-results prints it.
ANTITHESIS_FAILURE_RE = re.compile(
    r"---------- ANTITHESIS FAILURE START ----------\n(?P<body>.*)\n"
    r"report: (?P<report>https://\S+)\n---------- ANTITHESIS FAILURE END ----------",
    re.DOTALL,
)

# Panics are multiline and our log lines of multiple services are interleaved,
# making them complex to handle in regular expressions, thus handle them
# separately.
# Example 1: launchdarkly-materialized-1  | 2025-02-08T16:40:57.296144Z  thread 'coordinator' panicked at [...]
# Example 2: [pod/environmentd-0/environmentd] 2025-02-08T16:40:57.296144Z  thread 'coordinator' panicked at [...]
PANIC_IN_SERVICE_START_RE = re.compile(
    rb"^(\[)?(?P<service>[^ ]*)(\s*\||\]) \d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z  thread '.*' panicked at "
)

TIMESTAMP_IN_PANIC_RE = re.compile(rb" \d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z ")

JOURNALCTL_LOG_LINE_RE = re.compile(
    rb"^[A-Z][a-z]{2} \d{2} \d{2}:\d{2}:\d{2} [^\s]+ (?P<msg>.+)"
)

# Example 1: launchdarkly-materialized-1  | global timestamp must always go up
# Example 2: [pod/environmentd-0/environmentd] Unknown collection identifier u2082
SERVICES_LOG_LINE_RE = re.compile(rb"^(\[)?(?P<service>[^ ]*)(\s*\||\]) (?P<msg>.*)$")

# Expected failures, don't report them
IGNORE_RE = re.compile(
    rb"""
    # Expected in restart test
    ( restart-materialized-1\ \ \|\ thread\ 'coordinator'\ panicked\ at\ 'can't\ persist\ timestamp
    # Expected in restart test
    | restart-materialized-1\ *\|\ thread\ 'coordinator'\ panicked\ at\ 'external\ operation\ .*\ failed\ unrecoverably.*
    # Expected in cluster test
    | cluster-clusterd[12]-1\ .*\ halting\ process:\ new\ timely\ configuration\ does\ not\ match\ existing\ timely\ configuration
    | cluster-clusterd1-1\ .*\ replica\ expired
    # Expected in cluster test-memory-limiter and test-memory-limiter-swap-size,
    # the latter matched by the 640 MiB heap limit of its small replica
    | cluster-clusterd1-1\ .*\ memory\ utilization\ exceeded\ configured\ limits
    | cluster-materialized-1\ .*\ memory\ utilization\ exceeded\ configured\ limits\ memory_usage=\d+\ memory_limit=671088640\b
    # Emitted by tests employing explicit mz_panic()
    | forced\ panic
    # Emitted by broken_statements.slt in order to stop panic propagation, as 'forced panic' will unwantedly panic the `environmentd` thread.
    | forced\ optimizer\ panic
    # Expected once compute cluster has panicked, brings no new information
    | timely\ communication\ error:
    # Expected once compute cluster has panicked, only happens in CI
    | aborting\ because\ propagate_crashes\ is\ enabled
    # Expected when CRDB is corrupted
    | restart-materialized-1\ .*relation\ \\"fence\\"\ does\ not\ exist
    # Expected when CRDB is corrupted
    | restart-materialized-1\ .*relation\ "consensus"\ does\ not\ exist
    # Will print a separate panic line which will be handled and contains the relevant information (new style)
    | internal\ error:\ .*\ unexpected\ panic\ during\ query\ optimization
    # RQG WMR optimizer soft panic, see database-issues#8741
    | Arrangements\ depended\ on\ by\ a\ non-delta\ join\ are\ absent
    # redpanda INFO logging
    | [Ll]arger\ sizes\ prevent\ running\ out\ of\ memory
    # Old versions won't support new parameters
    | (platform-checks|legacy-upgrade|upgrade-matrix|feature-benchmark)-materialized-.* \| .*cannot\ load\ unknown\ system\ parameter\ from\ catalog\ storage
    # Fencing warnings are OK in fencing/0dt tests
    | (txn-wal-fencing-mz_first-|platform-checks-mz_|parallel-workload-|data-ingest-|zippy-|legacy-upgrade-).* \| .*unexpected\ fence\ epoch
    | (txn-wal-fencing-mz_first-|platform-checks-mz_|parallel-workload-|data-ingest-|zippy-|legacy-upgrade-).* \| .*fenced\ by\ new\ catalog
    | (txn-wal-fencing-mz_first-|platform-checks-mz_|parallel-workload-|data-ingest-|zippy-|legacy-upgrade-).* \| .*starting\ catalog\ transaction:\ Durable\(Fence\(Epoch
    | (txn-wal-fencing-mz_first-|platform-checks-mz_|parallel-workload-|data-ingest-|zippy-|legacy-upgrade-).* \| .*fenced\ by\ envd
    | internal\ error:\ no\ AWS\ external\ ID\ prefix\ configured
    # For platform-checks upgrade tests
    | received\ persist\ state\ from\ the\ future
    | cannot\ load\ unknown\ system\ parameter\ from\ catalog\ storage(\ to\ set\ (default|configured)\ parameter)?
    # For tests we purposely trigger this error
    | skip-version-upgrade-materialized.* \| .* incompatible\ persist\ version\ \d+\.\d+\.\d+(-dev)?,\ current:\ \d+\.\d+\.\d+(-dev\.\d+)?,\ make\ sure\ to\ upgrade\ the\ catalog\ one\ version\ forward\ at\ a\ time
    # For 0dt upgrades
    | halting\ process:\ (unable\ to\ advance\ catalog\ upper|fenced\ out\ old\ deployment;\ rebooting\ as\ leader|this\ deployment\ has\ been\ fenced\ out|dependency\ since\ frontier\ is\ empty\ while\ dependent\ upper\ is\ not\ empty|code\ at\ version\ .*\ cannot\ read\ data\ with\ version)
    | zippy-materialized.* \| .* halting\ process:\ Server\ started\ with\ requested\ generation
    # Expected in the 0dt restarted-in-place-after-promotion workflow
    | 0dt-mz_restarted_in_place-1\ .*\ halting\ process:\ restarted\ in\ place,\ but\ deployment\ generation\ \d+\ has\ been\ promoted
    | there\ have\ been\ DDL\ that\ we\ need\ to\ react\ to;\ rebooting\ in\ read-only\ mode
    # Don't care for ssh problems
    | fatal:\ userauth_pubkey
    # Expected in Terraform tests if something else failed during the setup
    | mz-debug:\ fatal:\ failed\ to\ read\ kubeconfig
    # Fences without incrementing deploy generation
    | txn-wal-fencing-mz_first-.* \| .* unable\ to\ advance\ catalog\ upper
    | txn-wal-fencing-mz_first-.* \| .* fenced\ by\ envd
    # 0dt platform-checks have two envds running in parallel, thus high load, tests still succeed, so ignore noise
    | platform-checks-mz_.* \| .* was\ expired\ due\ to\ inactivity\.\ Did\ the\ machine\ go\ to\ sleep\?
    # This can happen in "K8s recovery: envd on failing node", but the test still succeeds, old environmentd will just be crashed, see database-issues#8749
    | \[pod/environmentd-0/environmentd\]\ .*\ (unable\ to\ advance\ catalog\ upper|fenced\ out\ old\ deployment;\ rebooting\ as\ leader|this\ deployment\ has\ been\ fenced\ out)
    | cannot\ load\ unknown\ system\ parameter
    # Occurs in Orchestratord test when restarting
    | comm="containerd"\ exe="/usr/local/bin/containerd"\ sig=11
    # Expected on AWS in RQG because of build
    | comm="check"\ exe="/usr/bin/qemu-
    # Handled by panic already
    | sqlancer.* \| .*internal\ error:\ entered\ unreachable\ code
    | sqlancer.* \| .*\("internal\ error:\ invalid\ input\ type"\)
    )
    """,
    re.VERBOSE | re.MULTILINE,
)

# Product limits (finding new limits) intentionally runs into the *actual*
# product limits. The normal IGNORE_RE doesn't allow filtering "out of memory"
# errors specific to a test, since it doesn't contain the test name
PRODUCT_LIMITS_FIND_IGNORE_RE = re.compile(
    rb"""
    ( Memory\ cgroup\ out\ of\ memory
    | [Oo]ut\ [Oo]f\ [Mm]emory
    | limits-materialized .* \| .* fatal\ runtime\ error:\ stack\ overflow
    | limits-materialized .* \| .* has\ overflowed\ its\ stack
    )
    """,
    re.VERBOSE | re.MULTILINE,
)

# `try` in misc/shlib/shlib.bash and `run_parallel` in parallel_task.py print a
# heading naming a command, its output, then FAILED_COMMAND_RE if it failed.
COMMAND_HEADING_RE = re.compile(r"^(?:---|\+\+\+) (?:✗ (?:\[[\d. ]+s\] )?)?(.+)$")
FAILED_COMMAND_RE = re.compile(r"^(?:\^\^\^ )?🚨 Failed: (.+)$")
# A failed libtest test's output, without the backtrace.
TEST_FAILURE_RE = re.compile(
    r"^---- .* stdout ----(?:\n(?!---- |failures:$|stack backtrace:$).*)*",
    re.MULTILINE,
)
# A rustc, Clippy, rustdoc, rustfmt or cargo-deny error. Requiring a location
# skips Cargo's own summaries, like "error: doctest failed".
COMPILER_ERROR_RE = re.compile(
    r"^error(?:\[[\w-]+\])?: .*\n *(?:-->|┌─) .*(?:\n(?!error|warning).+)*",
    re.MULTILINE,
)


@dataclass
class ErrorLog:
    match: bytes
    file: str
    max_lines: int | None = None


@dataclass
class Secret:
    secret: str
    file: str
    line: int
    detector_name: str


@dataclass
class JunitError:
    testclass: str
    testcase: str
    message: str
    text: str


@dataclass(kw_only=True, unsafe_hash=True)
class ObservedError(ObservedBaseError):
    # abstract class, do not instantiate
    error_message: str
    error_details: str | None = None
    additional_collapsed_error_details_header: str | None = None
    additional_collapsed_error_details: str | None = None
    error_type: str
    location: str
    location_url: str | None = None
    max_error_length: int = 10000
    max_details_length: int = 10000
    # Cut only in the markdown, so that a known issue's ci-regexp sees the
    # whole message.
    max_error_lines: int | None = None
    occurrences: int = 1
    report_url: str | None = None

    def error_message_as_markdown(self) -> str:
        message = self.error_message
        if self.max_error_lines is not None:
            lines = message.splitlines()
            if len(lines) > self.max_error_lines:
                n = self.max_error_lines // 2
                lines = [*lines[:n], "[...]", *lines[len(lines) - n :]]
            # Narrow enough that cropping to max_error_length keeps the last line.
            width = self.max_error_length // (self.max_error_lines + 1) - 1
            message = "\n".join(line[:width] for line in lines)
        return format_message_as_code_block(message, self.max_error_length)

    def error_details_as_markdown(self) -> str:
        if self.error_details is None:
            return ""

        return f"\n{format_message_as_code_block(self.error_details, self.max_details_length)}"

    def report_as_markdown(self) -> str:
        if self.report_url is None:
            return ""

        return f'\n<a href="{self.report_url}">Report</a>'

    def error_message_as_text(self) -> str:
        return crop_text(self.error_message, self.max_error_length)

    def error_details_as_text(self) -> str:
        if self.error_details is None:
            return ""

        return f"\n{crop_text(self.error_details, self.max_details_length)}"

    def location_as_markdown(self) -> str:
        if self.location_url is None:
            return self.location
        else:
            return f'<a href="{self.location_url}">{self.location}</a>'

    def additional_collapsed_error_details_as_markdown(self) -> str:
        if self.additional_collapsed_error_details is None:
            return ""

        assert self.additional_collapsed_error_details_header is not None

        return "\n" + dedent(f"""
                <details>
                    <summary>{self.additional_collapsed_error_details_header}</summary>
                    <pre>{self.additional_collapsed_error_details}</pre>
                </details>
            """).strip() + "\n\n"


@dataclass(kw_only=True, unsafe_hash=True)
class ObservedErrorWithIssue(ObservedError, WithIssue):
    issue_is_closed: bool
    issue_ignore_failure: bool

    def _get_issue_presentation(self) -> str:
        issue_presentation = (
            self.issue_number
            if isinstance(self.issue_number, str)
            else f"#{self.issue_number}"
        )
        if self.issue_is_closed:
            issue_presentation = f"{issue_presentation}, closed"

        return issue_presentation

    def _get_issue_id(self) -> str:
        if isinstance(self.issue_number, str):
            return self.issue_number
        return f"database-issues/{self.issue_number}"

    def to_text(self) -> str:
        return f"{self.error_type} {self.issue_title} ({self._get_issue_presentation()}) in {self.location}: {self.error_message_as_text()}{self.error_details_as_text()}"

    def to_markdown(self) -> str:
        ci_failures_url = f"https://ci.dev.materialize.com/#failures?issue={urllib.parse.quote(self._get_issue_id(), safe='')}"
        return f'<a href="{ci_failures_url}">{self.error_type}</a> <a href="{self.issue_url}">{self.issue_title} ({self._get_issue_presentation()})</a> in {self.location_as_markdown()}:\n{self.error_message_as_markdown()}{self.error_details_as_markdown()}{self.report_as_markdown()}{self.additional_collapsed_error_details_as_markdown()}'


@dataclass(kw_only=True, unsafe_hash=True)
class ObservedErrorWithLocation(ObservedError):
    def to_text(self) -> str:
        return f"{self.error_type} in {self.location}: {self.error_message_as_text()}{self.error_details_as_text()}"

    def to_markdown(self) -> str:
        ci_failures_url = f"https://ci.dev.materialize.com/#failures?content={urllib.parse.quote(self.error_message_as_text()[:2000], safe='')}"
        return f'<a href="{ci_failures_url}">{self.error_type}</a> in {self.location_as_markdown()}:\n{self.error_message_as_markdown()}{self.error_details_as_markdown()}{self.report_as_markdown()}{self.additional_collapsed_error_details_as_markdown()}'


@dataclass(kw_only=True, unsafe_hash=True)
class FailureInCoverageRun(ObservedError):

    @classmethod
    def from_junit(cls, error: JunitError) -> "FailureInCoverageRun":
        return cls(
            error_type="Failure",
            internal_error_type=(
                "UNKNOWN ERROR"
                if error.testcase == "Unit Tests"
                else "FAILURE_IN_COVERAGE_MODE"
            ),
            error_message="\n".join(filter(None, [error.message, error.text])),
            location=error.testcase,
        )

    def to_text(self) -> str:
        return f"{self.location}: {self.error_message_as_text()}"

    def to_markdown(self) -> str:
        return f"{self.location}:\n{self.error_message_as_markdown()}{self.additional_collapsed_error_details_as_markdown()}"


@dataclass
class Annotation:
    suite_name: str
    buildkite_job_id: str
    is_failure: bool
    ignore_failure: bool
    build_history_on_main: BuildHistory
    test_cmd: str
    test_desc: str
    unknown_errors: Sequence[ObservedBaseError] = field(default_factory=list)
    known_errors: Sequence[ObservedBaseError] = field(default_factory=list)

    def to_markdown(self, approx_max_length: int = 900_000) -> str:
        only_known_errors = len(self.unknown_errors) == 0 and len(self.known_errors) > 0
        no_errors = len(self.unknown_errors) == 0 and len(self.known_errors) == 0
        wrap_in_details = only_known_errors
        wrap_in_summary = only_known_errors

        build_link = f'<a href="#{self.buildkite_job_id}">{self.suite_name}</a>'
        outcome = (
            ("would have failed" if self.ignore_failure else "failed")
            if self.is_failure
            else "succeeded"
        )

        title = f"{build_link} {outcome}"

        if only_known_errors:
            title = f"{title} with known error logs"
        elif no_errors:
            title = f"{title}, but no error in logs found"

        markdown = title

        if self.build_history_on_main.has_entries():
            markdown += ", " + self.build_history_on_main.to_markdown()

        if wrap_in_summary:
            markdown = f"<summary>{markdown}</summary>\n"

        def errors_to_markdown(
            errors: Sequence[ObservedBaseError], available_length: int
        ) -> str:
            if len(errors) == 0:
                return ""

            error_markdown = ""
            for error in errors:
                if available_length <= 0:
                    error_markdown = error_markdown + "* Further errors exist!\n"
                    break

                if (
                    os.getenv("BUILDKITE_STEP_KEY") == "cargo-bench"
                    and isinstance(error, ObservedError)
                    and error.error_message.startswith("benchmark regressions:")
                    and error.error_details
                ):
                    heading = replace(error, error_details=None).to_markdown()
                    table = fit_regression_table(
                        error.error_details, available_length - len(heading.encode())
                    )
                    rendered = f"{heading}\n\n{table}\n"
                else:
                    rendered = error.to_markdown()
                entry = f"* {rendered}{error.occurrences_to_markdown()}\n"
                error_markdown += entry
                available_length -= len(entry.encode())

            return "\n" + error_markdown.strip()

        markdown += errors_to_markdown(
            self.unknown_errors, approx_max_length - len(markdown.encode())
        )
        markdown += errors_to_markdown(
            self.known_errors, approx_max_length - len(markdown.encode())
        )

        markdown += f"\n<details><summary>Test details & reproducer</summary>\n{self.test_desc}\n<pre>{self.test_cmd}</pre>\n</details>\n"

        if wrap_in_details:
            markdown = f"<details>{markdown}\n</details>"

        return markdown


def main() -> int:
    parser = argparse.ArgumentParser(
        prog="ci-annotate-errors",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description="""
ci-annotate-errors detects errors in junit xml as well as log files during CI
and finds associated open GitHub issues in Materialize repository.""",
    )

    parser.add_argument("--cloud-hostname", type=str)
    parser.add_argument("--test-cmd", type=str)
    parser.add_argument("--test-desc", type=str, default="")
    parser.add_argument("--test-result", type=int, default=0)
    parser.add_argument(
        "--log-start-at-last",
        type=str,
        help=(
            "For each log containing this marker, only scan from its last "
            "occurrence. Logs without the marker are scanned in full."
        ),
    )
    parser.add_argument(
        "--buildkite-log-until",
        metavar="MARKER",
        help="also search this job's log on Buildkite, up to the last MARKER",
    )
    parser.add_argument(
        "--command-step",
        action="store_true",
        help="limit analytics to this command attempt and its annotations",
    )
    parser.add_argument("log_files", nargs="*", help="log files to search in")
    args = parser.parse_args()

    test_analytics_config = create_test_analytics_config_with_hostname(
        args.cloud_hostname
    )
    test_analytics = TestAnalyticsDb(test_analytics_config)

    if args.command_step:
        # Coverage is displayed immediately, but belongs to the final attempt.
        coverage = []
        report = ci_util.junit_report_filename("coverage")
        if report.is_file():
            try:
                coverage = [
                    FailureInCoverageRun.from_junit(error)
                    for error in _get_errors_from_junit_file(str(report))
                ]
            except Exception as e:
                print(f"Could not read coverage report: {e}", file=sys.stderr)

        failed = bool(args.test_result) or any(
            e.internal_error_type == "UNKNOWN ERROR" for e in coverage
        )
        test_analytics.builds.add_build_job(was_successful=not failed)
        if failed or coverage:
            add_annotation_summary(test_analytics, is_failure=failed)
            store_errors(test_analytics, coverage)

    attempt = None
    if args.command_step and args.test_result:
        # The ledger needs both the job and the failure annotation. Save them
        # while fetching the log so a slow lookup can't hide the attempt.
        attempt = ThreadPoolExecutor(max_workers=1).submit(
            test_analytics.submit_updates
        )
        # Keep the error details on a separate queue until the job is stored.
        test_analytics = TestAnalyticsDb(test_analytics_config)

    with tempfile.TemporaryDirectory() as tmp:
        if args.buildkite_log_until:
            # Unlike output the caller captures, Buildkite's log has secrets redacted.
            try:
                args.log_files.insert(
                    0, write_buildkite_log(args.buildkite_log_until, tmp)
                )
            except Exception as e:
                if not args.test_result:
                    raise
                print(f"Could not retrieve the Buildkite job log: {e}", file=sys.stderr)
                # Let the unexplained failure path record the failed attempt.
                args.test_desc += (
                    f"\nCould not retrieve the job log (exit status {args.test_result}).\n"
                    f"<pre>{html.escape(str(e))}</pre>\n"
                    "See the linked job for the command output."
                )

        number_of_unknown_errors, ignore_failure = annotate_logged_errors(
            args.log_files,
            test_analytics,
            args.test_cmd,
            args.test_desc,
            args.test_result,
            args.log_start_at_last,
            command_step=args.command_step,
        )

    # Include connection retries and notification settings in the budget.
    if args.command_step:
        signal.alarm(30)
    try:
        if attempt is not None:
            attempt.result()
        test_analytics.submit_updates()
    except Exception as e:
        if not isinstance(e, TestAnalyticsUploadError):
            print(traceback.format_exc())

        # An error during an upload must never cause the build to fail
        test_analytics.on_upload_failed(e)
    finally:
        if args.command_step:
            signal.alarm(0)

    if ignore_failure and args.test_result:
        print(
            "+++ IGNORING TEST FAILURE: Caused by a known issue annotated with `ci-ignore-failure: true`",
            file=sys.stderr,
        )
        return 0

    if not args.test_result and number_of_unknown_errors:
        print(
            "+++ Test succeeded, but unknown errors found in logs, marking as failed",
            file=sys.stderr,
        )
        return 1

    return args.test_result


def annotate_errors(
    unknown_errors: Sequence[ObservedBaseError],
    known_errors: Sequence[ObservedBaseError],
    build_history_on_main: BuildHistory,
    test_analytics_db: TestAnalyticsDb,
    test_cmd: str,
    test_desc: str,
    test_result: int,
    ignore_failure: bool,
    command_step: bool,
) -> None:
    assert len(unknown_errors) > 0 or len(known_errors) > 0
    annotation_style = "info" if not unknown_errors else "error"
    unknown_errors = group_identical_errors(unknown_errors)
    known_errors = group_identical_errors(known_errors)
    is_failure = len(unknown_errors) > 0 or test_result != 0

    annotation = Annotation(
        suite_name=get_suite_name(),
        buildkite_job_id=os.getenv("BUILDKITE_JOB_ID", ""),
        is_failure=is_failure,
        ignore_failure=ignore_failure,
        build_history_on_main=build_history_on_main,
        unknown_errors=unknown_errors,
        known_errors=known_errors,
        test_cmd=test_cmd,
        test_desc=test_desc,
    )

    add_annotation_raw(style=annotation_style, markdown=annotation.to_markdown())

    store_annotation_in_test_analytics(test_analytics_db, annotation, command_step)


def annotate_unexplained_failure(
    test_analytics: TestAnalyticsDb,
    test_cmd: str,
    test_desc: str,
    test_result: int,
    build_history_on_main: BuildHistory | None = None,
    log_file: str | None = None,
    command_step: bool = False,
) -> None:
    """
    Safety net: the test failed, but there are no unknown or known errors to
    explain it with, so annotate the failure anyway so that it doesn't go
    unnoticed, with the end of `log_file` and the current failures on main
    branch.
    """
    # For commands the pre-exit hook already checked the agent's final status.
    if (
        ui.env_is_truthy("BUILDKITE")
        and test_result != 0
        and (command_step or not job_was_canceled())
    ):
        annotation = Annotation(
            suite_name=get_suite_name(),
            buildkite_job_id=os.getenv("BUILDKITE_JOB_ID", ""),
            is_failure=True,
            build_history_on_main=(
                build_history_on_main
                if build_history_on_main is not None
                else get_failures_on_main(test_analytics)
            ),
            unknown_errors=[],
            known_errors=[],
            test_cmd=test_cmd,
            test_desc=test_desc,
            ignore_failure=False,
        )
        markdown = annotation.to_markdown()
        if log_file:
            markdown += "\n    [...]"
            with open(log_file, errors="replace") as f:
                for line in deque(f, 20):
                    markdown += f"\n    {line.rstrip()[:500]}"
        add_annotation_raw(style="error", markdown=markdown)

        store_annotation_in_test_analytics(test_analytics, annotation, command_step)


def group_identical_errors(
    errors: Sequence[ObservedBaseError],
) -> Sequence[ObservedBaseError]:
    errors_with_counts: dict[ObservedBaseError, int] = {}

    for error in errors:
        errors_with_counts[error] = 1 + errors_with_counts.get(error, 0)

    consolidated_errors = []

    for error, count in errors_with_counts.items():
        error.occurrences = count
        consolidated_errors.append(error)

    return consolidated_errors


def annotate_logged_errors(
    log_files: list[str],
    test_analytics: TestAnalyticsDb,
    test_cmd: str,
    test_desc: str,
    test_result: int,
    log_start_at_last: str | None = None,
    command_step: bool = False,
) -> tuple[int, bool]:
    """
    Returns the number of unknown errors, 0 when all errors are known or there
    were no errors logged as well as whether to ignore the test having failed.
    This will be used to fail a test even if the test itself succeeded, as long
    as it had any unknown error logs.
    """
    # A command's Buildkite log is linked directly to the job.
    artifacts_future = (
        None
        if command_step or not log_files
        else ThreadPoolExecutor().submit(ci_util.get_artifacts)
    )

    errors = get_errors(log_files, log_start_at_last)

    if not errors:
        if not command_step:
            test_analytics.builds.add_build_job(was_successful=test_result == 0)
        # No error pattern was detected in the logs and no junit report
        # contains an error, but the test may still have failed.
        annotate_unexplained_failure(
            test_analytics,
            test_cmd,
            test_desc,
            test_result,
            # Avoid further history requests if the log API is down.
            build_history_on_main=(
                None
                if log_files
                else BuildHistory(os.getenv("BUILDKITE_PIPELINE_SLUG", ""), "main", [])
            ),
            log_file=log_files[0] if log_files else None,
            command_step=command_step,
        )
        return (0, False)

    step_key: str = os.getenv("BUILDKITE_STEP_KEY", "")
    buildkite_label: str = os.getenv("BUILDKITE_LABEL", "")

    token = os.getenv("GITHUB_CI_ISSUE_REFERENCE_CHECKER_TOKEN") or os.getenv(
        "GITHUB_TOKEN"
    )
    # The first matching issue wins, so Linear issues come first. Issues moved
    # from database-issues to Linear stay behind closed with the same
    # ci-regexp.
    unknown_errors: list[ObservedBaseError] = []
    known_issues: list[KnownGitHubIssue] = []
    try:
        known_issues, invalid_linear = get_known_issues_from_linear()
        unknown_errors.extend(invalid_linear)
        github_issues, invalid_github = get_known_issues_from_github(token)
        known_issues.extend(github_issues)
        unknown_errors.extend(invalid_github)
    except Exception:
        if not command_step:
            raise
        traceback.print_exc()

    job = os.getenv("BUILDKITE_JOB_ID")

    known_errors: list[ObservedBaseError] = []
    ignore_failure: bool = False

    # Keep track of known errors so we log each only once
    already_reported_issue_numbers: set[int | str] = set()

    def handle_error(
        error_message: str,
        error_details: str | None,
        location: str,
        location_url: str | None,
        additional_collapsed_error_details_header: str | None = None,
        additional_collapsed_error_details: str | None = None,
        report_url: str | None = None,
        max_error_lines: int | None = None,
    ):
        search_string = error_message.encode()
        if error_details is not None:
            search_string += ("\n" + error_details).encode()

        for issue in known_issues:
            match = issue.regex.search(for_github_re(search_string))
            if match and issue.info["state"] == "OPEN":
                if issue.apply_to and issue.apply_to not in (
                    step_key.lower(),
                    buildkite_label.lower().rstrip("01234567889 "),
                ):
                    continue
                if issue.location and issue.location != location:
                    continue

                if issue.info["number"] not in already_reported_issue_numbers:
                    known_errors.append(
                        ObservedErrorWithIssue(
                            error_message=error_message,
                            error_details=error_details,
                            error_type="Known issue",
                            internal_error_type="KNOWN_ISSUE",
                            issue_url=issue.info["url"],
                            issue_title=issue.info["title"],
                            issue_number=issue.info["number"],
                            issue_is_closed=False,
                            issue_ignore_failure=issue.ignore_failure,
                            location=location,
                            location_url=location_url,
                            additional_collapsed_error_details=additional_collapsed_error_details,
                            additional_collapsed_error_details_header=additional_collapsed_error_details_header,
                            report_url=report_url,
                            max_error_lines=max_error_lines,
                        )
                    )
                    already_reported_issue_numbers.add(issue.info["number"])
                break
        else:
            for issue in known_issues:
                match = issue.regex.search(for_github_re(search_string))
                if match and issue.info["state"] == "CLOSED":
                    if issue.apply_to and issue.apply_to not in (
                        step_key.lower(),
                        buildkite_label.lower().rstrip("01234567889 "),
                    ):
                        continue
                    if issue.location and issue.location != location:
                        continue

                    if issue.info["number"] not in already_reported_issue_numbers:
                        unknown_errors.append(
                            ObservedErrorWithIssue(
                                error_message=error_message,
                                error_details=error_details,
                                error_type="Potential regression",
                                internal_error_type="POTENTIAL_REGRESSION",
                                issue_url=issue.info["url"],
                                issue_title=issue.info["title"],
                                issue_number=issue.info["number"],
                                issue_is_closed=True,
                                issue_ignore_failure=False,  # Never ignore regressions
                                location=location,
                                location_url=location_url,
                                additional_collapsed_error_details=additional_collapsed_error_details,
                                additional_collapsed_error_details_header=additional_collapsed_error_details_header,
                                report_url=report_url,
                                max_error_lines=max_error_lines,
                            )
                        )
                        already_reported_issue_numbers.add(issue.info["number"])
                    break
            else:
                unknown_errors.append(
                    ObservedErrorWithLocation(
                        error_message=error_message,
                        error_details=error_details,
                        location=location,
                        location_url=location_url,
                        error_type="Unknown error",
                        internal_error_type="UNKNOWN ERROR",
                        additional_collapsed_error_details=additional_collapsed_error_details,
                        additional_collapsed_error_details_header=additional_collapsed_error_details_header,
                        report_url=report_url,
                        max_error_lines=max_error_lines,
                    )
                )

    if errors:
        artifacts = artifacts_future.result() if artifacts_future else []
        for error in errors:
            if isinstance(error, ErrorLog):
                for artifact in artifacts:
                    if artifact["job_id"] == job and artifact["path"] == error.file:
                        location: str = error.file
                        location_url = get_artifact_url(artifact)
                        break
                else:
                    location: str = error.file
                    # The job's own log is not an artifact.
                    location_url = f"#{job}" if location == "buildkite.log" else None

                message = error.match.decode("utf-8", errors="replace")
                report_url = None
                # A link in the code block that shows the message is not
                # clickable, so the report of an Antithesis failure moves out.
                if block := ANTITHESIS_FAILURE_RE.fullmatch(message):
                    message, report_url = block["body"], block["report"]
                handle_error(
                    message,
                    None,
                    location,
                    location_url,
                    report_url=report_url,
                    max_error_lines=error.max_lines,
                )
            elif isinstance(error, JunitError):
                if "in Code Coverage" in error.text or "covered" in error.message:
                    known_errors.append(FailureInCoverageRun.from_junit(error))
                else:
                    # JUnit error
                    all_error_details_raw = error.text
                    all_error_detail_parts = all_error_details_raw.split(
                        JUNIT_ERROR_DETAILS_SEPARATOR
                    )
                    error_details = all_error_detail_parts[0]

                    if len(all_error_detail_parts) == 3:
                        additional_collapsed_error_details_header = (
                            all_error_detail_parts[1]
                        )
                        additional_collapsed_error_details = all_error_detail_parts[2]
                    elif len(all_error_detail_parts) == 1:
                        additional_collapsed_error_details_header = None
                        additional_collapsed_error_details = None
                    else:
                        raise RuntimeError(
                            f"Unexpected error details format: {all_error_details_raw}"
                        )

                    handle_error(
                        error_message=error.message,
                        error_details=error_details,
                        location=error.testcase,
                        location_url=None,
                        additional_collapsed_error_details_header=additional_collapsed_error_details_header,
                        additional_collapsed_error_details=additional_collapsed_error_details,
                    )
            elif isinstance(error, Secret):
                for artifact in artifacts:
                    if artifact["job_id"] == job and artifact["path"] == error.file:
                        location: str = error.file
                        location_url = get_artifact_url(artifact)
                        break
                else:
                    location: str = error.file
                    location_url = None

                handle_error(
                    f"Secret found on line {error.line}: {error.secret}",
                    f"Detector: {error.detector_name}. Don't print out secrets in tests/logs and revoke them immediately. Mark false positives in misc/shlib/shlib.bash's trufflehog_jq_filter_(logs|common)",
                    location,
                    location_url,
                )
            else:
                raise RuntimeError(f"Unexpected error type: {type(error)}")

    ignore_failure = bool(known_errors) and not unknown_errors
    if not unknown_errors:
        for error in known_errors:
            if not isinstance(error, ObservedErrorWithIssue):
                ignore_failure = False
                break
            elif error.issue_ignore_failure == False:
                ignore_failure = False
                break

    if not command_step:
        # A log error can fail a passing test. The insert commits separately
        # from the update for workflows that have already recorded their job.
        test_analytics.builds.add_build_job(
            was_successful=not test_result and not unknown_errors
        )
    build_history_on_main = get_failures_on_main(test_analytics)
    if unknown_errors or known_errors:
        try:
            annotate_errors(
                unknown_errors,
                known_errors,
                build_history_on_main,
                test_analytics,
                test_cmd,
                test_desc,
                test_result,
                ignore_failure,
                command_step,
            )
        except Exception as e:
            print(f"Annotating failed, continuing: {e}")
    else:
        # Errors were detected in the logs, but all of them were classified
        # away, yet the test may still have failed.
        annotate_unexplained_failure(
            test_analytics,
            test_cmd,
            test_desc,
            test_result,
            build_history_on_main,
            command_step=command_step,
        )

    if not command_step:
        store_known_issues_in_test_analytics(test_analytics, known_issues)

    return (len(unknown_errors), ignore_failure)


def get_errors(
    log_file_names: list[str], log_start_at_last: str | None = None
) -> list[ErrorLog | JunitError | Secret]:
    error_logs = []
    for log_file_name in log_file_names:
        if "junit_" in log_file_name:
            error_logs.extend(_get_errors_from_junit_file(log_file_name))
        elif log_file_name == "trufflehog.log":
            error_logs.extend(_get_errors_from_trufflehog(log_file_name))
        else:
            error_logs.extend(
                _get_errors_from_log_file(log_file_name, log_start_at_last)
            )

    return error_logs


def _get_errors_from_junit_file(log_file_name: str) -> list[JunitError]:
    error_logs = []
    try:
        xml = JUnitXml.fromfile(log_file_name)
    except ParseError as e:
        # Ignore empty files
        if "no element found: line 1, column 0" in str(e):
            return error_logs
        else:
            raise
    for suite in xml:
        for testcase in suite:
            for result in testcase.result:
                if not isinstance(result, Error) and not isinstance(result, Failure):
                    continue
                error_logs.append(
                    JunitError(
                        testcase.classname,
                        testcase.name,
                        (result.message or "").replace("&#10;", "\n"),
                        result.text or "",
                    )
                )
    return error_logs


def _get_errors_from_trufflehog(log_file_name: str) -> list[Secret]:
    error_logs = []
    with open(log_file_name) as f:
        for line in f:
            data = json.loads(line)
            # Only report each secret once
            for error_log in error_logs:
                if error_log.secret == data["Raw"]:
                    break
            else:
                error_logs.append(
                    Secret(
                        data["Raw"],
                        data["SourceMetadata"]["Data"]["Filesystem"]["file"],
                        data["SourceMetadata"]["Data"]["Filesystem"]["line"],
                        data["DetectorName"],
                    )
                )
    return error_logs


def _get_errors_from_log_file(
    log_file_name: str, log_start_at_last: str | None = None
) -> list[ErrorLog]:
    error_logs = []
    with open(log_file_name, "r+") as f:
        try:
            data: Any = mmap.mmap(f.fileno(), 0)
        except ValueError:
            # empty file, ignore
            return error_logs

        start_position = 0
        if log_start_at_last is not None:
            marker_position = data.rfind(log_start_at_last.encode())
            if marker_position >= 0:
                start_position = marker_position

        if os.path.basename(log_file_name) == "buildkite.log":
            log_file_name = "buildkite.log"
        error_logs.extend(_collect_errors_in_logs(data, log_file_name, start_position))
        error_logs.extend(
            _collect_service_panics_in_logs(data, log_file_name, start_position)
        )
        if log_file_name == "buildkite.log":
            log = data[start_position:].decode(errors="replace")
            error_logs.extend(_collect_failures_in_buildkite_log(log))

    return error_logs


def _collect_failures_in_buildkite_log(log: str) -> list[ErrorLog]:
    """Returns the innermost failed commands, else the failed tests, else the
    compiler errors."""
    lines = log.splitlines()
    headings: dict[str, int] = {}
    blocks: list[tuple[int, int, str]] = []
    for i, line in enumerate(lines):
        if failed := FAILED_COMMAND_RE.match(line):
            if failed[1] in headings:
                blocks.append((headings[failed[1]], i, failed[1]))
        elif heading := COMMAND_HEADING_RE.match(line):
            headings[heading[1]] = i

    def output(block: tuple[int, int, str]) -> str:
        start, end, _ = block
        return "\n".join(l for l in lines[start + 1 : end] if l != "^^^ +++")

    def inside(a: tuple[int, int, str], b: tuple[int, int, str]) -> bool:
        return b[0] < a[0] and a[1] < b[1]

    def failure(text: str, location: str) -> ErrorLog:
        text = text.strip("\n")
        # A ci-regexp like `A.*B` takes 10 s on 1 MB of output that repeats A.
        if len(text) > 100_000:
            text = f"{text[:50_000]}\n[...]\n{text[-50_000:]}"
        return ErrorLog(text.encode(), location, max_lines=20)

    blocks.sort()
    failures = []
    for block in blocks:
        if any(inside(b, block) for b in blocks):
            continue
        # The failed commands around `block`, outermost first, then `block`.
        chain = [b for b in blocks if inside(block, b)] + [block]
        text = output(block)
        # A check like check-slack-links.sh prints what is wrong, then runs
        # `try false`.
        if not text.strip() and len(chain) > 1:
            text = output(chain[-2])
        location = " › ".join(f"`{name}`" for _, _, name in chain)
        failures.append(failure(text, location))
    if failures:
        return failures
    # Test failures go first: a doctest that fails to compile prints its
    # compiler errors inside its test output.
    for pattern in (TEST_FAILURE_RE, COMPILER_ERROR_RE):
        if errors := [failure(m[0], "buildkite.log") for m in pattern.finditer(log)]:
            return errors
    return []


def _collect_errors_in_logs(
    data: Any, log_file_name: str, start_position: int = 0
) -> list[ErrorLog]:
    collected_errors = []

    for match in ERROR_RE.finditer(data, start_position):
        error = match.group(0)
        # A failing Antithesis property is a failure whatever its details say.
        if IGNORE_RE.search(error) and not error.startswith(b"---------- ANTITHESIS"):
            continue
        label = os.getenv("BUILDKITE_LABEL")
        if (
            label
            and label.startswith("Product limits (finding new limits) ")
            and PRODUCT_LIMITS_FIND_IGNORE_RE.search(error)
        ):
            continue
        # environmentd segfaults during normal shutdown in coverage builds, see database-issues#5980
        # Ignoring this in regular ways would still be quite spammy.
        if (
            b"environmentd" in error
            and b"segfault at" in error
            and ui.env_is_truthy("CI_COVERAGE_ENABLED")
        ):
            continue
        if log_file_name == "journalctl-merge.log":
            if journalctl_match := JOURNALCTL_LOG_LINE_RE.match(error):
                error = journalctl_match.group("msg")
        collected_errors.append(ErrorLog(error, log_file_name))

    return collected_errors


def _collect_service_panics_in_logs(
    data: Any, log_file_name: str, start_position: int = 0
) -> list[ErrorLog]:
    collected_panics = []

    open_panics: dict[bytes, bytes] = {}
    data.seek(start_position)

    def flush_open_panic(service: bytes) -> None:
        # A panic whose following log line we never saw: a second panic of the
        # same service interleaving, or a panic at end of file. Emit it without
        # its trailing message rather than crashing the annotator. Both cases
        # are otherwise rare enough that losing the message is acceptable.
        panic_without_ts = TIMESTAMP_IN_PANIC_RE.sub(b"", open_panics.pop(service))
        if not IGNORE_RE.search(panic_without_ts):
            collected_panics.append(ErrorLog(panic_without_ts, log_file_name))

    for line in iter(data.readline, b""):
        # Don't try to match regexes on HUGE lines, since it can take too long
        line = line.rstrip(b"\n")[:8192]
        if match := PANIC_IN_SERVICE_START_RE.match(line):
            service = match.group("service")
            if service in open_panics:
                flush_open_panic(service)
            open_panics[service] = line
        elif open_panics:
            if match := SERVICES_LOG_LINE_RE.match(line):
                # Handling every services.log line here, filter to
                # handle only the ones which are currently in a panic
                # handler:
                if panic_start := open_panics.get(match.group("service")):
                    panic_without_ts = TIMESTAMP_IN_PANIC_RE.sub(b"", panic_start)
                    del open_panics[match.group("service")]
                    if IGNORE_RE.search(match.group(0)):
                        continue
                    collected_panics.append(
                        ErrorLog(
                            panic_without_ts + b" " + match.group("msg"), log_file_name
                        )
                    )
    for service in list(open_panics):
        flush_open_panic(service)

    return collected_panics


def crop_text(text: str | None, max_length: int = 10_000) -> str:
    if text is None:
        return ""

    if len(text) > max_length:
        text = text[:max_length] + " [...]"

    return text


def fit_regression_table(table: str, budget: int) -> str:
    """Keep complete regression rows within the annotation's remaining byte budget."""
    data = table.encode()
    if len(data) <= budget:
        return table
    row_count = len(data.splitlines()) - 2
    notice = f"{row_count} regression rows omitted."
    # Reserve room for the omission notice before taking the last complete line.
    prefix = data[: max(0, budget - len(notice) - 2)].rpartition(b"\n")[0]
    shown = max(0, prefix.count(b"\n") - 1)
    if not shown:
        return notice
    return f"{prefix.decode()}\n\n{row_count - shown} regression rows omitted."


def sanitize_text(text: str, max_length: int = 4_000) -> str:
    text = crop_text(text, max_length)
    text = text.replace("```", r"\`\`\`")
    return text


def get_failures_on_main(test_analytics: TestAnalyticsDb) -> BuildHistory:
    pipeline_slug = os.getenv("BUILDKITE_PIPELINE_SLUG")
    step_key = os.getenv("BUILDKITE_STEP_KEY")
    parallel_job = os.getenv("BUILDKITE_PARALLEL_JOB")
    assert pipeline_slug is not None
    assert step_key is not None

    if parallel_job is not None:
        parallel_job = int(parallel_job)

    try:
        build_history = (
            test_analytics.build_history.get_recent_build_job_failures_on_main(
                pipeline=pipeline_slug,
                step_key=step_key,
                parallel_job_index=parallel_job,
            )
        )

        if len(build_history.last_build_step_outcomes) < 5:
            print(
                f"Loading build history from test analytics did not provide enough data ({len(build_history.last_build_step_outcomes)} entries)"
            )
        else:
            return build_history
    except Exception as e:
        test_analytics.on_data_retrieval_failed(e)

    print("Loading build history from buildkite instead")
    try:
        return _get_failures_on_main_from_buildkite(
            pipeline_slug=pipeline_slug, step_key=step_key, parallel_job=parallel_job
        )
    except Exception as e:
        # Build history is informational, so a failure here (e.g. a Buildkite
        # API hiccup) must not crash the annotator and turn an otherwise
        # green job red.
        print(
            f"Loading build history from buildkite failed, continuing without it: {e}"
        )
        return BuildHistory(
            pipeline=pipeline_slug, branch="main", last_build_step_outcomes=[]
        )


# Number of previous main builds the annotation reports on, plus one to account
# for the current build, which the fetch below cannot exclude.
BUILD_HISTORY_BUILD_COUNT = 5 + 1
# Buildkite serializes each build with all of its jobs, so a page of 100 takes
# tens of seconds. Small pages keep the common case, a pipeline whose main
# builds are all scheduled, down to a single quick request.
BUILDS_PER_FETCH = 10
# The test pipeline runs the suite once per schedule but builds images on every
# merge, so its scheduled builds are sparse and need several fetches. The bound
# stops us from paging through all of main when a step key does not occur at all,
# for instance right after it got renamed.
MAX_BUILD_FETCHES = 20


def _fetch_main_builds_running_tests(pipeline_slug: str) -> list[Any]:
    """Fetches the most recent main builds that ran the test suite.

    A push to main only builds and publishes images, it runs no test step at all
    (see the `BUILDKITE_SOURCE` check in ci/mkpipeline.py), so only the scheduled
    builds carry step outcomes. Buildkite's API cannot filter on the build
    source, hence the paging until enough scheduled builds are collected.

    Manually triggered main builds do run the suite but are skipped as well.
    They are too rare to be worth telling apart from the merge builds.
    """
    builds = []

    for page in range(1, MAX_BUILD_FETCHES + 1):
        builds_data = builds_api.get_builds(
            pipeline_slug=pipeline_slug,
            max_fetches=1,
            first_page=page,
            branch="main",
            # also include builds that are still running (the relevant build step may already have completed)
            build_states=["running", "passed", "failing", "failed"],
            items_per_page=BUILDS_PER_FETCH,
        )

        if not builds_data:
            break

        builds.extend(
            build for build in builds_data if build.get("source") == "schedule"
        )

        if len(builds) >= BUILD_HISTORY_BUILD_COUNT:
            break
    else:
        print(
            f"Giving up on finding {BUILD_HISTORY_BUILD_COUNT} scheduled builds of pipeline {pipeline_slug} after {MAX_BUILD_FETCHES} fetches"
        )

    del builds[BUILD_HISTORY_BUILD_COUNT:]
    return builds


def _get_failures_on_main_from_buildkite(
    pipeline_slug: str, step_key: str, parallel_job: int | None
) -> BuildHistory:
    step_name = os.getenv("BUILDKITE_LABEL") or step_key
    current_build_number = os.getenv("BUILDKITE_BUILD_NUMBER")
    assert step_name is not None
    assert current_build_number is not None

    # This is only supposed to be invoked when the build step failed.
    builds_data = _fetch_main_builds_running_tests(pipeline_slug)

    no_entries_result = BuildHistory(
        pipeline=pipeline_slug, branch="main", last_build_step_outcomes=[]
    )

    if not builds_data:
        print(f"Got no finished builds of pipeline {pipeline_slug}")
        return no_entries_result
    else:
        print(f"Fetched {len(builds_data)} builds of pipeline {pipeline_slug}")

    build_step_matcher = BuildStepMatcher(step_key, parallel_job)
    last_build_step_outcomes = extract_build_step_outcomes(
        builds_data,
        selected_build_steps=[build_step_matcher],
        build_step_states=BUILDKITE_RELEVANT_COMPLETED_BUILD_STEP_STATES,
    )

    # remove the current build
    last_build_step_outcomes = [
        outcome
        for outcome in last_build_step_outcomes
        if outcome.build_number != current_build_number
    ]

    if len(last_build_step_outcomes) > 8:
        # the number of build steps might be higher than the number of requested builds due to retries
        last_build_step_outcomes = last_build_step_outcomes[:8]

    if not last_build_step_outcomes:
        print(
            f"The {len(builds_data)} last fetched builds do not contain a completed build step matching {build_step_matcher}"
        )
        return no_entries_result

    return BuildHistory(
        pipeline=pipeline_slug,
        branch="main",
        last_build_step_outcomes=[
            BuildHistoryEntry(entry.web_url_to_job, entry.passed)
            for entry in last_build_step_outcomes
        ],
    )


def job_was_canceled() -> bool:
    if ui.env_is_truthy("BUILDKITE_JOB_CANCELLED"):
        return True

    if os.getenv("BUILDKITE_AGENT_JOB_API_SOCKET"):
        try:
            result = subprocess.run(
                [
                    "buildkite-agent",
                    "env",
                    "get",
                    "--format=plain",
                    "BUILDKITE_JOB_CANCELLED",
                ],
                capture_output=True,
                text=True,
                timeout=5,
            )
            if result.returncode == 0 and result.stdout.strip() == "true":
                return True
        except (OSError, subprocess.TimeoutExpired):
            pass

    pipeline_slug = os.getenv("BUILDKITE_PIPELINE_SLUG")
    build_number = os.getenv("BUILDKITE_BUILD_NUMBER")
    job_id = os.getenv("BUILDKITE_JOB_ID")
    url = f"organizations/materialize/pipelines/{pipeline_slug}/builds/{build_number}"
    build = generic_api.get(url, {})
    for job in build["jobs"]:
        if job["id"] == job_id:
            return job["state"] in ("canceling", "canceled")
    raise ValueError("Job not found")


def write_buildkite_log(until: str, directory: str) -> str:
    log = ""
    # The agent uploads the log in chunks, so `until` can take a moment to show.
    for _ in range(30):
        log = logs_api.download_log(
            os.environ["BUILDKITE_PIPELINE_SLUG"],
            int(os.environ["BUILDKITE_BUILD_NUMBER"]),
            os.environ["BUILDKITE_JOB_ID"],
        )
        if until in log:
            break
        time.sleep(2)
    path = os.path.join(directory, "buildkite.log")
    with open(path, "w") as f:
        f.write(log.rsplit(until, 1)[0])
    return path


def get_suite_name(include_retry_info: bool = True) -> str:
    suite_name = os.getenv("BUILDKITE_LABEL", "Unknown Test")

    if include_retry_info:
        retry_count = get_retry_count()
        if retry_count > 0:
            suite_name += f" (#{retry_count + 1})"

    return suite_name


def get_retry_count() -> int:
    return int(os.getenv("BUILDKITE_RETRY_COUNT", "0"))


def format_message_as_code_block(
    error_message: str | None, max_length: int = 10_000
) -> str:
    if not error_message:
        return ""

    # Don't have too huge output, so truncate
    return f"```\n{sanitize_text(error_message, max_length)}\n```"


def store_known_issues_in_test_analytics(
    test_analytics: TestAnalyticsDb, known_issues: list[KnownGitHubIssue]
) -> None:
    if os.getenv("BUILDKITE_PIPELINE_SLUG") == "test":
        # Too slow, run only on slower pipelines. We don't need the updates to be immediate anyway.
        return
    for issue in known_issues:
        test_analytics.known_issues.add_or_update_issue(issue)


def add_annotation_summary(test_analytics: TestAnalyticsDb, is_failure: bool) -> None:
    test_analytics.build_annotations.add_annotation(
        build_annotation_storage.AnnotationEntry(
            test_suite=get_suite_name(include_retry_info=False),
            test_retry_count=get_retry_count(),
            is_failure=is_failure,
        ),
    )


def store_annotation_in_test_analytics(
    test_analytics: TestAnalyticsDb, annotation: Annotation, command_step: bool
) -> None:
    if not command_step:
        # Unknown errors can fail an otherwise successful test.
        test_analytics.builds.update_build_job_success(
            was_successful=not annotation.is_failure
        )
        add_annotation_summary(test_analytics, annotation.is_failure)

    store_errors(
        test_analytics, chain(annotation.known_errors, annotation.unknown_errors)
    )


def store_errors(
    test_analytics: TestAnalyticsDb, errors: Iterable[ObservedBaseError]
) -> None:
    error_entries = [
        AnnotationErrorEntry(
            error_type=error.internal_error_type,
            message=error.to_text(),
            issue=(
                (
                    error.issue_number
                    if isinstance(error.issue_number, str)
                    else f"database-issues/{error.issue_number}"
                )
                if isinstance(error, WithIssue)
                else None
            ),
            occurrence_count=error.occurrences,
        )
        for error in errors
    ]

    test_analytics.build_annotations.add_errors(error_entries)


if __name__ == "__main__":
    sys.exit(main())
