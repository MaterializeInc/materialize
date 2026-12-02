# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.
#
# mzcompose.py — runs Docker Compose with Materialize customizations.

"""Command-line driver for mzcompose.

This module is the main user interface to mzcompose, which looks much like
Docker Compose but adds several Materialize-specific features.

NOTE(benesch): Much of the complexity here is very delicate argument parsing to
ensure that the correct command line flags are forwarded to Docker Compose in
just the right way. This stretches the limit of argparse, but that complexity
has been carefully managed. If you are tempted to refactor the argument parsing
code, please talk to me first!
"""

from __future__ import annotations

import argparse
import enum
import inspect
import json
import os
import shlex
import subprocess
import sys
import webbrowser
from collections.abc import Sequence
from pathlib import Path
from typing import IO, Any

import junit_xml
import shtab
from humanize import naturalsize
from semver.version import Version

from materialize import MZ_ROOT, ci_util, mzbuild, shell_completion, spawn, ui
from materialize.docker import image_suffix
from materialize.mzcompose.composition import (
    Composition,
    UnknownCompositionError,
)
from materialize.mzcompose.services.sql_server import SqlServer
from materialize.mzcompose.test_result import TestResult
from materialize.ui import UIError
from materialize.util import redact_secrets

RECOMMENDED_MIN_MEM = 7 * 1024**3  # 7GiB
RECOMMENDED_MIN_CPUS = 2

JUNIT_ERROR_DETAILS_SEPARATOR = "###---###"

# Prints shell completion candidates of kind $1 for the mzcompose command line
# in the remaining arguments, for the checkout at `$top`. This repeats how
# `mzbuild.Repository` finds compositions and how `Composition` names workflows
# and its Docker Compose project, because asking Python is too slow for a
# keypress: `list-compositions` took 4.8 s and building a `Repository` 0.3 s,
# against 25 ms for this.
_COMPLETION_CANDIDATES_SH = r"""
_mzcompose_candidates() {
  local kind=$1 find= project= workflow= file=mzcompose.py
  shift
  while [ $# -gt 0 ]; do
    # bash splits `--find=X` into the words `--find`, `=` and `X`.
    case $1 in
      --find) [ "${2-}" = = ] && shift; find=${2-} ;;
      --project-name) [ "${2-}" = = ] && shift; project=${2-} ;;
      run) [ -z "$workflow" ] && workflow=${2-} ;;
    esac
    shift
  done
  [ -n "$find" ] && file=$top/$(git -C "$top" ls-files --cached --others --exclude-standard -- "*/$find/mzcompose.py")
  case $kind in
    compositions)
      git -C "$top" ls-files --cached --others --exclude-standard -- '*/mzcompose.py' ':(exclude)misc/python' |
        sed -e 's|/mzcompose\.py$||' -e 's|.*/||' ;;
    workflows)
      sed -n 's/^def workflow_\([A-Za-z0-9_]*\).*/\1/p' "$file" | tr _ - ;;
    options)
      python3 -I -c WORKFLOW_OPTIONS_PY "$file" "$workflow" ;;
    services)
      docker ps --all --filter "label=com.docker.compose.project=${project:-${find:-${PWD##*/}}}" \
        --format '{{.Label "com.docker.compose.service"}}' | sort -u ;;
  esac
}
"""
_COMPLETE_COMPOSITION = shell_completion.completer(
    "_mzcompose_compositions", "composition", '_mzcompose_candidates compositions "$@"'
)
_COMPLETE_WORKFLOW = shell_completion.completer(
    "_mzcompose_workflows", "workflow", '_mzcompose_candidates workflows "$@"'
)
_COMPLETE_WORKFLOW_OPTION = shell_completion.completer(
    "_mzcompose_workflow_options", "option", '_mzcompose_candidates options "$@"'
)
# Only services with containers, since listing the others requires loading the
# composition in Python.
_COMPLETE_SERVICE = shell_completion.completer(
    "_mzcompose_services", "service", '_mzcompose_candidates services "$@"'
)

# Replacements in shtab's bash script. The first stops it from taking an
# option's value for a subcommand, as `restart` in `--find restart`. The second
# completes words starting with `-` for a REMAINDER positional too, as a
# workflow's options after `run WORKFLOW`.
_BASH_SCRIPT_FIXES = [
    (
        "if [[ -n $sub_parsers && ",
        "if [[ $current_action_is_positional = true && -n $sub_parsers && ",
    ),
    (
        '      compgen -W "${current_option_strings[*]}" -- "$completing_word")\n',
        '      compgen -W "${current_option_strings[*]}" -- "$completing_word")\n'
        "    [[ $current_action_nargs == *... && -n $current_action_compgen ]] &&\n"
        '      while IFS= read -r line; do COMPREPLY+=("$line"); done < <(\n'
        '        "$current_action_compgen" "$completing_word")\n',
    ),
]


def main(argv: list[str]) -> None:
    parser = ArgumentParser(
        prog="mzcompose",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description="""
mzcompose orchestrates services defined in mzcompose.py.
It wraps Docker Compose to add some Materialize-specific features.""",
        epilog="""
These are only the most common options. There are additional Docker Compose
options that are also supported. Consult `docker compose help` for the full
set.

For help on a specific command, run `mzcompose COMMAND --help`.

For additional details on mzcompose, consult doc/developer/mzbuild.md.""",
    )

    # Global arguments.
    parser.add_argument(
        "--mz-quiet",
        action="store_true",
        help="suppress Materialize-specific informational messages",
    )
    parser.add_argument(
        "--find",
        metavar="COMPOSITION",
        help="use the named composition, rather than the one in the current directory",
    ).complete = _COMPLETE_COMPOSITION  # type: ignore
    parser.add_argument(
        "--preserve-ports",
        action="store_true",
        help="bind container ports to the same host ports rather than choosing random host ports",
    )
    parser.add_argument(
        "--project-name",
        metavar="PROJECT_NAME",
        help="Use a different project name than the directory name",
    )
    parser.add_argument(
        "--host-network",
        action="store_true",
        help="Override networking to use host networking",
    )
    parser.add_argument(
        "--sanity-restart-mz",
        action="store_true",
        # Sanity restarts are rather slow and rarely find a bug, don't run on test pipeline in PRs
        default=os.getenv("BUILDKITE_PIPELINE_SLUG") != "test"
        or os.getenv("BUILDKITE_TAG", "") != ""
        or os.getenv("BUILDKITE_BRANCH") == "main",
        help="Whether to restart Materialized at the end of test cases and tests, enabled by default on release branches",
    )
    parser.add_argument("--ignore-docker-version", action="store_true")
    mzbuild.Repository.install_arguments(parser)

    # Docker Compose arguments that we explicitly ban. Since we don't support
    # these, we hide them from the help output.
    parser.add_argument("-f", "--file", nargs="?", help=argparse.SUPPRESS)
    parser.add_argument("--project-directory", nargs="?", help=argparse.SUPPRESS)
    parser.add_argument("-v", "--version", action="store_true", help=argparse.SUPPRESS)

    # Subcommands. We explicitly hardcode a list of known Docker Compose
    # commands for the sake of help text.
    subparsers = parser.add_subparsers(
        metavar="COMMAND", parser_class=ArgumentSubparser
    )
    BuildCommand.register(parser, subparsers)
    ConfigCommand.register(parser, subparsers)
    CpCommand.register(parser, subparsers)
    CreateCommand.register(parser, subparsers)
    DescribeCommand().register(parser, subparsers)
    DescriptionCommand().register(parser, subparsers)
    DownCommand().register(parser, subparsers)
    EventsCommand.register(parser, subparsers)
    ExecCommand.register(parser, subparsers)
    GenShortcutsCommand().register(parser, subparsers)
    help_command = HelpCommand()
    parser.set_defaults(command=help_command)
    help_command.register(parser, subparsers)
    ImagesCommand.register(parser, subparsers)
    KillCommand.register(parser, subparsers)
    ListCompositionsCommand().register(parser, subparsers)
    ListWorkflowsCommand().register(parser, subparsers)
    LogsCommand.register(parser, subparsers)
    PauseCommand.register(parser, subparsers)
    PortCommand.register(parser, subparsers)
    PsCommand.register(parser, subparsers)
    PullCommand.register(parser, subparsers)
    PushCommand.register(parser, subparsers)
    RestartCommand.register(parser, subparsers)
    RmCommand.register(parser, subparsers)
    RunCommand().register(parser, subparsers)
    ScaleCommand.register(parser, subparsers)
    StartCommand.register(parser, subparsers)
    StopCommand.register(parser, subparsers)
    SqlCommand().register(parser, subparsers)
    TopCommand.register(parser, subparsers)
    UnpauseCommand.register(parser, subparsers)
    UpCommand.register(parser, subparsers)
    WebCommand().register(parser, subparsers)
    CompletionCommand().register(parser, subparsers)

    # shtab can't handle Enum classes as choices (it indexes with [0]).
    # Convert to a list of the members: shtab renders them via str(), and
    # argparse still accepts the type-converted member, which converting to
    # name strings would not (the member never compares equal to its name).
    for action in parser._actions:
        if isinstance(action.choices, type) and issubclass(action.choices, enum.Enum):
            action.choices = list(action.choices)

    args = parser.parse_args(argv)
    if args.file:
        parser.error("-f/--file option not supported")
    elif args.project_directory:
        parser.error("--project-directory option not supported")
    elif args.version:
        parser.error("-v/--version option not supported")
    ui.Verbosity.init_from_env(args.mz_quiet)
    args.command.invoke(args)


def load_composition(
    args: argparse.Namespace,
    munge_services: bool = True,
    resolve_image_specs: bool = True,
) -> Composition:
    """Loads the composition specified by the command-line arguments."""
    if not args.ignore_docker_version:
        docker_local_version = Version.parse(
            spawn.capture(["docker", "--version"])
            .removeprefix("Docker version ")
            .split(", ")[0]
        )
        docker_ci_version = Version.parse("24.0.5")
        if docker_local_version < docker_ci_version:
            raise UIError(
                f"Your Docker version is {docker_local_version} while the version used in CI is {docker_ci_version}, please upgrade your local Docker version to prevent unexpected breakages.",
                hint="If you believe this is a mistake, contact the QA team. While not recommended, --ignore-docker-version can be used to ignore this version check.",
            )

        compose_local_version_s = spawn.capture(
            ["docker", "compose", "version", "--short"]
        )
        try:
            compose_local_version = Version.parse(compose_local_version_s)
            compose_ci_version = Version.parse("2.15.1")
            if compose_local_version < compose_ci_version:
                raise UIError(
                    f"Your Docker Compose version is {compose_local_version} while the version used in CI is {compose_ci_version}, please upgrade your local Docker Compose version to prevent unexpected breakages.",
                    hint="If you believe this is a mistake, contact the QA team. While not recommended, --ignore-docker-version can be used to ignore this version check.",
                )
        except ValueError:
            pass

    repo = mzbuild.Repository.from_arguments(MZ_ROOT, args)
    try:
        return Composition(
            repo,
            name=args.find or Path.cwd().name,
            preserve_ports=args.preserve_ports,
            project_name=args.project_name,
            sanity_restart_mz=args.sanity_restart_mz,
            host_network=args.host_network,
            munge_services=munge_services,
            resolve_image_specs=resolve_image_specs,
        )
    except UnknownCompositionError as e:
        if args.find:
            hint = "available compositions:\n"
            for name in sorted(repo.compositions):
                hint += f"    {name}\n"
            e.set_hint(hint)
            raise e
        else:
            hint = "enter one of the following directories and run ./mzcompose:\n"
            for path in repo.compositions.values():
                hint += f"    {path.relative_to(Path.cwd())}\n"
            raise UIError(
                "directory does not contain mzcompose.py",
                hint,
            )


class Command:
    """An mzcompose command."""

    name: str
    """The name of the command."""

    aliases: list[str] = []
    """Aliases to register for the command."""

    help: str
    """The help text displayed in top-level usage output."""

    add_help = True
    """Whether to add the `--help` argument to the subparser."""

    allow_unknown_arguments = False
    """Whether to error if unknown arguments are encountered before calling `run`."""

    def register(
        self,
        root_parser: argparse.ArgumentParser,
        subparsers: argparse._SubParsersAction,
    ) -> None:
        """Register this command as a subcommand of an argument parser."""
        self.root_parser = root_parser
        parser = subparsers.add_parser(
            self.name,
            aliases=self.aliases,
            help=self.help,
            description=self.help,
            add_help=self.add_help,
        )
        parser.set_defaults(command=self)
        self.configure(parser)

    def invoke(self, args: argparse.Namespace) -> None:
        """Invoke this command."""
        if not self.allow_unknown_arguments:
            unknown_args = [*args.unknown_args, *args.unknown_subargs]
            if unknown_args:
                self.root_parser.error(f"unknown argument {unknown_args[0]!r}")
        self.run(args)

    def configure(self, parser: argparse.ArgumentParser) -> None:
        """Override this in subclasses to add additional arguments."""
        pass

    def run(self, args: argparse.Namespace) -> None:
        """Override this in subclasses to specify the command's behavior."""
        pass


class HelpCommand(Command):
    name = "help"
    help = "show this command"
    add_help = False
    allow_unknown_arguments = True

    def run(self, args: argparse.Namespace) -> None:
        self.root_parser.print_help()


class CompletionCommand(Command):
    name = "completion"
    help = "Generate shell completion script"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "shell", nargs="?", default="bash", choices=shtab.SUPPORTED_SHELLS
        )

    def run(self, args: argparse.Namespace) -> None:
        (subparsers,) = (
            a
            for a in self.root_parser._actions
            if isinstance(a, argparse._SubParsersAction)
        )
        # Docker Compose commands forward their arguments unparsed, so these
        # arguments may only exist for the completion script. Aliases share a
        # parser, which must get them once.
        for parser in {id(p): p for p in subparsers.choices.values()}.values():
            command = parser.get_default("command")
            if isinstance(command, RunCommand):
                # shtab's bash script never moves past a positional with
                # nargs="?", so `option` would never complete after it.
                action = parser.add_argument("workflow")
                action.complete = _COMPLETE_WORKFLOW  # type: ignore
                action = parser.add_argument(
                    "option", nargs=shell_completion.REST_NARGS
                )
                action.complete = _COMPLETE_WORKFLOW_OPTION  # type: ignore
            elif isinstance(command, DockerComposeCommand):
                # Other arguments follow the one service of `exec` and `port`.
                action = parser.add_argument(
                    "service",
                    nargs=(
                        "?"
                        if command.name in ("exec", "port")
                        else shell_completion.REST_NARGS
                    ),
                )
                action.complete = _COMPLETE_SERVICE  # type: ignore
        workflow_options = (
            MZ_ROOT / "misc/python/materialize/mzcompose/workflow_options.py"
        )
        sh = _COMPLETION_CANDIDATES_SH.replace(
            "WORKFLOW_OPTIONS_PY", shlex.quote(workflow_options.read_text())
        )
        script = shtab.complete(
            self.root_parser, args.shell, preamble={"bash": sh, "zsh": sh}
        )
        if args.shell == "bash":
            for old, new in _BASH_SCRIPT_FIXES:
                assert old in script, f"shtab's bash script lacks {old!r}"
                script = script.replace(old, new)
        print(script)


class GenShortcutsCommand(Command):
    name = "gen-shortcuts"
    help = "generate shortcut `mzcompose` shell scripts in mzcompose directories"

    def run(self, args: argparse.Namespace) -> None:
        repo = mzbuild.Repository.from_arguments(MZ_ROOT, args)
        template = """#!/usr/bin/env bash

# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.
#
# mzcompose — runs Docker Compose with Materialize customizations.

exec "$(dirname "$0")"/{}/bin/pyactivate -m materialize.cli.mzcompose "$@"
"""
        for path in repo.compositions.values():
            mzcompose_path = path / "mzcompose"
            with open(mzcompose_path, "w") as f:
                f.write(template.format(os.path.relpath(repo.root, path)))
            mzbuild.chmod_x(mzcompose_path)


class ListCompositionsCommand(Command):
    name = "list-compositions"
    help = "list the directories that contain compositions and their summaries"

    def run(self, args: argparse.Namespace) -> None:
        import multiprocessing

        repo = mzbuild.Repository.from_arguments(MZ_ROOT, args)
        items = sorted(repo.compositions.items(), key=lambda item: item[1])

        ctx = multiprocessing.get_context("fork")
        with ctx.Pool(
            processes=os.cpu_count(),
            initializer=_init_list_worker,
            initargs=(repo.rd, repo.compositions),
        ) as pool:
            descriptions = pool.map(
                _load_composition_description, [name for name, _ in items]
            )

        for (name, path), description in zip(items, descriptions):
            print(os.path.relpath(path, repo.root))
            if description:
                # Emit the first paragraph of the description.
                for line in description.split("\n"):
                    if line.strip() == "":
                        break
                    print(f"  {line}")


_list_worker_repo: mzbuild.Repository | None = None


def _init_list_worker(
    rd: mzbuild.RepositoryDetails, compositions: dict[str, Path]
) -> None:
    global _list_worker_repo
    _list_worker_repo = mzbuild.Repository.__new__(mzbuild.Repository)
    _list_worker_repo.rd = rd
    _list_worker_repo.images = {}
    _list_worker_repo.compositions = compositions


def _load_composition_description(name: str) -> str | None:
    assert _list_worker_repo is not None
    try:
        composition = Composition(_list_worker_repo, name, munge_services=False)
        return composition.description
    except Exception as e:
        print(f"warning: failed to load composition {name}: {e}", file=sys.stderr)
        return None


class ListWorkflowsCommand(Command):
    name = "list-workflows"
    help = "list workflows in the composition"

    def run(self, args: argparse.Namespace) -> None:
        composition = load_composition(args, munge_services=False)
        for name in sorted(composition.workflows):
            print(name)


class DescribeCommand(Command):
    name = "describe"
    aliases = ["ls", "list"]
    help = "describe services and workflows in the composition"

    def run(self, args: argparse.Namespace) -> None:
        composition = load_composition(args, munge_services=False)

        workflows = []
        for name, fn in composition.workflows.items():
            workflows.append((name, inspect.getdoc(fn) or ""))
        workflows.sort()

        name_width = min(max(len(name) for name, _ in workflows), 16)

        if composition.description:
            print("Description:")
            print(composition.description)
            print()

        print("Services:")
        for name in sorted(composition.compose["services"]):
            print(f"    {name}")

        print()
        print("Workflows:")
        for name, description in workflows:
            if len(name) <= name_width or not description:
                print(f"    {name: <{name_width}}    {description}")
            else:
                print(f"    {name}")
                print(f"    {' ' * name_width}    {description}")

        print()
        print("""For help on a specific workflow, run:

    $ ./mzcompose run WORKFLOW --help
""")


class DescriptionCommand(Command):
    name = "description"
    help = "fetch the Python code description from mzcompose.py"

    def run(self, args: argparse.Namespace) -> None:
        composition = load_composition(args, munge_services=False)
        print(composition.description)


class SqlCommand(Command):
    name = "sql"
    help = "connect a SQL shell to a running materialized service"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--mz_system",
            action="store_true",
        )

        parser.add_argument(
            "service",
            metavar="SERVICE",
            nargs="?",
            default="materialized",
            help="the service to target",
        ).complete = _COMPLETE_SERVICE  # type: ignore

    def run(self, args: argparse.Namespace) -> None:
        composition = load_composition(args)

        service = composition.compose["services"].get(args.service)
        if not service:
            raise UIError(f"unknown service {args.service!r}")

        # Attempting to load the default port will produce a nice error message
        # if the service isn't running or isn't exposing a port.
        composition.default_port(args.service)

        image = service["image"].rsplit(":", 1)[0]
        ghcr_prefix = "ghcr.io/materializeinc/"
        if image.startswith(ghcr_prefix):
            image = image.removeprefix(ghcr_prefix)
        image = image.removesuffix(image_suffix())

        if image == "materialize/materialized":
            deps = composition.repo.resolve_dependencies(
                [composition.repo.images["psql"]]
            )
            deps.acquire()
            if args.mz_system:
                deps["psql"].run(
                    [
                        "-h",
                        service.get("hostname", args.service),
                        "-p",
                        "6877",
                        "-U",
                        "mz_system",
                        "materialize",
                    ],
                    docker_args=[
                        "--interactive",
                        f"--network={composition.project_name}_default",
                    ],
                    env={"PGPASSWORD": "materialize", "PGCLIENTENCODING": "utf-8"},
                )
            else:
                deps["psql"].run(
                    [
                        "-h",
                        service.get("hostname", args.service),
                        "-p",
                        "6875",
                        "-U",
                        "materialize",
                        "materialize",
                    ],
                    docker_args=[
                        "--interactive",
                        f"--network={composition.project_name}_default",
                    ],
                    env={"PGCLIENTENCODING": "utf-8"},
                )
        elif image == "materialize/balancerd":
            assert not args.mz_system
            deps = composition.repo.resolve_dependencies(
                [composition.repo.images["psql"]]
            )
            deps.acquire()
            deps["psql"].run(
                [
                    "-h",
                    service.get("hostname", args.service),
                    "-p",
                    "6875",
                    "-U",
                    "materialize",
                    "materialize",
                ],
                docker_args=[
                    "--interactive",
                    f"--network={composition.project_name}_default",
                ],
                env={"PGCLIENTENCODING": "utf-8"},
            )
        # Check the service name before the image: postgres-metadata uses the
        # materialize/postgres image but listens on 26257 as root.
        elif image == "cockroachdb/cockroach" or args.service == "postgres-metadata":
            assert not args.mz_system
            deps = composition.repo.resolve_dependencies(
                [composition.repo.images["psql"]]
            )
            deps.acquire()
            deps["psql"].run(
                [
                    "-h",
                    service.get("hostname", args.service),
                    "-p",
                    "26257",
                    "-U",
                    "root",
                    "root",
                ],
                docker_args=[
                    "--interactive",
                    f"--network={composition.project_name}_default",
                ],
                env={"PGCLIENTENCODING": "utf-8"},
            )
        elif image == "materialize/postgres":
            assert not args.mz_system
            deps = composition.repo.resolve_dependencies(
                [composition.repo.images["psql"]]
            )
            deps.acquire()
            deps["psql"].run(
                [
                    "-h",
                    service.get("hostname", args.service),
                    "-U",
                    "postgres",
                    "postgres",
                ],
                docker_args=[
                    "--interactive",
                    f"--network={composition.project_name}_default",
                ],
                env={"PGPASSWORD": "postgres", "PGCLIENTENCODING": "utf-8"},
            )
        elif image == "mysql":
            assert not args.mz_system
            deps = composition.repo.resolve_dependencies(
                [composition.repo.images["mysql-client"]]
            )
            deps.acquire()
            deps["mysql-client"].run(
                [
                    "-h",
                    service.get("hostname", args.service),
                    "--port",
                    "3306",
                    "-u",
                    "root",
                ],
                docker_args=[
                    "--interactive",
                    f"--network={composition.project_name}_default",
                    "-e=MYSQL_PWD=p@ssw0rd",
                ],
            )
        elif image == "materialize/mssql-server":
            assert not args.mz_system
            deps = composition.repo.resolve_dependencies(
                [composition.repo.images["mssql-server"]]
            )
            deps.acquire()
            deps["mssql-server"].run(
                [
                    "-C",
                    "-S",
                    service.get("hostname", args.service),
                    "-U",
                    SqlServer.DEFAULT_USER,
                    "-P",
                    SqlServer.DEFAULT_SA_PASSWORD,
                ],
                docker_args=[
                    "--entrypoint=/opt/mssql-tools18/bin/sqlcmd",
                    "--interactive",
                    f"--network={composition.project_name}_default",
                ],
            )
        else:
            raise UIError(
                f"cannot connect SQL shell to unhandled service {args.service!r} (image {image}"
            )


class WebCommand(Command):
    name = "web"
    help = "open a service's URL in a web browser"

    def configure(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "service", metavar="SERVICE", help="the service to target"
        ).complete = _COMPLETE_SERVICE  # type: ignore

    def run(self, args: argparse.Namespace) -> None:
        composition = load_composition(args)
        port = composition.default_port(args.service)
        url = f"http://localhost:{port}"
        print(f"Opening {url} in a web browser...")
        webbrowser.open(url)


class DockerComposeCommand(Command):
    add_help = False
    allow_unknown_arguments = True

    def __init__(
        self,
        name: str,
        help: str,
        help_epilog: str | None = None,
        runs_containers: bool = False,
        resolve_image_specs: bool = True,
    ):
        self.name = name
        self.help = help
        self.help_epilog = help_epilog
        self.runs_containers = runs_containers
        self.resolve_image_specs = resolve_image_specs

    def configure(self, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("-h", "--help", action="store_true")

    def run(self, args: argparse.Namespace) -> None:
        if args.help:
            output = self.capture(
                ["docker", "compose", self.name, "--help"], stderr=subprocess.STDOUT
            )
            output = output.replace("docker compose", "./mzcompose")
            output += "\nThis command is a wrapper around Docker Compose."
            if self.help_epilog:
                output += "\n"
                output += self.help_epilog
            print(output, file=sys.stderr)
            return

        composition = load_composition(
            args, resolve_image_specs=self.resolve_image_specs
        )
        if (
            args.coverage
            or not ui.env_is_truthy("CI")
            or ui.env_is_truthy("CI_ALLOW_LOCAL_BUILD")
        ):
            dependencies = list(composition.dependencies)
            if dependencies:
                ui.section("Collecting mzbuild images")
                for d in dependencies:
                    ui.say(d.spec())

            if self.runs_containers:
                if args.coverage:
                    # If the user has requested coverage information, create the
                    # coverage directory as the current user, so Docker doesn't create
                    # it as root.
                    (composition.path / "coverage").mkdir(exist_ok=True)
                    # Need materialize user to be able to write to coverage
                    os.chmod(composition.path / "coverage", 0o777)
                self.check_docker_resource_limits()
                composition.dependencies.acquire()

                if "services" in composition.compose:
                    composition.pull_if_variable(composition.compose["services"].keys())

        self.handle_composition(args, composition)

    def handle_composition(
        self, args: argparse.Namespace, composition: Composition
    ) -> None:
        ui.header("Delegating to Docker Compose")
        composition.invoke(*args.unknown_args, self.name, *args.unknown_subargs)

    def check_docker_resource_limits(self) -> None:
        output = self.capture(
            ["docker", "system", "info", "--format", "{{.MemTotal}} {{.NCPU}}"]
        )
        [mem, ncpus] = [int(field) for field in output.split()]
        if mem < RECOMMENDED_MIN_MEM:
            ui.warn(
                f"Docker only has {naturalsize(mem, binary=True)} of memory available. "
                f"We recommend at least {naturalsize(RECOMMENDED_MIN_MEM, binary=True)} of memory."
            )
        if ncpus < RECOMMENDED_MIN_CPUS:
            ui.warn(
                f"Docker only has {ncpus} CPU available. "
                f"We recommend at least {RECOMMENDED_MIN_CPUS} CPUs."
            )

    def capture(self, args: list[str], stderr: None | int | IO[bytes] = None) -> str:
        try:
            return spawn.capture(args, stderr=stderr)
        except subprocess.CalledProcessError as e:
            # Print any captured output, since it probably hints at the problem.
            print(e.output, file=sys.stderr, end="")
            raise UIError(f"running `{args[0]}` failed (exit status {e.returncode})")
        except FileNotFoundError:
            raise UIError(
                f"unable to launch `{args[0]}`", hint=f"is {args[0]} installed?"
            )


class RunCommand(DockerComposeCommand):
    def __init__(self) -> None:
        super().__init__(
            "run",
            "run a one-off command",
            runs_containers=True,
            help_epilog="""As an mzcompose extension, run also supports running a workflow, as in:

    $ ./mzcompose run WORKFLOW [workflow-options...]

In this form, run does not accept any of the arguments listed above.

To see the available workflows, run:

    $ ./mzcompose list
""",
        )

    def configure(self, parser: argparse.ArgumentParser) -> None:
        pass

    def run(self, args: argparse.Namespace) -> Any:
        # This is a bit gross, but to determine the first position argument to
        # `run` we have no choice but to hardcode the list of `run` options that
        # take a value. E.g., in `run --entrypoint bash service`, we need to
        # return `service`, not `bash`. We also distinguish between `run --help
        # workflow` and `run workflow --help`: the former asks for help on the
        # `run` command while the latter asks for help on the named `workflow`.

        KNOWN_OPTIONS_WITH_ARGUMENT = [
            "--cap-add",
            "--cap-drop",
            "--entrypoint",
            "-e",
            "--env",
            "--env-from-file",
            "-l",
            "--label",
            "--name",
            "-p",
            "--publish",
            "--pull",
            "-u",
            "--user",
            "-v",
            "--volume",
            "-w",
            "--workdir",
        ]

        setattr(args, "workflow", None)
        setattr(args, "help", False)
        arg_iter = iter(args.unknown_subargs)
        for arg in arg_iter:
            if arg in ["-h", "--help"]:
                setattr(args, "help", True)
            elif arg in KNOWN_OPTIONS_WITH_ARGUMENT:
                # This is an option that's known to take a value, so skip the
                # next argument too.
                next(arg_iter, None)
            elif arg.startswith("-"):
                # Flag option. Skip it.
                pass
            else:
                # Found a positional argument. Save it.
                setattr(args, "workflow", arg)
                break

        super().run(args)

    def handle_composition(
        self, args: argparse.Namespace, composition: Composition
    ) -> None:
        workflow_name = args.workflow.replace("_", "-") if args.workflow else None
        if workflow_name not in composition.workflows:
            # Restart any dependencies whose definitions have changed. This is
            # Docker Compose's default behavior for `up`, but not for `run`,
            # which is a constant irritation that we paper over here. The trick,
            # taken from Buildkite's Docker Compose plugin, is to run an `up`
            # command that requests zero instances of the requested service.
            if args.workflow:
                composition.invoke(
                    "up",
                    "-d",
                    "--scale",
                    f"{args.workflow}=0",
                    args.workflow,
                )
            super().handle_composition(args, composition)
        else:
            # The user has specified a workflow rather than a service. Run the
            # workflow instead of Docker Compose.
            if args.unknown_args:
                bad_arg = args.unknown_args[0]
            elif args.unknown_subargs[0].startswith("-"):
                bad_arg = args.unknown_subargs[0]
            else:
                bad_arg = None
            if bad_arg:
                raise UIError(
                    f"unknown option {bad_arg!r}",
                    hint=f"if {bad_arg!r} is a valid Docker Compose option, "
                    f"it can't be used when running {args.workflow!r}, because {args.workflow!r} "
                    "is a custom mzcompose workflow, not a Docker Compose service",
                )

            # Run the workflow inside of a test case so that we get some basic
            # test analytics, even if the workflow doesn't define more granular
            # test cases.
            with composition.test_case(f"workflow-{args.workflow}"):
                ci_extra_args = json.loads(os.getenv("CI_EXTRA_ARGS", "{}"))
                buildkite_step_key = os.getenv("BUILDKITE_STEP_KEY")
                extra_args = (
                    shlex.split(ci_extra_args[buildkite_step_key])
                    if buildkite_step_key and buildkite_step_key in ci_extra_args
                    else []
                )
                composition.workflow(
                    workflow_name, *args.unknown_subargs[1:], *extra_args
                )

            if self.shall_generate_junit_report(args.find, workflow_name, composition):
                junit_suite = self.generate_junit_suite(composition)
                self.write_junit_report_to_file(junit_suite)

            if any(
                not result.is_successful()
                for result in composition.test_results.values()
            ):
                raise UIError("at least one test case failed")

    def shall_generate_junit_report(
        self,
        composition_name: str | None,
        workflow_name: str | None,
        composition: Composition,
    ) -> bool:
        if workflow_name == "ci-cleanup":
            # Runs from the CI plugin's exit trap after the main workflow, under
            # the same BUILDKITE_JOB_ID, so its report would overwrite the main
            # run's. Its outcome is reported through run.log instead.
            return False
        if composition.has_testdrive_junit:
            # Testdrive already produced a junit.xml with detailed errors;
            # skip the mzcompose-level junit to avoid duplicate annotations.
            return False
        if composition.has_sqllogictest_junit:
            # sqllogictest already produced junit.xml files with detailed
            # errors; skip the mzcompose-level junit to avoid duplicate
            # annotations. Workflow failures outside the sqllogictest run
            # itself don't set the flag and thus still get the mzcompose-level
            # junit, so ci-annotate-errors can annotate them.
            return False
        return composition_name not in {
            # testdrive already generates a proper junit.xml file
            "testdrive",
            # not a test, run as post-command, and should not overwrite an existing junit.xml from a previous test
            "get-cloud-hostname",
        }

    def generate_junit_suite(self, composition: Composition) -> junit_xml.TestSuite:
        buildkite_step_name = os.getenv("BUILDKITE_LABEL")
        test_suite_name = buildkite_step_name or composition.name
        test_class_name = test_suite_name

        # Upload test report to Buildkite Test Analytics.
        junit_suite = junit_xml.TestSuite(test_suite_name)

        for test_case_key, result in composition.test_results.items():
            self.append_to_junit_suite(
                junit_suite, test_class_name, test_case_key, result
            )

        return junit_suite

    def append_to_junit_suite(
        self,
        junit_suite: junit_xml.TestSuite,
        test_class_name: str,
        test_case_key: str,
        result: TestResult,
    ):
        if result.is_successful():
            test_case_name = test_case_key
            test_case = junit_xml.TestCase(
                test_case_name,
                test_class_name,
                result.duration,
            )
            junit_suite.test_cases.append(test_case)
        else:
            for error in result.errors:
                test_case_name = (
                    error.test_case_name_override
                    or error.location_as_file_name()
                    or test_case_key
                )
                test_case = junit_xml.TestCase(
                    test_case_name,
                    error.test_class_name_override or test_class_name,
                    # do not provide the duration when multiple errors are derived from a test execution
                    elapsed_sec=None,
                )

                error_details_data = error.details
                if error.additional_details is not None:
                    error_details_data = (error_details_data or "") + (
                        f"{JUNIT_ERROR_DETAILS_SEPARATOR}{error.additional_details_header or 'Additional details'}"
                        f"{JUNIT_ERROR_DETAILS_SEPARATOR}{error.additional_details}"
                    )

                test_case.add_error_info(
                    message=error.message, output=error_details_data
                )
                junit_suite.test_cases.append(test_case)

    def write_junit_report_to_file(self, junit_suite: junit_xml.TestSuite) -> Path:
        for test_case in junit_suite.test_cases:
            for obj in test_case.errors + test_case.failures + test_case.skipped:
                for typ in ("message", "output"):
                    if obj[typ]:
                        obj[typ] = redact_secrets(obj[typ])
        junit_report = ci_util.junit_report_filename("mzcompose")
        with junit_report.open("w") as f:
            junit_xml.to_xml_report_file(f, [junit_suite])

        return junit_report


BuildCommand = DockerComposeCommand("build", "build or rebuild services")
ConfigCommand = DockerComposeCommand("config", "validate and view the Compose file")
CpCommand = DockerComposeCommand("cp", "copy files/folders", runs_containers=True)
CreateCommand = DockerComposeCommand("create", "create services", runs_containers=True)


class DownCommand(DockerComposeCommand):
    def __init__(self) -> None:
        super().__init__(
            "down",
            "Stop and remove containers, networks",
            resolve_image_specs=False,
        )

    def run(self, args: argparse.Namespace) -> Any:
        args.unknown_subargs[0:0] = ["--timeout", "0"]
        args.unknown_subargs.append("--volumes")
        # --remove-orphans needs to be in effect at all times otherwise
        # services added to a composition after the fact will not be cleaned up
        args.unknown_subargs.append("--remove-orphans")
        super().run(args)


EventsCommand = DockerComposeCommand(
    "events",
    "receive real time events from containers",
    resolve_image_specs=False,
)
ExecCommand = DockerComposeCommand(
    "exec", "execute a command in a running container", resolve_image_specs=False
)
ImagesCommand = DockerComposeCommand("images", "list images", resolve_image_specs=False)
KillCommand = DockerComposeCommand("kill", "kill containers", resolve_image_specs=False)
LogsCommand = DockerComposeCommand(
    "logs", "view output from containers", resolve_image_specs=False
)
PauseCommand = DockerComposeCommand(
    "pause", "pause services", resolve_image_specs=False
)
PortCommand = DockerComposeCommand(
    "port",
    "print the public port for a port binding",
    resolve_image_specs=False,
)
PsCommand = DockerComposeCommand("ps", "list containers", resolve_image_specs=False)
PullCommand = DockerComposeCommand("pull", "pull service images")
PushCommand = DockerComposeCommand("push", "push service images")
RestartCommand = DockerComposeCommand(
    "restart", "restart services", resolve_image_specs=False
)
RmCommand = DockerComposeCommand(
    "rm", "remove stopped containers", resolve_image_specs=False
)
ScaleCommand = DockerComposeCommand("scale", "set number of containers for a service")
StartCommand = DockerComposeCommand("start", "start services", runs_containers=True)
StopCommand = DockerComposeCommand("stop", "stop services", resolve_image_specs=False)
TopCommand = DockerComposeCommand(
    "top", "display the running processes", resolve_image_specs=False
)
UnpauseCommand = DockerComposeCommand(
    "unpause", "unpause services", resolve_image_specs=False
)
UpCommand = DockerComposeCommand(
    "up", "create and start containers", runs_containers=True
)

# The following commands are intentionally omitted:
#
#   * `help`, because it is hard to integrate help messages for our custom
#     commands. Instead we focus on making `--help` work perfectly.
#
#   * `version`, because mzcompose isn't versioned. If someone wants their
#     Docker Compose version, it's clearer to have them run
#     `docker compose version` explicitly.


# The following `ArgumentParser` subclasses attach unknown arguments as
# `unknown_args` and `unknown_subargs` to the returned arguments object. The
# difference between unknown arguments that occur *before* the command vs. after
# (consider `./mzcompose --before command --after) is important when forwarding
# arguments to `docker compose`.
#
# `argparse.REMAINDER` seems like it'd be useful here, but it doesn't maintain
# the above distinction, plus was deprecated in Python 3.9 due to unfixable
# bugs: https://bugs.python.org/issue17050.


class ArgumentParser(argparse.ArgumentParser):
    def parse_known_args(
        self,
        args: Sequence[str] | None = None,
        namespace: argparse.Namespace | None = None,
    ) -> tuple[argparse.Namespace, list[str]]:
        namespace, unknown_args = super().parse_known_args(args, namespace)
        setattr(namespace, "unknown_args", unknown_args)
        assert namespace is not None
        return namespace, []


class ArgumentSubparser(argparse.ArgumentParser):
    def parse_known_args(
        self,
        args: Sequence[str] | None = None,
        namespace: argparse.Namespace | None = None,
    ) -> tuple[argparse.Namespace, list[str]]:
        new_namespace, unknown_args = super().parse_known_args(args, namespace)
        setattr(new_namespace, "unknown_subargs", unknown_args)
        assert new_namespace is not None
        return new_namespace, []


if __name__ == "__main__":
    with ui.error_handler("mzcompose"):
        main(sys.argv[1:])
