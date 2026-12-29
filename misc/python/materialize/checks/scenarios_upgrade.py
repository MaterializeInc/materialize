# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.


from dataclasses import dataclass
from functools import cached_property
from typing import Any

from materialize.checks.actions import Action, Initialize, Manipulate, Sleep, Validate
from materialize.checks.checks import Check
from materialize.checks.executors import Executor
from materialize.checks.features import Features
from materialize.checks.mzcompose_actions import (
    KillClusterdCompute,
    KillMz,
    PromoteMz,
    StartClusterdCompute,
    StartMz,
    UseClusterdCompute,
    WaitReadyMz,
)
from materialize.checks.scenarios import Scenario
from materialize.mz_0dt_upgrader import generate_random_upgrade_path
from materialize.mz_version import MzVersion
from materialize.mzcompose import get_default_system_parameters
from materialize.mzcompose.services.materialized import LEADER_STATUS_HEALTHCHECK
from materialize.version_list import (
    get_compatible_upgrade_from_versions,
    get_published_minor_mz_versions,
    get_self_managed_versions,
    keep_latest_patch_per_minor,
)

# late initialization
_minor_versions: list[MzVersion] | None = None
_last_version: MzVersion | None = None
_previous_version: MzVersion | None = None


def get_minor_versions() -> list[MzVersion]:
    global _minor_versions
    if _minor_versions is None:
        current_version = MzVersion.parse_cargo()
        _minor_versions = get_published_minor_mz_versions(
            exclude_current_minor_version=True,
            limit=4,
            max_version=current_version,
            include_release_candidates=True,
        )
    return _minor_versions


def get_last_version() -> MzVersion:
    global _last_version
    if _last_version is None:
        _last_version = get_minor_versions()[0]
    return _last_version


def get_previous_version() -> MzVersion:
    global _previous_version
    if _previous_version is None:
        _previous_version = get_minor_versions()[1]
    return _previous_version


def start_mz_read_only(
    scenario: Scenario,
    deploy_generation: int,
    mz_service: str = "materialized",
    tag: MzVersion | None = None,
    system_parameter_defaults: dict[str, str] | None = None,
    system_parameter_version: MzVersion | None = None,
    force_migrations: str | None = None,
    force_catalog_migration: bool = False,
    publish: bool | None = None,
) -> StartMz:
    return StartMz(
        scenario,
        tag=tag,
        mz_service=mz_service,
        deploy_generation=deploy_generation,
        healthcheck=LEADER_STATUS_HEALTHCHECK,
        restart="on-failure",
        system_parameter_defaults=system_parameter_defaults,
        system_parameter_version=system_parameter_version,
        force_migrations=force_migrations,
        force_catalog_migration=force_catalog_migration,
        publish=publish,
    )


class UpgradeEntireMzFromLatestSelfManaged(Scenario):
    """Upgrade the entire Mz instance from the last Self-Managed version without any intermediate steps. This makes sure our Self-Managed releases for self-managed Materialize stay upgradable."""

    def __init__(
        self,
        checks: list[type[Check]],
        executor: Executor,
        features: Features,
        seed: str | None = None,
        **kwargs: Any,
    ):
        self._self_managed_versions = get_self_managed_versions(
            max_version=MzVersion.parse_cargo()
        )
        super().__init__(checks, executor, features, seed, **kwargs)

    def base_version(self) -> MzVersion:
        return self._self_managed_versions[-1]

    def actions(self) -> list[Action]:
        print(f"Upgrading from tag {self.base_version()}")
        return [
            StartMz(
                self,
                tag=self.base_version(),
            ),
            Initialize(self),
            Manipulate(self, phase=1),
            KillMz(
                capture_logs=True
            ),  #  We always use True here otherwise docker-compose will lose the pre-upgrade logs
            StartMz(
                self,
                tag=None,
            ),
            Manipulate(self, phase=2),
            Validate(self),
            # A second restart while already on the new version
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=None,
            ),
            Validate(self),
        ]


class UpgradeEntireMzFromPreviousSelfManaged(Scenario):
    """Upgrade the entire Mz instance through the last two Self-Managed versions. This makes sure our Self-Managed releases for self-managed Materialize stay upgradable."""

    def __init__(
        self,
        checks: list[type[Check]],
        executor: Executor,
        features: Features,
        seed: str | None = None,
        **kwargs: Any,
    ):
        self._self_managed_versions = get_self_managed_versions(
            max_version=MzVersion.parse_cargo()
        )
        super().__init__(checks, executor, features, seed, **kwargs)

    def base_version(self) -> MzVersion:
        return self._self_managed_versions[-2]

    def actions(self) -> list[Action]:
        print(
            f"Upgrading from tag {self.base_version()} through {self._self_managed_versions[-1]}"
        )
        return [
            StartMz(
                self,
                tag=self.base_version(),
            ),
            Initialize(self),
            Manipulate(self, phase=1),
            KillMz(
                capture_logs=True
            ),  #  We always use True here otherwise docker-compose will lose the pre-upgrade logs
            StartMz(self, tag=self._self_managed_versions[-1]),
            Manipulate(self, phase=2),
            KillMz(
                capture_logs=True
            ),  #  We always use True here otherwise docker-compose will lose the pre-upgrade logs
            StartMz(
                self,
                tag=None,
            ),
            Validate(self),
            # A second restart while already on the new version
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=None,
            ),
            Validate(self),
        ]


class UpgradeEntireMz(Scenario):
    """Upgrade the entire Mz instance from the last released version."""

    def base_version(self) -> MzVersion:
        return get_last_version()

    def actions(self) -> list[Action]:
        print(f"Upgrading from tag {self.base_version()}")
        return [
            StartMz(
                self,
                tag=self.base_version(),
            ),
            Initialize(self),
            Manipulate(self, phase=1),
            KillMz(
                capture_logs=True
            ),  #  We always use True here otherwise docker-compose will lose the pre-upgrade logs
            StartMz(
                self,
                tag=None,
            ),
            Manipulate(self, phase=2),
            Validate(self),
            # A second restart while already on the new version
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=None,
            ),
            Validate(self),
        ]


class UpgradeEntireMzTwoVersions(Scenario):
    """Upgrade the entire Mz instance starting from the previous
    released version and passing through the last released version."""

    def base_version(self) -> MzVersion:
        return get_previous_version()

    def actions(self) -> list[Action]:
        print(f"Upgrade path: {self.base_version()} -> {get_last_version()} -> current")
        return [
            # Start with previous_version
            StartMz(
                self,
                tag=self.base_version(),
            ),
            Initialize(self),
            # Upgrade to last_version
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=get_last_version(),
            ),
            Manipulate(self, phase=1),
            # Upgrade to current source
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=None,
            ),
            Manipulate(self, phase=2),
            Validate(self),
            # A second restart while already on the current source
            KillMz(),
            StartMz(
                self,
                tag=None,
            ),
            Validate(self),
        ]


class UpgradeEntireMzFourVersions(Scenario):
    """Test upgrade X-4 -> X-3 -> X-2 -> X-1 -> X"""

    def __init__(
        self,
        checks: list[type[Check]],
        executor: Executor,
        features: Features,
        seed: str | None = None,
        **kwargs: Any,
    ):
        self.minor_versions = get_minor_versions()
        super().__init__(checks, executor, features, seed, **kwargs)

    def base_version(self) -> MzVersion:
        return self.minor_versions[3]

    def actions(self) -> list[Action]:
        print(
            f"Upgrade path: {self.minor_versions[3]} -> {self.minor_versions[2]} -> {get_previous_version()} -> {get_last_version()} -> current"
        )
        return [
            StartMz(
                self,
                tag=self.minor_versions[3],
            ),
            Initialize(self),
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=self.minor_versions[2],
            ),
            Manipulate(self, phase=1),
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=get_previous_version(),
            ),
            Manipulate(self, phase=2),
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=get_last_version(),
            ),
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=None,
            ),
            Validate(self),
            KillMz(),
            StartMz(
                self,
                tag=None,
            ),
            Validate(self),
        ]


class UpgradeV80Migration(Scenario):
    """Test upgrade v26.17.1 (catalog 80) -> v26.18.0 (catalog 81, buggy v80_to_v81) -> v26.24.0 (catalog 83, partial fix in v82_to_v83) -> current (catalog 84, full fix in v83_to_v84)"""

    def base_version(self) -> MzVersion:
        return MzVersion.parse_mz("v26.17.1")

    def actions(self) -> list[Action]:
        print(
            "Upgrade path: v26.17.1 -> initialize -> v26.18.0 -> manipulate#1 -> restart -> manipulate#2 -> v26.24.0 (v82_to_v83) -> current (v83_to_v84) -> restart -> validate"
        )
        # The factor-0 override below only applies to the boots that pass it, but
        # it is durable: the cluster row is seeded once and a later boot honors the
        # row rather than its own flag. So mz_system has no replica for the whole
        # run, including the final unoverridden boots. Nothing here needs one,
        # since the checks peek as `materialize` on `quickstart` and the mz_system
        # connection only issues DDL. A check that peeked at a non-catalog object
        # as `mz_system` would hang, and would need this override lifted.
        return [
            StartMz(
                self,
                tag=self.base_version(),
                soft_assertions=False,
                builtin_system_cluster_replication_factor=0,
            ),
            Initialize(self),
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=MzVersion.parse_mz("v26.18.0"),
                soft_assertions=False,
                builtin_system_cluster_replication_factor=0,
            ),
            Manipulate(self, phase=1),
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=MzVersion.parse_mz("v26.18.0"),
                soft_assertions=False,
                builtin_system_cluster_replication_factor=0,
            ),
            Manipulate(self, phase=2),
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=MzVersion.parse_mz("v26.24.0"),
                soft_assertions=False,
                builtin_system_cluster_replication_factor=0,
            ),
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=None,
                soft_assertions=False,
            ),
            KillMz(),
            StartMz(
                self,
                tag=None,
            ),
            Validate(self),
        ]


#
# We are limited with respect to the different orders in which stuff can be upgraded:
# - some sequences of events are invalid
# - environmentd and storage clusterds are located in the same container
#
# Still, we would like to try as many scenarios as we can
#


class UpgradeClusterdComputeLast(Scenario):
    """Upgrade compute's clusterd separately after upgrading environmentd"""

    def base_version(self) -> MzVersion:
        return get_last_version()

    def actions(self) -> list[Action]:
        return [
            StartMz(
                self,
                tag=self.base_version(),
            ),
            StartClusterdCompute(tag=self.base_version()),
            UseClusterdCompute(self),
            Initialize(self),
            Manipulate(self, phase=1),
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=None,
                system_parameter_version=self.base_version(),
            ),
            # No useful work can be done while clusterd is old-version
            # and environmentd is new-version. So we proceed
            # to upgrade clusterd as well.
            # We sleep here to allow some period of coexistence, even
            # though we are not issuing queries during that time.
            Sleep(10),
            KillClusterdCompute(capture_logs=True),
            StartClusterdCompute(tag=None),
            Manipulate(self, phase=2),
            Validate(self),
            # A second restart while already on the new version
            KillMz(),
            StartMz(
                self,
                tag=None,
            ),
            Validate(self),
        ]


class UpgradeClusterdComputeFirst(Scenario):
    """Upgrade compute's clusterd separately before environmentd"""

    def base_version(self) -> MzVersion:
        return get_last_version()

    def actions(self) -> list[Action]:
        return [
            StartMz(
                self,
                tag=self.base_version(),
            ),
            StartClusterdCompute(tag=self.base_version()),
            UseClusterdCompute(self),
            Initialize(self),
            Manipulate(self, phase=1),
            KillClusterdCompute(capture_logs=True),
            StartClusterdCompute(tag=None),
            # No useful work can be done while clusterd is new-version
            # and environmentd is old-version. So we
            # proceed to upgrade them as well.
            # We sleep here to allow some period of coexistence, even
            # though we are not issuing queries during that time.
            Sleep(10),
            KillMz(),
            StartMz(
                self,
                tag=None,
            ),
            Manipulate(self, phase=2),
            Validate(self),
            KillMz(),
            StartMz(
                self,
                tag=None,
            ),
            Validate(self),
        ]


class PreflightCheckContinue(Scenario):
    """Preflight check, then upgrade"""

    def base_version(self) -> MzVersion:
        return get_last_version()

    def _include_check_class(self, check_class: type[Check]) -> bool:
        if not super()._include_check_class(check_class):
            return False

        return True

    def actions(self) -> list[Action]:
        print(f"Upgrading from tag {self.base_version()}")
        return [
            StartMz(
                self,
                tag=self.base_version(),
            ),
            Initialize(self),
            Manipulate(self, phase=1),
            # TODO: Remove when DB-85 is fixed
            Sleep(10),
            KillMz(
                capture_logs=True
            ),  #  We always use True here otherwise docker-compose will lose the pre-upgrade logs
            start_mz_read_only(
                self, tag=None, deploy_generation=1, force_catalog_migration=True
            ),
            WaitReadyMz(),
            # KillMz above already removed the previous generation.
            PromoteMz(retire_mz_service=None),
            Manipulate(self, phase=2),
            Validate(self),
            # A second restart while already on the new version
            KillMz(),
            StartMz(
                self,
                tag=None,
                deploy_generation=1,
                force_catalog_migration=True,
            ),
            Validate(self),
        ]


class PreflightCheckRollback(Scenario):
    """Preflight check, then roll back"""

    def base_version(self) -> MzVersion:
        return get_last_version()

    def actions(self) -> list[Action]:
        print(f"Upgrading from tag {self.base_version()}")
        return [
            StartMz(
                self,
                tag=self.base_version(),
            ),
            Initialize(self),
            Manipulate(self, phase=1),
            # TODO: Remove when DB-85 is fixed
            Sleep(10),
            KillMz(
                capture_logs=True
            ),  #  We always use True here otherwise docker-compose will lose the pre-upgrade logs
            start_mz_read_only(
                self,
                tag=None,
                deploy_generation=1,
                system_parameter_version=self.base_version(),
                force_catalog_migration=True,
            ),
            WaitReadyMz(),
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=self.base_version(),
            ),
            Manipulate(self, phase=2),
            Validate(self),
            # A second restart while still on old version
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=self.base_version(),
            ),
            Validate(self),
        ]


class ActivateSourceVersioningMigration(Scenario):
    """
    Starts MZ, initializes and manipulates, then forces the migration
    of sources to the new table model (introducing Source Versioning).
    """

    def base_version(self) -> MzVersion:
        return get_last_version()

    def actions(self) -> list[Action]:
        print(f"Upgrading from tag {self.base_version()}")
        return [
            StartMz(
                self,
                tag=self.base_version(),
            ),
            Initialize(self),
            Manipulate(self, phase=1),
            KillMz(
                capture_logs=True
            ),  #  We always use True here otherwise docker-compose will lose the pre-upgrade logs
            StartMz(
                self,
                tag=None,
                # Activate the `force_source_table_syntax` flag
                # which should trigger the migration of sources
                # using the old syntax to the new table model.
                additional_system_parameter_defaults={
                    "force_source_table_syntax": "true",
                },
            ),
            Manipulate(self, phase=2),
            Validate(self),
            # A second restart while already on the new version
            KillMz(capture_logs=True),
            StartMz(
                self,
                tag=None,
                additional_system_parameter_defaults={
                    "force_source_table_syntax": "true",
                },
            ),
            Validate(self),
        ]


@dataclass
class MzServiceUpgradeInfo:
    # Version of the MZ instance
    version: MzVersion | None
    # Name of the docker service
    service_name: str
    # Generation of the MZ instance
    deploy_generation: int
    system_parameter_defaults: dict[str, str]


def create_mz_service_upgrade_info_list(
    versions: list[MzVersion | None],
) -> list[MzServiceUpgradeInfo]:
    # We use the first version to get the system parameters since the defaults for
    # newer versions include cutting edge features than can break backwards compatibility.
    # TODO (multiversion1): Get minimal system parameters by default to avoid cutting edge features.
    system_parameter_defaults = get_default_system_parameters(versions[0])
    return [
        MzServiceUpgradeInfo(
            version=version,
            service_name=f"mz_{(i % 2) + 1}",
            deploy_generation=i,
            system_parameter_defaults=system_parameter_defaults,
        )
        for i, version in enumerate(versions)
    ]


def upgrade_service_actions(
    scenario: Scenario,
    service_info: MzServiceUpgradeInfo,
    previous_service_info: MzServiceUpgradeInfo,
) -> list[Action]:
    return [
        start_mz_read_only(
            scenario,
            tag=service_info.version,
            deploy_generation=service_info.deploy_generation,
            mz_service=service_info.service_name,
            system_parameter_defaults=service_info.system_parameter_defaults,
        ),
        WaitReadyMz(service_info.service_name),
        PromoteMz(
            service_info.service_name,
            retire_mz_service=previous_service_info.service_name,
        ),
    ]


def version_to_string(version: MzVersion | None) -> str:
    return "current" if version is None else str(version)


def print_upgrade_path(versions: list[MzVersion | None]):
    print(
        f"Upgrading through versions {str.join(' -> ', [version_to_string(version) for version in versions])}"
    )


def get_self_managed_linear_upgrade_versions() -> list[MzVersion]:
    """Select at most 30 released versions, retaining the oldest and newest."""
    versions = keep_latest_patch_per_minor(get_compatible_upgrade_from_versions())
    # The initial version needs no upgrade, leaving room for the upgrade to current.
    max_versions = 30
    if len(versions) <= max_versions:
        return versions
    return [
        versions[i * (len(versions) - 1) // (max_versions - 1)]
        for i in range(max_versions)
    ]


class SelfManagedLinearUpgradePathManipulateBeforeUpgrade(Scenario):
    """
    Upgrade from the oldest Self-Managed version in the supported window to the current version.
    Run all manipulation phases before any upgrades.
    """

    def __init__(
        self,
        checks: list[type[Check]],
        executor: Executor,
        features: Features,
        seed: str | None = None,
        **kwargs: Any,
    ):
        self.self_managed_versions = get_self_managed_linear_upgrade_versions()
        super().__init__(checks, executor, features, seed, **kwargs)

    def base_version(self) -> MzVersion:
        return self.self_managed_versions[0]

    def actions(self) -> list[Action]:
        versions = self.self_managed_versions + [None]

        print_upgrade_path(versions)

        mz_services = create_mz_service_upgrade_info_list(versions)

        actions = [
            StartMz(
                self,
                tag=mz_services[0].version,
                mz_service=mz_services[0].service_name,
                system_parameter_defaults=mz_services[0].system_parameter_defaults,
            ),
            Initialize(self, mz_service=mz_services[0].service_name),
            Manipulate(self, phase=1, mz_service=mz_services[0].service_name),
            Manipulate(self, phase=2, mz_service=mz_services[0].service_name),
            Validate(self, mz_service=mz_services[0].service_name),
        ]

        for i, service_info in enumerate[MzServiceUpgradeInfo](
            mz_services[1:], start=1
        ):
            actions.extend(
                upgrade_service_actions(
                    self,
                    service_info=service_info,
                    previous_service_info=mz_services[i - 1],
                )
                + [
                    Validate(self, mz_service=service_info.service_name),
                ]
            )

        return actions


class SelfManagedLinearUpgradePathManipulateDuringUpgrade(Scenario):
    """
    Upgrade from the oldest Self-Managed version in the supported window to the current version.
    Run the first manipulation phase before all upgrades and the second during the upgrade.
    """

    def __init__(
        self,
        checks: list[type[Check]],
        executor: Executor,
        features: Features,
        seed: str | None = None,
        **kwargs: Any,
    ):
        self.self_managed_versions = get_self_managed_linear_upgrade_versions()
        super().__init__(checks, executor, features, seed, **kwargs)

    def base_version(self) -> MzVersion:
        return self.self_managed_versions[0]

    def actions(self) -> list[Action]:
        versions = self.self_managed_versions + [None]

        print_upgrade_path(versions)
        mz_services = create_mz_service_upgrade_info_list(
            versions,
        )

        actions = [
            StartMz(
                self,
                tag=mz_services[0].version,
                mz_service=mz_services[0].service_name,
                system_parameter_defaults=mz_services[0].system_parameter_defaults,
            ),
            Initialize(self, mz_service=mz_services[0].service_name),
            Manipulate(self, phase=1, mz_service=mz_services[0].service_name),
        ]

        for i, service_info in enumerate[MzServiceUpgradeInfo](
            mz_services[1:], start=1
        ):
            actions.extend(
                upgrade_service_actions(
                    self,
                    service_info=service_info,
                    previous_service_info=mz_services[i - 1],
                )
            )

            if i == 1:
                # Manipulate the MZ instance after the first upgrade
                actions.extend(
                    [
                        Manipulate(self, phase=2, mz_service=service_info.service_name),
                        Validate(self, mz_service=service_info.service_name),
                    ]
                )
            else:
                actions.append(
                    Validate(self, mz_service=service_info.service_name),
                )

        return actions


class SelfManagedRandomUpgradePath(Scenario):
    """
    Upgrade through a random selection of Self-Managed versions in the supported window, then
    to the current version.
    Run the manipulation phases at random versions.
    """

    def __init__(
        self,
        checks: list[type[Check]],
        executor: Executor,
        features: Features,
        seed: str | None = None,
        **kwargs: Any,
    ):
        self.self_managed_versions = get_compatible_upgrade_from_versions()
        super().__init__(checks, executor, features, seed, **kwargs)

    def _generate_random_upgrade_path(
        self,
        versions: list[MzVersion],
    ) -> list[MzVersion]:

        # Return all versions if no seed is provided.
        if self.rng is None or len(versions) == 0:
            return versions

        return generate_random_upgrade_path(versions, self.rng)

    @cached_property
    def upgrade_path(self) -> list[MzVersion]:
        return self._generate_random_upgrade_path(self.self_managed_versions)

    def base_version(self) -> MzVersion:
        # Checks gate on base_version(), so it must be the version Initialize
        # runs on, which the random path can place well after the oldest
        # supported one.
        return self.upgrade_path[0]

    def actions(self) -> list[Action]:

        versions = self.upgrade_path + [None]

        mz_services = create_mz_service_upgrade_info_list(
            versions,
        )

        print_upgrade_path(versions)

        actions = [
            StartMz(
                self,
                tag=mz_services[0].version,
                mz_service=mz_services[0].service_name,
                system_parameter_defaults=mz_services[0].system_parameter_defaults,
            ),
            Initialize(self, mz_service=mz_services[0].service_name),
        ]

        # Randomly select the position of the first and second manipulate
        first_manipulate_position = (
            self.rng.randint(0, len(mz_services) - 1) if self.rng is not None else 0
        )

        second_manipulate_position = (
            self.rng.randint(0, len(mz_services) - 1) if self.rng is not None else 0
        )

        # Ensure the first manipulate is before the second manipulate
        if first_manipulate_position > second_manipulate_position:
            first_manipulate_position, second_manipulate_position = (
                second_manipulate_position,
                first_manipulate_position,
            )

        print(
            f"Randomly selected first manipulate on: {version_to_string(mz_services[first_manipulate_position].version)}"
        )
        print(
            f"Randomly selected second manipulate on: {version_to_string(mz_services[second_manipulate_position].version)}"
        )

        both_done_at_position = max(
            first_manipulate_position, second_manipulate_position
        )

        if first_manipulate_position == 0:
            actions.append(
                Manipulate(self, phase=1, mz_service=mz_services[0].service_name),
            )
        if second_manipulate_position == 0:
            actions.append(
                Manipulate(self, phase=2, mz_service=mz_services[0].service_name),
            )

        for i, service_info in enumerate[MzServiceUpgradeInfo](
            mz_services[1:], start=1
        ):
            actions.extend(
                upgrade_service_actions(
                    self,
                    service_info=service_info,
                    previous_service_info=mz_services[i - 1],
                )
            )
            if first_manipulate_position == i:
                actions.append(
                    Manipulate(self, phase=1, mz_service=service_info.service_name),
                )
            if second_manipulate_position == i:
                actions.append(
                    Manipulate(self, phase=2, mz_service=service_info.service_name),
                )

            if i >= both_done_at_position and service_info.version is None:
                actions.append(
                    Validate(self, mz_service=service_info.service_name),
                )

        return actions


class SelfManagedEarliestToLatestDirectUpgrade(Scenario):
    """
    Upgrade from the oldest Self-Managed version in the supported window directly to the current version.
    """

    def __init__(
        self,
        checks: list[type[Check]],
        executor: Executor,
        features: Features,
        seed: str | None = None,
        **kwargs: Any,
    ):
        self.self_managed_versions = get_compatible_upgrade_from_versions()
        super().__init__(checks, executor, features, seed, **kwargs)

    def base_version(self) -> MzVersion:
        return self.self_managed_versions[0]

    def actions(self) -> list[Action]:
        versions = [self.base_version(), None]

        print_upgrade_path(versions)

        (
            oldest_version_service_info,
            current_version_service_info,
        ) = create_mz_service_upgrade_info_list(versions)
        return [
            StartMz(
                self,
                tag=oldest_version_service_info.version,
                mz_service=oldest_version_service_info.service_name,
                system_parameter_defaults=oldest_version_service_info.system_parameter_defaults,
            ),
            Initialize(self, mz_service=oldest_version_service_info.service_name),
            Manipulate(
                self, phase=1, mz_service=oldest_version_service_info.service_name
            ),
            *upgrade_service_actions(
                self,
                service_info=current_version_service_info,
                previous_service_info=oldest_version_service_info,
            ),
            Manipulate(
                self, phase=2, mz_service=current_version_service_info.service_name
            ),
            Validate(self, mz_service=current_version_service_info.service_name),
        ]
