#!/bin/sh

# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

set -eu

# In Kubernetes, /tmp is an emptyDir private to this container that outlives
# its restarts. Remove SSH private keys left behind by a process killed
# mid-connect, and the CA bundle that every start with
# `--additional-trust-bundle` writes and keeps. The patterns match the
# `tempfile` names in ssh-util and tls-util.
if [ "${KUBERNETES_SERVICE_HOST:-}" ]; then
    rm -rf /tmp/ssh-tunnel-key??????
    rm -f /tmp/mz-trust-bundle-??????.pem
fi

# Falsy values match is_truthy in src/materialized/ci/entrypoint.sh.
case "${MZ_EAT_MY_DATA:-0}" in
    0|no|false) unset LD_PRELOAD ;;
    *) export LD_PRELOAD=libeatmydata.so ;;
esac

# Exit code of mz_ore::restart_in_place!, which environmentd uses only for
# halts that are safe to repeat inside this container. Restarting here avoids
# Kubernetes crash backoff. Every other failure, including mz_ore::halt!
# (166), exits the container and leaves the restart to Kubernetes.
restart_in_place=75

# tini -g forwards shutdown signals to both this shell and environmentd.
# Exit even if environmentd handles the signal by halting or exiting cleanly.
trap 'exit 143' TERM
trap 'exit 130' INT

while true; do
    if environmentd "$@"; then
        echo "environmentd exited gracefully; sleeping forever" >&2
        exec sleep infinity
    else
        status=$?
        if [ "$status" -ne "$restart_in_place" ]; then
            exit "$status"
        fi
        echo "environmentd requested a restart in place; restarting" >&2
        # Keeps the restarted process from booting writable, see preflight_0dt.
        export MZ_RESTARTED_IN_PLACE=true
    fi
done
