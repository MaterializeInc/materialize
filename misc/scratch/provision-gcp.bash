#!/usr/bin/env bash

# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# GCE startup script for bin/scratch-gcp. Installs what building and running
# persistcli needs.

set -euo pipefail

# GCE runs the startup script on every boot.
if [[ -f /opt/provision/done ]]; then
    exit 0
fi

# Lets bin/scratch-gcp report a failure without waiting out its timeout.
mkdir -p /opt/provision
trap 'touch /opt/provision/failed' ERR

# bin/scratch-gcp connects as ubuntu. The guest agent also creates that user
# when gcloud adds the SSH key, and can get there first.
useradd --create-home --shell /bin/bash ubuntu || id ubuntu >/dev/null
echo "ubuntu ALL=(ALL) NOPASSWD:ALL" > /etc/sudoers.d/90-scratch-gcp
chmod 0440 /etc/sudoers.d/90-scratch-gcp

# cmake builds protoc for protobuf-src, and .cargo/config.toml links with lld.
# The lock timeout waits, instead of failing, while another apt job such as
# unattended-upgrades holds the lock.
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq -o DPkg::Lock::Timeout=300
apt-get install -y -qq --no-install-recommends -o DPkg::Lock::Timeout=300 \
    build-essential cmake libclang-dev lld

# pipefail keeps a failed download from passing as an empty, successful script.
sudo -u ubuntu bash -o pipefail -c "curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -q -y"
# Commands passed to `bin/scratch-gcp ssh` get PATH from /etc/environment.
# rustup only edits shell profiles, which those commands don't read.
sed -i 's|^PATH="|PATH="/home/ubuntu/.cargo/bin:|' /etc/environment

touch /opt/provision/done
