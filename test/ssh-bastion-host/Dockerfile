# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Mirrored so it's available on DockerHub when quay.io is down
FROM quay.io/panubo/sshd:1.10.0@sha256:6d54f749fe1817628528ad75a88ab368bb6b9b5a7ad0fe08e299560606a20672 AS base

# The base image ships OpenSSH 10.0. Accepting `ssh-mldsa87-p384` keys needs 10.7.
FROM base AS builder

# renovate: datasource=github-tags depName=openssh/openssh-portable versioning=regex:^V_(?<major>\d+)_(?<minor>\d+)_P(?<patch>\d+)$
ARG OPENSSH_VERSION=V_10_7_P2

RUN apk add --no-cache autoconf automake build-base git linux-headers openssl-dev zlib-dev

WORKDIR /build
RUN git clone --depth 1 --branch ${OPENSSH_VERSION} https://github.com/openssh/openssh-portable.git . \
    && autoreconf \
    && ./configure \
        --prefix=/usr \
        --sysconfdir=/etc/ssh \
        --libexecdir=/usr/lib/ssh \
        --with-privsep-path=/var/empty \
        --disable-pkcs11 \
    && make -j"$(nproc)" sshd sshd-session sshd-auth ssh-keygen

FROM base

COPY --from=builder /build/sshd /usr/sbin/sshd
COPY --from=builder /build/sshd-session /build/sshd-auth /usr/lib/ssh/
COPY --from=builder /build/ssh-keygen /usr/bin/ssh-keygen
