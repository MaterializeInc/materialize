# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# CA bundle for apt's HTTPS transport, before ca-certificates is installed.
FROM gcr.io/distroless/cc-debian13:debug-nonroot@sha256:c366020d90478ea2a9deee4bc99aac7517a43728d717cf3b5e1c9b61a996b68f AS ca-certs

# TODO: Switch back to released version after https://github.com/Azure/Azurite/pull/2780 is in a release
FROM node:26-slim@sha256:93330489917cc57bb5e8a42bed374e39b892d93bb7b8389b61e2a139f434016c AS azurite-build

# renovate: datasource=github-digest depName=Azure/Azurite currentValue=main
ARG AZURITE_REVISION=f277e92f12c2ae8c2e8d8a68b71c969cf657e199

ADD https://github.com/Azure/Azurite/archive/${AZURITE_REVISION}.tar.gz /azurite-src.tar.gz

RUN mkdir /azurite \
    && tar -xzf /azurite-src.tar.gz -C /azurite --strip-components=1 \
    && cd /azurite \
    && npm ci \
    && npm pack --ignore-scripts \
    && mv azurite-*.tgz /azurite.tgz

FROM node:26-slim@sha256:93330489917cc57bb5e8a42bed374e39b892d93bb7b8389b61e2a139f434016c

# Fetch apt sources over HTTPS only.
COPY --from=ca-certs /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
RUN echo 'Acquire::https::CAInfo "/etc/ssl/certs/ca-certificates.crt";' > /etc/apt/apt.conf.d/99https-ca \
    && sed -i 's|http://|https://|g' /etc/apt/sources.list.d/*

RUN apt-get update && \
    apt-get install -y eatmydata netcat-openbsd && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

COPY --from=azurite-build /azurite.tgz /tmp/azurite.tgz
RUN npm install -g /tmp/azurite.tgz && rm /tmp/azurite.tgz
