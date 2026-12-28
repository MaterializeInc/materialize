# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

FROM rust:1.98-bookworm AS ddir
WORKDIR /app
COPY bin/build-ddir bin/ddir.lock bin/
RUN rustup target add wasm32-unknown-unknown && sh bin/build-ddir

FROM node:26-alpine@sha256:5f34ae846dc28d3666d2929d94301a3cf79ca946c36f467525ee869dfb171e33 AS builder

WORKDIR /app

# Node 25 dropped corepack from the distribution, but the console pins its
# package manager through `packageManager` in package.json. Reinstall corepack
# so it can provision that yarn version. Same reason as in console/Dockerfile.
RUN npm install -g corepack && corepack enable

# Copy the application source code
COPY ../../ .

ENV NODE_OPTIONS="--dns-result-order=ipv4first"

# Install dependencies
RUN for i in 1 2 3; do \
        timeout 10m yarn install --immutable --network-timeout 30000 && break; \
        echo "yarn install failed (attempt $i), retrying..."; \
        sleep 5; \
    done && test -d node_modules

# Set environment variables
ENV CONSOLE_DEPLOYMENT_MODE='flexible-deployment'
ARG MZ_CONSOLE_IMAGE_TAG
ENV MZ_CONSOLE_IMAGE_TAG=${MZ_CONSOLE_IMAGE_TAG}
ENV SOURCE_MAPS='true'
# Increase the memory limit for the build process when generating source maps
ENV NODE_OPTIONS='--max_old_space_size=4096'
# Build the app
COPY --from=ddir /app/src/ddir/ src/ddir/
RUN yarn build

# Pinned by rolling tag + multi-arch index digest so Renovate refreshes the
# digest for security fixes.
FROM nginx/nginx-unprivileged:alpine@sha256:7ed6972cf804e680256d3dabe6e60e74eb47ea5ca385e9bb82e49d534cc9d6c5

# Add labels
LABEL maintainer="support@materialize.com" \
    version="1.0" \
    description="Materialize Console"

# Copy built assets
COPY --from=builder /app/dist /usr/share/nginx/html

# Copy nginx configuration
COPY misc/docker/nginx.conf.template /etc/nginx/templates/default.conf.template
COPY misc/docker/metrics.js /etc/nginx/njs/metrics.js
# The metrics need the njs module, and `load_module` only works in the main
# context, ahead of the `http` block that includes the template.
RUN sed -i '1i load_module modules/ngx_http_js_module.so;' /etc/nginx/nginx.conf

ENV MZ_NGINX_LISTENER_CONFIG="listen 8080;"
ENV MZ_NGINX_METRICS_LISTENER_CONFIG="listen 8081;"
# This value has to just be set in order for the entrpoint to auto-detect the local resolvers
# and put them in NGINX_LOCAL_RESOLVERS
ENV NGINX_ENTRYPOINT_LOCAL_RESOLVERS='true'

# Start Nginx
CMD ["nginx", "-g", "daemon off;"]
