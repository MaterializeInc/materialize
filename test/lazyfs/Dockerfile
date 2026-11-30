# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Build LazyFS (https://github.com/dsrhaslab/lazyfs), a FUSE file system that
# keeps written data in its own page cache until the application fsyncs it.
# Killing the LazyFS process discards all unsynced data, the way a power loss
# discards the kernel page cache. This image only carries the build output, for
# images like materialized-lazyfs to copy in, so LazyFS is compiled once and
# not on every Materialize build.

# debian-base fetches apt sources over HTTPS.
MZFROM debian-base AS builder

# Past the 0.3.1 release for dsrhaslab/lazyfs#21, which reports that in 0.3.1
# listing a directory made every file in it 0 bytes in the kernel's view and
# dropped dirty pages of a running process. Postgres and the persist file blob
# both list their directories.
ARG LAZYFS_COMMIT=3edad01aa936b81fed9bd64e47e725fc5ef6c977

RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    ca-certificates \
    cmake \
    g++ \
    git \
    libfuse3-dev \
    make \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /build/lazyfs
RUN git init -q \
    && git fetch -q --depth 1 https://github.com/dsrhaslab/lazyfs.git ${LAZYFS_COMMIT} \
    && git checkout -q FETCH_HEAD \
    && (cd libs/libpcache && ./build.sh) \
    && (cd lazyfs && ./build.sh)

FROM scratch
COPY --from=builder /build/lazyfs/lazyfs/build/lazyfs /output/lazyfs
COPY --from=builder /build/lazyfs/libs/libpcache/build/libpcache.so /output/libpcache.so
