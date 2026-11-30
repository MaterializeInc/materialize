# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# The materialized image with /mzdata on LazyFS, see lazyfs-entrypoint.sh.

MZFROM lazyfs AS lazyfs

MZFROM materialized

USER root
RUN apt-get update \
    && TZ=UTC DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends fuse3 \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir /mzdata-lazyfs \
    && chown materialize:materialize /mzdata-lazyfs
COPY --from=lazyfs /output/lazyfs /usr/local/bin/
COPY --from=lazyfs /output/libpcache.so /usr/local/lib/
RUN ldconfig
COPY lazyfs.toml /etc/
COPY lazyfs-entrypoint.sh /usr/local/bin/
USER materialize

ENTRYPOINT ["tini", "--", "lazyfs-entrypoint.sh"]
