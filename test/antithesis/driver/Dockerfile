# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

MZFROM jobs

FROM python:3.15-slim-trixie@sha256:08a4c22c92b79ec821a7ad49768480039ee5b7accac3955228e75366e30abc8e

COPY --from=0 /usr/local/bin/persistcli /usr/local/bin/persistcli
ARG ANTITHESIS
RUN if [ -n "$ANTITHESIS" ]; then mkdir /symbols && ln -s /usr/local/bin/persistcli /symbols/; fi

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY --from=registry.k8s.io/kubectl:v1.37.3@sha256:82f06779a0dcd86225ffdb96c005418b9716093a39907a5ecf686d7a22e6b788 /bin/kubectl /usr/local/bin/

# Antithesis catalogs the assertions of the Python sources in this directory.
COPY driver.py persist_audit.py /opt/antithesis/catalog/
COPY first_start /opt/antithesis/test/v1/driver/

CMD ["python3", "-u", "/opt/antithesis/catalog/driver.py"]
