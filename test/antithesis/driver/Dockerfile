# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

MZFROM jobs

FROM python:3.15-slim-trixie@sha256:614f36057c9e5cc2d5e0f537d9e6986170e27bc010d05aefe969ab3e11da9f5f

COPY --from=0 /usr/local/bin/persistcli /usr/local/bin/persistcli
ARG ANTITHESIS
RUN if [ -n "$ANTITHESIS" ]; then mkdir /symbols && ln -s /usr/local/bin/persistcli /symbols/; fi

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY --from=registry.k8s.io/kubectl:v1.38.0@sha256:7e9c684fa950b451d3e0a1a70f58ed5896873280819abdf83987bddbac65e9c5 /bin/kubectl /usr/local/bin/

COPY materialize /opt/materialize/misc/python/materialize
ENV MZ_ROOT=/opt/materialize PYTHONPATH=/opt/materialize/misc/python

# Antithesis catalogs the assertions of the Python sources in this directory.
COPY driver.py parallel_workload.py persist_audit.py /opt/antithesis/catalog/
COPY first_start /opt/antithesis/test/v1/driver/

CMD ["python3", "-u", "/opt/antithesis/catalog/driver.py"]
