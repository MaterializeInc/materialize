# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

MZFROM jobs

FROM python:3.15-slim-trixie@sha256:b70a7fb3e60ceaf202ec9643be7d05cfddd334840ec58c54cda64242d743e41d

COPY --from=0 /usr/local/bin/persistcli /usr/local/bin/persistcli
ARG ANTITHESIS
RUN if [ -n "$ANTITHESIS" ]; then mkdir /symbols && ln -s /usr/local/bin/persistcli /symbols/; fi

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY --from=registry.k8s.io/kubectl:v1.37.4@sha256:ffa73f706fa1bd37dee6b5300670334b0275a8754ac263f7623b1ff51e219c21 /bin/kubectl /usr/local/bin/

# Antithesis catalogs the assertions of the Python sources in this directory.
COPY driver.py persist_audit.py /opt/antithesis/catalog/
COPY first_start /opt/antithesis/test/v1/driver/

CMD ["python3", "-u", "/opt/antithesis/catalog/driver.py"]
