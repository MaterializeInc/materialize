-- Copyright Materialize, Inc. and contributors. All rights reserved.
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License in the LICENSE file at the
-- root of this repository, or online at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

{% macro deploy_await(poll_interval=15, lag_threshold='1s') %}
{#
  Checks all deployment clusters in one query per poll. A cluster must
  pass the replica health, hydration, and lag checks to be ready.

  ## Arguments
  - `poll_interval` (integer): Seconds between checks. Defaults to 15.
  - `lag_threshold` (string): Maximum allowed lag per cluster. Defaults to '1s'.

  ## Returns
  None when all deployment clusters are ready or none are configured.
#}

{% set target_config = internal_get_deployment_config() %}

{% set clusters = target_config.get('clusters', []) %}

{# Collect all deployment cluster names upfront #}
{% set deploy_clusters = [] %}
{% for cluster in clusters %}
    {% do deploy_clusters.append(adapter.generate_final_cluster_name(cluster, force_deploy_suffix=True)) %}
{% endfor %}

{% if deploy_clusters | length == 0 %}
    {{ log("No deployment clusters configured, skipping await.", info=True) }}
    {{ return(none) }}
{% endif %}

{{ log("Awaiting readiness for " ~ deploy_clusters | length ~ " cluster(s): " ~ deploy_clusters | join(", "), info=True) }}

{# Main polling loop — single query for all clusters #}
{% for i in range(1, 100000) %}
    {% set statuses = are_clusters_ready(deploy_clusters, lag_threshold) %}

    {# Check if all clusters are ready #}
    {% set all_ready = [] %}
    {% for cluster in deploy_clusters %}
        {% if cluster in statuses and statuses[cluster].ready %}
            {% do all_ready.append(cluster) %}
        {% endif %}
    {% endfor %}

    {% if all_ready | length == deploy_clusters | length %}
        {{ log("All " ~ deploy_clusters | length ~ " cluster(s) are ready.", info=True) }}
        {{ return(none) }}
    {% endif %}

    -- Be a good citizen and don't overwhelm mz_catalog_server
    {{ adapter.sleep(poll_interval) }}
{% endfor %}
{{ exceptions.raise_compiler_error("Clusters failed to become ready within a reasonable amount of time: " ~ deploy_clusters | join(", ")) }}
{% endmacro %}
