## Every deployment

These items come from
[Operating Materialize in production](/production-readiness/operating-materialize/).

### Targets ([section 1](/production-readiness/operating-materialize/#1-define-what-down-means))

- [ ] Freshness and latency targets and outage thresholds are written down for
      each critical object
- [ ] Baseline freshness and latency have been measured for at least a week,
      including the busiest day

### Access and queries ([section 2](/production-readiness/operating-materialize/#2-control-what-runs-on-production-clusters))

- [ ] RBAC limits who can create objects on, query, resize, or drop production
      clusters
- [ ] Ad hoc users, BI tools, and AI agents have their own roles, their own
      cluster where possible, and a default cluster per role
- [ ] SSO or MFA is required for people where your deployment supports it
- [ ] `statement_timeout` and `idle_in_transaction_session_timeout` are set on
      application, BI, ad hoc, and agent roles
- [ ] Application queries are served from clusters with the indexes they need

### Isolation and changes ([section 3](/production-readiness/operating-materialize/#3-isolate-production-and-change-it-safely))

- [ ] Production runs in its own environment, separate from dev, staging, and
      CI
- [ ] New views are tested in staging, and schema changes use blue/green
      deploys where possible
- [ ] Unused objects and clusters are cleaned up regularly
- [ ] Changes to production are recorded in a change log

### Cluster sizing ([section 4](/production-readiness/operating-materialize/#4-right-size-your-clusters))

- [ ] Production clusters are sized for their peak memory use, including
      rehydration, typically staying at or below about 60% of memory in steady
      state

### Upstream systems and sinks ([section 5](/production-readiness/operating-materialize/#5-upstream-systems-and-sinks))

- [ ] Owners of each upstream and downstream system know what Materialize
      relies on and coordinate changes with you
- [ ] Upstream change retention covers an extended Materialize outage
- [ ] Source data is backed up on a schedule, with backups verified and stored
      securely

### Monitoring ([section 6](/production-readiness/operating-materialize/#6-monitor-the-database))

- [ ] Alerts cover memory, CPU, source and replica status, freshness, and query
      latency
- [ ] Sink status and lag are monitored
- [ ] Upstream systems are monitored for health, lag, and change retention
- [ ] Production alerts route to an on-call person

### Applications ([section 7](/production-readiness/operating-materialize/#7-build-resilient-applications))

- [ ] Applications retry, reconnect, and use connection pooling
- [ ] `SUBSCRIBE` clients can resume after a reconnect
- [ ] You've decided what applications do when data is stale
- [ ] The network path to Materialize has no single point of failure
- [ ] Materialize is part of your disaster recovery plan, including how you'd
      re-ingest from source data backups

### Escalation ([section 8](/production-readiness/operating-materialize/#8-be-ready-to-escalate))

- [ ] Incident contacts, including after hours and someone who can approve
      changes, are shared with Materialize
- [ ] Your team can pull query history from `mz_recent_activity_log`, and every
      application, tool, and agent sets an `application_name`
- [ ] Your team knows how to report a production outage in the
      [Support Center](https://console.materialize.com/support)
