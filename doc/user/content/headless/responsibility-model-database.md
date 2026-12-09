## Every deployment

These responsibilities apply to the database itself, whether you use
Materialize Cloud or run Materialize Self-Managed yourself. For how to put them into
practice, see
[Operating Materialize in production](/production-readiness/operating-materialize/).

### Backup of source data

The data of record is expected to be maintained in your upstream systems.
Customers are responsible for maintaining backups of their original data:

- **Regular backups.** Implement backup schedules that align with your data
    recovery and business continuity plans.

- **Data integrity.** Verify the integrity of backups to ensure data is
    complete and accurate, enabling effective recovery if needed.

- **Secure storage.** Use secure and reliable storage to protect your backups
    from unauthorized access and data loss.

### Recovery

Responsibility for recovery from data connectivity issues rests with the
customer. In the event of an outage or disruption, customers are expected to:

- **Connection recovery.** Re-establish connections to Materialize promptly to
    minimize downtime.

- **Data resynchronization.** Where data streaming is interrupted, have
    mechanisms in place to resynchronize any missing data once connectivity is
    restored.

- **Monitoring and alerts.** Implement monitoring to quickly detect and respond
    to connectivity issues.

### Account management

User accounts and permissions are set by the customer using native
[access control](/security/) features. Configure role-based access control
(RBAC), and audit and monitor user activity.

### Data accuracy

Materialize is the data processor and our customers are the data controllers.
Data accuracy and completeness is fully controlled by platform users.

### Data governance

Materialize customers have full responsibility for responding to customer data
privacy and governance requests. For details, see our
[Privacy Policy](https://materialize.com/privacy-policy/).

### Responsibility matrix: every deployment

| Area | Materialize responsibilities | Customer responsibilities |
|------|------------------------------|---------------------------|
| Backups | | - Source data backups<br>- Integrity and security of source data backups |
| Connection recovery | | - Re-establish dropped connections<br>- Data resynchronization<br>- Monitoring and alerting on connection failure<br>- Client-side disaster recovery |
| Data | - Data processing integrity and correctness | - Data accuracy and quality<br>- Data privacy compliance<br>- Data governance<br>- Data retention policies |
| Access control | - Enforce customer-configured authorization controls | - Create and manage users, roles, and permissions<br>- Configure role-based access control (RBAC)<br>- Audit and monitor user activity |
