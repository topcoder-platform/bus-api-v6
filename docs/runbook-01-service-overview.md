# bus-api-v6 — Service overview

Provides synchronous HTTP admission to an asynchronous Kafka bus. A producer acknowledgement marks the boundary of the API's delivery guarantee.

CircleCI promotes an image digest to ECS. The production manifest identifies the service, task family and container-to-image mapping.

Reviewed against [`develop@4353ff1e`](https://github.com/topcoder-platform/bus-api-v6/tree/4353ff1e2198beb48d3cbf1f06fddf0b2f14546b) and [`master@4c58011e`](https://github.com/topcoder-platform/bus-api-v6/tree/4c58011e91064d80cc9857f6fc0721ddbea8ea7d) on 10 December 2026. The release job identifies the artifact deployed for a particular run.

## Runbook

- [Architecture diagram](runbook-02-architecture.md)
- [Service flow](runbook-03-service-flow.md)
- [Data flow and classification](runbook-04-data-classification.md)
- [API and Swagger reference](runbook-05-api-reference.md)
- [Authentication and authorization](runbook-06-authentication-authorization.md)
- [Secrets and certificate management](runbook-07-secrets-certificates.md)
- [Logging and monitoring](runbook-08-logging-monitoring.md)
- [L1 troubleshooting guide](runbook-09-l1-troubleshooting.md)
- [Deployment and rollback](runbook-10-deployment-rollback.md)
- [Backup, recovery and disaster recovery](runbook-11-backup-recovery-dr.md)
- [Vulnerability and patch management](runbook-12-vulnerability-patch-management.md)
- [Known risks and security exceptions](runbook-13-risks-exceptions.md)

## References and evidence

- [README.md](../README.md) · [.nvmrc](../.nvmrc)
- [Production workflow](https://github.com/topcoder-platform/bus-api-v6/blob/4c58011e91064d80cc9857f6fc0721ddbea8ea7d/.circleci/config.yml) · [Production target selection](https://github.com/topcoder-platform/bus-api-v6/blob/4c58011e91064d80cc9857f6fc0721ddbea8ea7d/deploy/prod.json) · [Production deployment job](https://app.circleci.com/workflow/a5fc9ff2-a9ce-4d3c-8ab4-073bf9228f7f/job/467778c3-c439-4fd5-bb74-fe89ed43e556) · [Merged production PR](https://github.com/topcoder-platform/bus-api-v6/pull/40)
