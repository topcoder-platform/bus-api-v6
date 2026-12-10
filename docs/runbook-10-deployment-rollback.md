# bus-api-v6 — Deployment and rollback

## Production promotion

1. Review the code and configuration promoted to master. Record the currently healthy task revision and image digest before promotion. Release approval in CircleCI occurs at approve-prod before deploy-prod.
2. The production workflow builds the candidate and the deployment identity uses repository-bound OIDC. The deployer evaluates the candidate image and promotes the approved digest to ECS.
3. Follow service events to steady state. Compare the running image digest with the approved candidate, verify the task probe and exercise a representative read or worker outcome.

## Rollback decision and verification

If the rollout fails, inspect ECS deployment events and circuit-breaker status. Confirm which revision is actually serving. If operator action is required, the release owner can restore the last healthy compatible task revision through the approved ECS release process. Recheck task health, digest and the affected business operation.

A task rollback changes executable code. Evaluate schema compatibility, secret versions and external side effects before rolling back a release that has already processed writes or events.

## References and evidence

- [Production workflow](https://github.com/topcoder-platform/bus-api-v6/blob/4c58011e91064d80cc9857f6fc0721ddbea8ea7d/.circleci/config.yml) · [Production target selection](https://github.com/topcoder-platform/bus-api-v6/blob/4c58011e91064d80cc9857f6fc0721ddbea8ea7d/deploy/prod.json) · [Production deployment job](https://app.circleci.com/workflow/a5fc9ff2-a9ce-4d3c-8ab4-073bf9228f7f/job/467778c3-c439-4fd5-bb74-fe89ed43e556) · [Merged production PR](https://github.com/topcoder-platform/bus-api-v6/pull/40)
- [deploy/release.py](../deploy/release.py) · [deploy/MIGRATION.md](../deploy/MIGRATION.md)
- [Production task probe](https://github.com/topcoder-platform/bus-api-v6/blob/4c58011e91064d80cc9857f6fc0721ddbea8ea7d/deploy/prod-healthcheck.json)
