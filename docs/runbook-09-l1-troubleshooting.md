# bus-api-v6 — L1 troubleshooting guide

## Initial triage

1. Record the UTC onset, affected operation, observed status and scope of impact. Identify the last successful request or event without collecting its payload.
2. Compare desired and running ECS task counts, deployment events and the latest task probe for `/v6/bus/health`. Determine whether the first failure coincided with a new task revision.
3. Compare producer readiness and reconnect transitions with publish acknowledgements and downstream partition lag. Topic names and timestamps suffice for most investigations.

## Accepted event has no downstream effect

A 202 establishes broker acceptance only. Correlate topic, event time and consumer lag for missing side effects. During bounded reconnects health can stay green while publishing is unavailable.

If the affected state remains ambiguous, escalate to the service on-call with the revision, time window, correlation reference and dependency observations. Route suspected disclosure or incorrect authorization to Security through the restricted incident channel. Leave write retries, replay and rollback with the incident owner.

## Read-only ECS triage

With the production account and region selected, obtain the cluster and service from the linked target. This query returns rollout counts without fetching task environment values.

```bash
aws ecs describe-services --cluster "$ECS_CLUSTER" --services "$ECS_SERVICE" \
  --query 'services[].{desired:desiredCount,running:runningCount,pending:pendingCount,deployments:deployments[].[status,rolloutState,runningCount,desiredCount]}'
```

A healthy primary deployment with continuing business failures directs the investigation to the request or consumer path. Repeated task starts or a failed rollout directs it to the service events, stopped reason and application log stream.

## References and evidence

- [Production task probe](https://github.com/topcoder-platform/bus-api-v6/blob/4c58011e91064d80cc9857f6fc0721ddbea8ea7d/deploy/prod-healthcheck.json)
- [src/api/bus/bus.service.ts](../src/api/bus/bus.service.ts) · [src/api/bus/event-payload-validator.service.ts](../src/api/bus/event-payload-validator.service.ts) · [src/shared/modules/kafka/kafka-producer.service.ts](../src/shared/modules/kafka/kafka-producer.service.ts)
- [Logging and monitoring](runbook-08-logging-monitoring.md)
- [Deployment and rollback](runbook-10-deployment-rollback.md)
- [Production target selection](https://github.com/topcoder-platform/bus-api-v6/blob/4c58011e91064d80cc9857f6fc0721ddbea8ea7d/deploy/prod.json)
