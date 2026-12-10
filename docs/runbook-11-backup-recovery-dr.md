# bus-api-v6 — Backup, recovery and disaster recovery

## Recovery unit

Recover the producer configuration independently of broker data. Ask the topic owner to verify retention, replication, offsets and downstream idempotency before authorizing replay.

## Recovery-point selection and exercise

1. Kafka retention and replication govern event availability. Obtain per-topic retention, partition recovery and consumer-offset evidence from the broker owner. Rebuilding the API image does not recover expired records.
2. Recover into an isolated target under the incident owner. Suppress production side effects and preserve the original resources during validation.
3. Record the newest reconciled transaction or event, elapsed recovery time and validation result. The incident owner authorizes cutover after data owners reconcile outstanding changes.

For a regional outage, the incident commander and data owners must verify recoverable copies, keys, identity settings and dependencies in the proposed recovery region before directing traffic there. Regional failover capability and achieved recovery times require a recorded exercise.

## Proposed recovery objectives

**RTO 1 hour for publication. Proposed recovery criterion: preserve every broker-acknowledged event inside the verified topic retention window.** Measure publication recovery with an approved canary and reconcile acknowledged offsets with the broker owner. A numeric storage RPO requires the broker recovery configuration and a replay exercise.

These are engineering targets for owner review. A timed exercise is required to establish achieved recovery.

## Evidence reviewed

The service release can be reconstructed from a pinned image. Broker replication, retention and consumer-offset recovery are separate controls. The audit review did not establish a measured broker recovery point for this service.

## Restore exercise and acceptance

Record the exercise date, cutoff, selected recovery point, elapsed recovery time, measured data loss, validation result and service-owner decision. The reviewed records did not establish a completed service-level restore exercise or an approved RTO or RPO. Retain the restore transcript and approval in the restricted audit case.

## References and evidence

- [src/api/bus/bus.service.ts](../src/api/bus/bus.service.ts) · [src/api/bus/event-payload-validator.service.ts](../src/api/bus/event-payload-validator.service.ts) · [src/shared/modules/kafka/kafka-producer.service.ts](../src/shared/modules/kafka/kafka-producer.service.ts)
- [Deployment and rollback](runbook-10-deployment-rollback.md)
- [Restricted infrastructure evidence](https://github.com/topcoder-platform/v6-services-iac/blob/dee28e8a34b08f5c049c863f49560f96f01b7ae7/services/bus-api-v6/deploy/prod-baseline.json)
