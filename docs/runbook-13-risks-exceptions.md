# bus-api-v6 — Known risks and security exceptions

## Operational risk

A 202 establishes broker acceptance only. Correlate topic, event time and consumer lag for missing side effects. During bounded reconnects health can stay green while publishing is unavailable.

## Exception status

The pinned deployment helper contains a repository-scoped OpenSSL risk acceptance that expired on 2 December 2026 UTC. Treat it as historical evidence only. New releases must satisfy the active gate.

## Accountability

The service owner tracks mitigation and closure evidence. Security maintains any formal acceptance, affected environment and artifact, compensating control, review date and expiry. Confirm current status in that register for the audit period.

## References and evidence

- [src/api/bus/bus.service.ts](../src/api/bus/bus.service.ts) · [src/api/bus/event-payload-validator.service.ts](../src/api/bus/event-payload-validator.service.ts)
- [README.md](../README.md)
- [Pinned image admission code](https://github.com/topcoder-platform/tc-deploy-scripts/blob/a07be974284e115a109479b800612d858a196693/tcdeploy.py)
- [Vulnerability and patch management](runbook-12-vulnerability-patch-management.md)
