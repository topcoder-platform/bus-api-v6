# bus-api-v6 — Authentication and authorization

## Trust decision

Publishing requires a machine with write:bus_api or a human administrator. Topic enumeration requires read:bus_topics on a machine token. Health reads cached producer state.

## Verification

For an authorized test identity, compare the requested operation, caller class and target resource with the policy in the linked implementation. Verify an allowed case and the corresponding denial in a controlled environment. Retain the policy revision and outcome. Omit credentials, raw claims and personal identifiers from audit evidence.

## References and evidence

- [src/api/bus/bus-events.controller.ts](../src/api/bus/bus-events.controller.ts) · [src/api/bus/bus-topics.controller.ts](../src/api/bus/bus-topics.controller.ts) · [src/shared/guards/m2m-scope.guard.ts](../src/shared/guards/m2m-scope.guard.ts)
- [Data flow and classification](runbook-04-data-classification.md)
