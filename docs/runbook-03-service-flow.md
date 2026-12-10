# bus-api-v6 — Service flow

## Processing sequence

1. Validate the topic, originator, timestamp, MIME type and payload envelope. Preserve additional fields for downstream consumers.
2. Wait for Kafka to accept the record before returning 202. Downstream consumers process it on their own offsets and can fail after HTTP success.

## Failure at the boundary

A 202 establishes broker acceptance only. Correlate topic, event time and consumer lag for missing side effects. During bounded reconnects health can stay green while publishing is unavailable.

Compare producer readiness and reconnect transitions with publish acknowledgements and downstream partition lag. Topic names and timestamps suffice for most investigations.

## References and evidence

- [src/api/bus/bus.service.ts](../src/api/bus/bus.service.ts) · [src/api/bus/event-payload-validator.service.ts](../src/api/bus/event-payload-validator.service.ts) · [src/shared/modules/kafka/kafka-producer.service.ts](../src/shared/modules/kafka/kafka-producer.service.ts)
- [L1 troubleshooting guide](runbook-09-l1-troubleshooting.md)
