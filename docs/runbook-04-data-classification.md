# bus-api-v6 — Data flow and classification

## Personally identifiable information (PII)

**PII in transit.** Publishers can submit complete event payloads, including email requests with recipient addresses, names and personalized template data. Bus validates the envelope and publishes the supplied body to Kafka. Classify the payload, any identifying message key and downstream copies according to the personal information they carry. [event-payload-validator.service.ts](../src/api/bus/event-payload-validator.service.ts) · [bus.service.ts](../src/api/bus/bus.service.ts) · [README.md](../README.md)

**Handling.** Use topic, time and delivery status for investigation. Keep raw records, payload samples and replay extracts containing PII within the authorized producer and consumer boundary.

## Data in motion

Validate the topic, originator, timestamp, MIME type and payload envelope. Preserve additional fields for downstream consumers. Wait for Kafka to accept the record before returning 202. Downstream consumers process it on their own offsets and can fail after HTTP success.

| Boundary | Data or operation | Handling |
| --- | --- | --- |
| Business data | Event payload and key, originator, topic and timestamp | Payload inherits its producer's classification. |
| Kafka partition | Producer-defined event body, topic and optional key | The producer owns classification. Confirm topic retention and consumer access with the broker owner. |
| Producer acknowledgement | HTTP status after broker acceptance | An acknowledgement carries no downstream delivery receipt. |
| Diagnostic record | Time, operation, status and redacted correlation reference | Internal operational data. Restrict access to any identifier that can be joined back to a person. |
| Authentication boundary | Credentials, tokens and signed capabilities used by this workload | Restricted. Keep values out of URLs shared for support, exports and scan evidence. |

## Persistence and disclosure

Publishing requires a machine with write:bus_api or a human administrator. Topic enumeration requires read:bus_topics on a machine token. Health reads cached producer state.

Use the classifications above as engineering handling guidance. The data owner supplies the applicable retention period and deletion schedule for each production store and export.

## References and evidence

- [src/api/bus/bus.service.ts](../src/api/bus/bus.service.ts) · [src/api/bus/event-payload-validator.service.ts](../src/api/bus/event-payload-validator.service.ts) · [src/shared/modules/kafka/kafka-producer.service.ts](../src/shared/modules/kafka/kafka-producer.service.ts)
- [Architecture diagram](runbook-02-architecture.md)
- [Backup, recovery and disaster recovery](runbook-11-backup-recovery-dr.md)
