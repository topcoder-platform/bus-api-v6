# bus-api-v6 — Architecture diagram

Provides synchronous HTTP admission to an asynchronous Kafka bus. A producer acknowledgement marks the boundary of the API's delivery guarantee.

```mermaid
flowchart LR
    inputNode["Service publishers and admin tools"] -->|"HTTPS"| serviceNode["bus-api-v6 on ECS"]
    serviceNode -.->|"publish events and read topic metadata"| dep0["Kafka"]
```

CircleCI promotes an image digest to ECS. The production manifest identifies the service, task family and container-to-image mapping.

## References and evidence

- [src/api/bus/bus.service.ts](../src/api/bus/bus.service.ts) · [src/api/bus/event-payload-validator.service.ts](../src/api/bus/event-payload-validator.service.ts) · [src/shared/modules/kafka/kafka-producer.service.ts](../src/shared/modules/kafka/kafka-producer.service.ts)
- [Production target selection](https://github.com/topcoder-platform/bus-api-v6/blob/4c58011e91064d80cc9857f6fc0721ddbea8ea7d/deploy/prod.json)
- [Restricted infrastructure evidence](https://github.com/topcoder-platform/v6-services-iac/blob/dee28e8a34b08f5c049c863f49560f96f01b7ae7/services/bus-api-v6/deploy/prod-baseline.json)
