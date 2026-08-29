package demo.events;

import java.time.Instant;

/**
 * The event envelope.
 *
 * Every field here answers a specific failure, which is why the interface is
 * worth having at all rather than letting each event invent its own shape:
 *
 *   eventId        deduplication key. At-least-once delivery is the default,
 *                  so the same event WILL arrive twice; without a stable id
 *                  there is nothing to deduplicate on. Note it identifies the
 *                  EVENT, not the order - two different facts about the same
 *                  order have different eventIds and the same aggregateId.
 *
 *   eventType      lets a consumer reading a mixed stream branch without
 *                  deserializing into a concrete class first.
 *
 *   aggregateId    orderId throughout this demo, and also the KAFKA MESSAGE
 *                  KEY on every send. That is the single most consequential
 *                  decision in the project: it puts all events for one order
 *                  on one partition, so they stay ordered relative to each
 *                  other, while different orders process in parallel. Key the
 *                  events by customerId instead and the saga starts seeing
 *                  PaymentAuthorized before OrderCreated - the "Wrong key"
 *                  antipattern, which produces no error, just wrong answers.
 *
 *   occurredAt     when the fact happened in the domain. Deliberately not the
 *                  same as the broker's log-append timestamp, which is when
 *                  Kafka got told about it.
 *
 *   schemaVersion  consumers outlive producers. The lecture claims this field
 *                  exists in a well-formed event, so it exists here - the
 *                  original demo listed it on a slide and then shipped events
 *                  without it.
 */
public interface DomainEvent {

    String eventId();

    String eventType();

    String aggregateId();

    Instant occurredAt();

    default int schemaVersion() {
        return 1;
    }
}
