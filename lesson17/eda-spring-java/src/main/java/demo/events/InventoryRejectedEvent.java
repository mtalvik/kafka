package demo.events;

import java.time.Instant;
import java.util.UUID;

/**
 * Stock could not be held.
 *
 * The original demo declared InventoryReserved but never InventoryRejected,
 * while the slides promised both. The consequence was invisible but real: the
 * saga's cancellation path could only ever be reached through a payment
 * refusal, so "out of stock" was an outcome the system could not express.
 *
 * A domain where every step can fail but only one failure has a topic is a
 * domain that has been modelled halfway.
 */
public record InventoryRejectedEvent(
        String eventId,
        String aggregateId,
        Instant occurredAt,
        String sku,
        String reason
) implements DomainEvent {

    @Override
    public String eventType() {
        return "InventoryRejected";
    }

    public static InventoryRejectedEvent from(OrderCreatedEvent order, String sku, String reason) {
        return new InventoryRejectedEvent(
                UUID.randomUUID().toString(),
                order.aggregateId(),
                Instant.now(),
                sku,
                reason
        );
    }
}
