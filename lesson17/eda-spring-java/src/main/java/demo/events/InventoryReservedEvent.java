package demo.events;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Stock was held for this order.
 *
 * Published by inventory in parallel with the payments decision - neither
 * service waits for the other, and the saga is what discovers that both have
 * happened. In the synchronous chain this step could only run after payment
 * returned; here the two are concurrent because neither has any reason to know
 * the other exists.
 */
public record InventoryReservedEvent(
        String eventId,
        String aggregateId,
        Instant occurredAt,
        List<OrderLine> lines
) implements DomainEvent {

    @Override
    public String eventType() {
        return "InventoryReserved";
    }

    public static InventoryReservedEvent from(OrderCreatedEvent order) {
        return new InventoryReservedEvent(
                UUID.randomUUID().toString(),
                order.aggregateId(),
                Instant.now(),
                order.lines()
        );
    }
}
