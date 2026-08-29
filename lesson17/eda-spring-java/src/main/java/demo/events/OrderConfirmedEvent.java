package demo.events;

import java.time.Instant;
import java.util.UUID;

/**
 * The terminal fact for a successful order, published by the saga once both
 * PaymentAuthorized and InventoryReserved have arrived for the same orderId.
 *
 * The saga publishes this, not orders. orders emitted its fact and stopped
 * caring - it has no idea whether the order was confirmed, and asking it would
 * be reintroducing the synchronous chain through the back door.
 */
public record OrderConfirmedEvent(
        String eventId,
        String aggregateId,
        Instant occurredAt
) implements DomainEvent {

    @Override
    public String eventType() {
        return "OrderConfirmed";
    }

    public static OrderConfirmedEvent forOrder(String orderId) {
        return new OrderConfirmedEvent(UUID.randomUUID().toString(), orderId, Instant.now());
    }
}
