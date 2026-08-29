package demo.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Payment succeeded.
 *
 * Note what this is NOT: a response to a request. payments was never asked
 * anything - it observed OrderCreated and published its own conclusion. orders
 * is not waiting for this and does not consume it; the saga does.
 */
public record PaymentAuthorizedEvent(
        String eventId,
        String aggregateId,
        Instant occurredAt,
        BigDecimal amount,
        String currency
) implements DomainEvent {

    @Override
    public String eventType() {
        return "PaymentAuthorized";
    }

    public static PaymentAuthorizedEvent from(OrderCreatedEvent order) {
        return new PaymentAuthorizedEvent(
                UUID.randomUUID().toString(),
                order.aggregateId(),
                Instant.now(),
                order.total(),
                order.currency()
        );
    }
}
