package demo.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * The fact that starts everything: an order was placed.
 *
 * Published by orders, consumed independently by payments, inventory, audit
 * and the Streams router - four consumer groups, one topic, no knowledge of
 * each other. Adding a fifth subscriber requires no change here, which is the
 * whole argument for EDA over the synchronous chain.
 */
public record OrderCreatedEvent(
        String eventId,
        String aggregateId,
        Instant occurredAt,
        String customerId,
        String currency,
        List<OrderLine> lines
) implements DomainEvent {

    @Override
    public String eventType() {
        return "OrderCreated";
    }

    public BigDecimal total() {
        return lines.stream()
                .map(OrderLine::lineTotal)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
    }

    public static OrderCreatedEvent of(String orderId, String customerId, String currency, List<OrderLine> lines) {
        return new OrderCreatedEvent(
                UUID.randomUUID().toString(),
                orderId,
                Instant.now(),
                customerId,
                currency,
                lines
        );
    }
}
