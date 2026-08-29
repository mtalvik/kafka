package demo.events;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Payment was refused - and this is the distinction the whole DLT section
 * depends on.
 *
 * A refused payment is not a malfunction. Nothing crashed, no retry would help,
 * and the system behaved exactly as designed. It is a FACT about the business,
 * so it gets a topic and travels the same road as any other fact.
 *
 * Throwing an exception here instead would route a normal business outcome
 * into the dead letter topic, where it would sit next to genuine
 * deserialization failures and broker timeouts waiting for an operator who has
 * no idea it is not a bug. The DLT is for what broke, not for what happened.
 */
public record PaymentRejectedEvent(
        String eventId,
        String aggregateId,
        Instant occurredAt,
        BigDecimal amount,
        String reason
) implements DomainEvent {

    @Override
    public String eventType() {
        return "PaymentRejected";
    }

    public static PaymentRejectedEvent from(OrderCreatedEvent order, String reason) {
        return new PaymentRejectedEvent(
                UUID.randomUUID().toString(),
                order.aggregateId(),
                Instant.now(),
                order.total(),
                reason
        );
    }
}
