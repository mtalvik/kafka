package demo.events;

import java.time.Instant;
import java.util.UUID;

/**
 * The terminal fact for a failed order.
 *
 * Carries the reason, because a consumer that only learns "cancelled" has to
 * go and ask why - and there is nobody to ask in an event-driven system. The
 * reason travels with the fact or it is lost.
 *
 * Worth noting what this demo does NOT do: compensation. A real saga that
 * cancels after payment succeeded must release the funds, which means a
 * ReleasePayment command and a PaymentReleased fact. Left out to keep the
 * lesson to one hour, but the omission is the interesting part - "cancel" is
 * cheap only while nothing irreversible has happened yet.
 */
public record OrderCancelledEvent(
        String eventId,
        String aggregateId,
        Instant occurredAt,
        String reason
) implements DomainEvent {

    @Override
    public String eventType() {
        return "OrderCancelled";
    }

    public static OrderCancelledEvent forOrder(String orderId, String reason) {
        return new OrderCancelledEvent(UUID.randomUUID().toString(), orderId, Instant.now(), reason);
    }
}
