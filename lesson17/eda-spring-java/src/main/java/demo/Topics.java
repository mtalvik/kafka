package demo;

/**
 * The published vocabulary of this lesson.
 *
 * Every name here also exists as a kafka_topic resource in
 * lesson7/gitops/topics.tf. Nothing in this application creates topics -
 * spring.kafka.admin.auto-create is false and bob has no Cluster Create, so a
 * name that is in this file but not in Terraform fails at startup with
 * missing-topics-fatal rather than silently auto-creating a topic with the
 * wrong partition count.
 *
 * Naming rules, both of which are contract decisions rather than style:
 *
 *   past tense    - a topic named lesson17.reserve.inventory would be a
 *                   command queue in disguise, which is the "Event as RPC"
 *                   antipattern
 *   dotted scope  - <lesson>.<aggregate>.<fact>. The prefix is what the
 *                   Terraform ACL matches, so it cannot be decorative
 *
 * GROUP IDS ARE PART OF THE CONTRACT TOO. They are declared here rather than
 * inline in each @KafkaListener so that the Pub/Sub story is readable in one
 * place: four distinct groups consume ORDER_CREATED, therefore four
 * independent copies of that stream exist.
 */
public final class Topics {

    private Topics() {
    }

    public static final String ORDER_CREATED = "lesson17.order.created";

    public static final String PAYMENT_AUTHORIZED = "lesson17.payment.authorized";
    public static final String PAYMENT_REJECTED = "lesson17.payment.rejected";

    public static final String INVENTORY_RESERVED = "lesson17.inventory.reserved";
    public static final String INVENTORY_REJECTED = "lesson17.inventory.rejected";

    public static final String ORDER_CONFIRMED = "lesson17.order.confirmed";
    public static final String ORDER_CANCELLED = "lesson17.order.cancelled";

    // Kafka Streams router sinks.
    public static final String ORDER_HIGH_VALUE = "lesson17.order.high-value";
    public static final String ORDER_REGULAR = "lesson17.order.regular";

    /**
     * DeadLetterPublishingRecoverer appends this to whichever topic the failing
     * listener was reading, so every consumed topic needs a matching .dlt in
     * Terraform - not just ORDER_CREATED. The constant exists for the
     * verification consumer in the lab; the recoverer builds names itself.
     */
    public static final String DLT_SUFFIX = ".dlt";

    public static final String ORDER_CREATED_DLT = ORDER_CREATED + DLT_SUFFIX;

    /**
     * Consumer groups. One per service, all prefixed lesson17- so bob's
     * Group ACL keeps working if Read on Group "*" is ever tightened.
     */
    public static final class Groups {

        private Groups() {
        }

        public static final String PAYMENTS = "lesson17-payments";
        public static final String INVENTORY = "lesson17-inventory";
        public static final String SAGA = "lesson17-saga";
        public static final String NOTIFICATIONS = "lesson17-notifications";
        public static final String AUDIT = "lesson17-audit";
    }
}
