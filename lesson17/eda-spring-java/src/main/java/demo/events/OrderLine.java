package demo.events;

import java.math.BigDecimal;

/**
 * One line of an order.
 *
 * Carries sku, quantity and price and nothing else. The internal product
 * catalogue entry has a supplier, a warehouse location, a tax category and a
 * dozen other fields - publishing those would be the "Fat event" antipattern:
 * every consumer becomes coupled to the shape of the orders service's internal
 * model, and every refactoring there breaks someone downstream.
 *
 * The test for what belongs in a payload: would a subscriber be unable to do
 * its job without this field? payments needs price and quantity to compute a
 * total. Nobody needs the warehouse location.
 */
public record OrderLine(String sku, int quantity, BigDecimal price) {

    public BigDecimal lineTotal() {
        return price.multiply(BigDecimal.valueOf(quantity));
    }
}
