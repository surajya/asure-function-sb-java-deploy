package com.suraj.azure.function;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.FunctionName;
import com.microsoft.azure.functions.annotation.ServiceBusTopicTrigger;

public class OrderInventorySubscriber {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @FunctionName("OrderInventorySubscriber")
    public void process(
            @ServiceBusTopicTrigger(
                    name = "message",
                    topicName = "order-events-topic",
                    subscriptionName = "inventory-subscription",
                    connection = "ServiceBusConnection"
            ) String message,
            final ExecutionContext context) {
        try {
            JsonNode order = MAPPER.readTree(message);
            String orderId = order.path("orderId").asText();
            if (orderId.isBlank()) {
                throw new IllegalArgumentException("Missing orderId");
            }
            context.getLogger().info("Inventory event received: " + orderId);
            // Hands-on only: no real inventory operation is performed.
        } catch (Exception e) {
            context.getLogger().severe("Inventory subscriber failed: " + e.getMessage());
            throw new RuntimeException("Inventory subscriber failed", e);
        }
    }
}
