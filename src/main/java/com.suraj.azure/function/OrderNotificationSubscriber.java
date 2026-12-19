package com.suraj.azure.function;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.FunctionName;
import com.microsoft.azure.functions.annotation.ServiceBusTopicTrigger;

public class OrderNotificationSubscriber {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @FunctionName("OrderNotificationSubscriber")
    public void process(
            @ServiceBusTopicTrigger(
                    name = "message",
                    topicName = "order-events-topic",
                    subscriptionName = "notification-subscription",
                    connection = "ServiceBusConnection"
            ) String message,
            final ExecutionContext context) {
        try {
            JsonNode order = MAPPER.readTree(message);
            String orderId = order.path("orderId").asText();
            if (orderId.isBlank()) {
                throw new IllegalArgumentException("Missing orderId");
            }
            context.getLogger().info("Notification event received: " + orderId);
            // Hands-on only: no real notification operation is performed.
        } catch (Exception e) {
            context.getLogger().severe("Notification subscriber failed: " + e.getMessage());
            throw new RuntimeException("Notification subscriber failed", e);
        }
    }
}
