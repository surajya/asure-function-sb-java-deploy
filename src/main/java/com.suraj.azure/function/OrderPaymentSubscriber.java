package com.suraj.azure.function;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.FunctionName;
import com.microsoft.azure.functions.annotation.ServiceBusTopicTrigger;

public class OrderPaymentSubscriber {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @FunctionName("OrderPaymentSubscriber")
    public void process(
            @ServiceBusTopicTrigger(
                    name = "message",
                    topicName = "order-events-topic",
                    subscriptionName = "payment-subscription",
                    connection = "ServiceBusConnection"
            ) String message,
            final ExecutionContext context) {
        try {
            JsonNode order = MAPPER.readTree(message);
            String orderId = order.path("orderId").asText();
            if (orderId.isBlank()) {
                throw new IllegalArgumentException("Missing orderId");
            }
            context.getLogger().info("Payment event received: " + orderId);
            // Hands-on only: no real payment operation is performed.
        } catch (Exception e) {
            context.getLogger().severe("Payment subscriber failed: " + e.getMessage());
            throw new RuntimeException("Payment subscriber failed", e);
        }
    }
}
