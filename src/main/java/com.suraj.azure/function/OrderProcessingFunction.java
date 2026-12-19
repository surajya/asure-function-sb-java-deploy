package com.suraj.azure.function;

import com.azure.messaging.servicebus.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.FunctionName;
import com.microsoft.azure.functions.annotation.ServiceBusQueueTrigger;

public class OrderProcessingFunction {

    private static final ObjectMapper mapper = new ObjectMapper();

    @FunctionName("OrderProcessor")
    public void processOrder(
            @ServiceBusQueueTrigger(
                name = "message",
                queueName = "order-processing-queue",
                connection = "ServiceBusConnection"
            ) String message,
            ExecutionContext context) {

        try {
            JsonNode order = mapper.readTree(message);

            String orderId = order.path("orderId").asText();
            int quantity = order.path("quantity").asInt();
            double totalAmount = order.path("totalAmount").asDouble();

            if (orderId.isBlank() || quantity <= 0 || totalAmount <= 0) {
                throw new IllegalArgumentException("Invalid order");
            }

            context.getLogger().info("Order validated: " + orderId);

            String connectionString =
                    System.getenv("ServiceBusConnection");

            try (ServiceBusSenderClient sender =
                    new ServiceBusClientBuilder()
                        .connectionString(connectionString)
                        .sender()
                        .queueName("payment-processing-queue")
                        .buildClient()) {

                sender.sendMessage(new ServiceBusMessage(message));
            }

            context.getLogger().info(
                    "Order forwarded to Payment Service: " + orderId);

        } catch (Exception e) {
            context.getLogger().severe(
                    "Order processing failed: " + e.getMessage());
            throw new RuntimeException(e);
        }
    }
}
