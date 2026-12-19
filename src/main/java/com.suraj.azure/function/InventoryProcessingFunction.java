package com.suraj.azure.function;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.FunctionName;
import com.microsoft.azure.functions.annotation.ServiceBusQueueTrigger;

public class InventoryProcessingFunction {

    private static final ObjectMapper mapper = new ObjectMapper();

    @FunctionName("InventoryProcessor")
    public void processInventory(
            @ServiceBusQueueTrigger(
                name = "message",
                queueName = "inventory-processing-queue",
                connection = "ServiceBusConnection"
            ) String message,
            ExecutionContext context) {

        try {
            JsonNode order = mapper.readTree(message);

            String orderId = order.path("orderId").asText();
            String productId = order.path("productId").asText();
            int quantity = order.path("quantity").asInt();

            context.getLogger().info(
                    "Simulating inventory reservation");

            context.getLogger().info(
                    "Order: " + orderId +
                    ", Product: " + productId +
                    ", Quantity: " + quantity);

            context.getLogger().info(
                    "Order processing completed: " + orderId);

        } catch (Exception e) {
            context.getLogger().severe(
                    "Inventory processing failed: " + e.getMessage());
            throw new RuntimeException(e);
        }
    }
}
