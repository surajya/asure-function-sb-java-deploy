package com.suraj.azure.function;

import com.azure.messaging.servicebus.*;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.FunctionName;
import com.microsoft.azure.functions.annotation.ServiceBusQueueTrigger;

public class PaymentProcessingFunction {

    private static final ObjectMapper mapper = new ObjectMapper();

    @FunctionName("OrderPaymentProcessor")
    public void processPayment(
            @ServiceBusQueueTrigger(
                name = "message",
                queueName = "payment-processing-queue",
                connection = "ServiceBusConnection"
            ) String message,
            ExecutionContext context) {

        try {
            JsonNode order = mapper.readTree(message);

            String orderId = order.path("orderId").asText();

            context.getLogger().info(
                    "Simulating payment for order: " + orderId);

            String connectionString =
                    System.getenv("ServiceBusConnection");

            try (ServiceBusSenderClient sender =
                    new ServiceBusClientBuilder()
                        .connectionString(connectionString)
                        .sender()
                        .queueName("inventory-processing-queue")
                        .buildClient()) {

                sender.sendMessage(new ServiceBusMessage(message));
            }

            context.getLogger().info(
                    "Payment simulated successfully: " + orderId);

        } catch (Exception e) {
            context.getLogger().severe(
                    "Payment processing failed: " + e.getMessage());
            throw new RuntimeException(e);
        }
    }
}
