package com.suraj.azure.function;

package com.suraj.azure;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.FunctionName;
import com.microsoft.azure.functions.annotation.ServiceBusQueueTrigger;

public class PaymentFailureFunction {

    private static final ObjectMapper mapper = new ObjectMapper();

    @FunctionName("PaymentFailureProcessor")
    public void processPayment(
            @ServiceBusQueueTrigger(
                name = "message",
                queueName = "payment-failure-queue",
                connection = "ServiceBusConnection"
            ) String message,
            final ExecutionContext context) {

        try {
            JsonNode payment = mapper.readTree(message);

            String paymentId = payment.path("paymentId").asText();
            String invoiceId = payment.path("invoiceId").asText();
            String status = payment.path("paymentStatus").asText();
            String reason = payment.path("failureReason").asText();

            if (paymentId.isBlank() || invoiceId.isBlank()) {
                throw new IllegalArgumentException(
                    "Payment ID or Invoice ID is missing");
            }

            if ("FAILED".equalsIgnoreCase(status)) {
                context.getLogger().warning(
                    "PAYMENT FAILURE ALERT | Payment: " + paymentId
                    + " | Invoice: " + invoiceId
                    + " | Reason: " + reason
                );
            } else {
                context.getLogger().info(
                    "No failure notification required: " + paymentId
                );
            }

        } catch (Exception e) {
            context.getLogger().severe(
                "Payment processing error: " + e.getMessage()
            );
            throw new RuntimeException(e);
        }
    }
}
