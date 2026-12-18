package com.suraj.azure.function;

import com.azure.communication.email.EmailClient;
import com.azure.communication.email.EmailClientBuilder;
import com.azure.communication.email.models.EmailMessage;
import com.azure.communication.email.models.EmailSendResult;
import com.azure.core.util.polling.SyncPoller;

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

            if (!"FAILED".equalsIgnoreCase(status)) {
                context.getLogger().info(
                    "No email required for payment: " + paymentId);
                return;
            }

            String connectionString =
                System.getenv("ACS_CONNECTION_STRING");

            String sender =
                System.getenv("ACS_SENDER_EMAIL");

            String recipient =
                System.getenv("PAYMENT_ALERT_EMAIL");

            if (connectionString == null || connectionString.isBlank()
                    || sender == null || sender.isBlank()
                    || recipient == null || recipient.isBlank()) {
                throw new IllegalStateException(
                    "ACS email configuration is missing");
            }

            EmailClient emailClient = new EmailClientBuilder()
                .connectionString(connectionString)
                .buildClient();

            EmailMessage email = new EmailMessage()
                .setSenderAddress(sender)
                .setToRecipients(recipient)
                .setSubject("Payment Failed - " + paymentId)
                .setBodyPlainText(
                    "Hello Team,\n\n" +
                    "Payment processing failed.\n\n" +
                    "Payment ID: " + paymentId + "\n" +
                    "Invoice ID: " + invoiceId + "\n" +
                    "Failure Reason: " + reason + "\n\n" +
                    "Please investigate.\n\n" +
                    "Thanks,\nAzure Billing"
                );

            SyncPoller<EmailSendResult, EmailSendResult> poller =
                emailClient.beginSend(email);

            EmailSendResult result =
                poller.waitForCompletion().getValue();

            context.getLogger().info("Email operation completed. Status: " + result.getStatus() + ", ID: " + result.getId());

        } catch (Exception e) {
            context.getLogger().severe(
                "Payment notification failed: " + e.getMessage());

            throw new RuntimeException(
                "Payment notification failed", e);
        }
    }
}
