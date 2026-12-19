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

public class InvoiceDlqAlertFunction {

    private static final ObjectMapper mapper = new ObjectMapper();

    @FunctionName("InvoiceDlqAlert")
    public void processDeadLetter(
            @ServiceBusQueueTrigger(
                name = "message",
                queueName = "invoice-function-sql-queue/$deadletterqueue",
                connection = "ServiceBusConnection"
            ) String message,
            final ExecutionContext context) {

        try {
            JsonNode invoice = mapper.readTree(message);

            String invoiceId = invoice.path("invoiceId").asText();
            String customerName = invoice.path("customerName").asText();

            context.getLogger().warning(
                "Dead-letter message received: " + invoiceId);

            String connectionString =
                System.getenv("ACS_CONNECTION_STRING");

            String sender =
                System.getenv("ACS_SENDER_EMAIL");

            String recipient =
                System.getenv("PAYMENT_ALERT_EMAIL");

            EmailClient emailClient = new EmailClientBuilder()
                .connectionString(connectionString)
                .buildClient();

            EmailMessage email = new EmailMessage()
                .setSenderAddress(sender)
                .setToRecipients(recipient)
                .setSubject("DLQ Alert - Invoice " + invoiceId)
                .setBodyPlainText(
                    "Hello Team,\n\n" +
                    "An invoice message has moved to the Dead-Letter Queue.\n\n" +
                    "Invoice ID: " + invoiceId + "\n" +
                    "Customer: " + customerName + "\n" +
                    "Queue: invoice-function-sql-queue\n\n" +
                    "Please investigate the failure.\n\n" +
                    "Thanks,\nAzure Monitoring"
                );

            SyncPoller<EmailSendResult, EmailSendResult> poller =
                emailClient.beginSend(email);

            EmailSendResult result =
                poller.waitForCompletion().getValue();

            context.getLogger().info(
                "DLQ alert email operation status: " +
                result.getStatus());

        } catch (Exception e) {
            context.getLogger().severe(
                "DLQ alert failed: " + e.getMessage());

            throw new RuntimeException(e);
        }
    }
}
