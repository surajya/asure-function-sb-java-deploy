package com.suraj.azure.function;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.FunctionName;
import com.microsoft.azure.functions.annotation.ServiceBusQueueTrigger;

public class InvoiceProcessorFunction {

	private static final ObjectMapper mapper = new ObjectMapper();

	@FunctionName("InvoiceProcessor")
	public void processInvoice(
			@ServiceBusQueueTrigger(name = "message", queueName = "invoice-processing-queue", connection = "ServiceBusConnection") String message,
			final ExecutionContext context) {

		try {
			context.getLogger().info("Invoice message received");

			JsonNode invoice = mapper.readTree(message);

			String invoiceId = invoice.path("invoiceId").asText();
			String customerName = invoice.path("customerName").asText();
			double amount = invoice.path("amount").asDouble();

			context.getLogger().info("Invoice ID: " + invoiceId);
			context.getLogger().info("Customer: " + customerName);
			//context.getLogger().info("Amount: " + amount);

			if (invoiceId.isBlank() || !invoice.path("amount").isNumber() || amount <= 0) {
				throw new IllegalArgumentException("Invalid invoice ID or amount");
			}

			context.getLogger().info("Invoice processed successfully: " + invoiceId);

		} catch (Exception e) {
			context.getLogger().severe("Invoice processing failed: " + e.getMessage());

			throw new RuntimeException("Invoice processing failed", e);
		}
	}
}