package com.suraj.azure.function;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.microsoft.azure.functions.ExecutionContext;
import com.microsoft.azure.functions.annotation.FunctionName;
import com.microsoft.azure.functions.annotation.ServiceBusQueueTrigger;

public class InvoiceSqlFunction {

    private static final ObjectMapper mapper = new ObjectMapper();

    @FunctionName("InvoiceSqlProcessor")
    public void processInvoice(
            @ServiceBusQueueTrigger(
                name = "message",
                queueName = "invoice-function-sql-queue",
                connection = "ServiceBusConnection"
            ) String message,
            final ExecutionContext context) {

        try {
            // Step 1: Parse invoice JSON
            JsonNode invoice = mapper.readTree(message);

            String invoiceId = invoice.path("invoiceId").asText();
            String customerName = invoice.path("customerName").asText();
            String status = invoice.path("status").asText();

            if (invoiceId.isBlank()
                    || customerName.isBlank()
                    || status.isBlank()
                    || !invoice.path("amount").isNumber()) {

                throw new IllegalArgumentException(
                    "Missing or invalid invoice details");
            }

           // BigDecimal amount =
                    invoice.path("amount").decimalValue();

            if (amount.compareTo(BigDecimal.ZERO) <= 0) {
                throw new IllegalArgumentException(
                    "Invoice amount must be greater than zero");
            }

            // Step 2: Read Azure SQL configuration
            String server = requireSetting("SQL_SERVER");
            String database = requireSetting("SQL_DATABASE");
            String username = requireSetting("SQL_USERNAME");
            String password = requireSetting("SQL_PASSWORD");

            // Step 3: Build JDBC connection
            String jdbcUrl =
                    "jdbc:sqlserver://" + server + ":1433;"
                    + "databaseName=" + database + ";"
                    + "encrypt=true;"
                    + "trustServerCertificate=false;"
                    + "hostNameInCertificate=*.database.windows.net;"
                    + "loginTimeout=30;";

            // Step 4: SQL insert
            String sql =
                    "INSERT INTO dbo.InvoiceMessages "
                    + "(InvoiceId, CustomerName, Amount, Status) "
                    + "VALUES (?, ?, ?, ?)";

            try (Connection connection =
                    DriverManager.getConnection(
                        jdbcUrl, username, password);

                 PreparedStatement statement =
                    connection.prepareStatement(sql)) {

                statement.setString(1, invoiceId);
                statement.setString(2, customerName);
                statement.setBigDecimal(3, amount);
                statement.setString(4, status);

                int rows = statement.executeUpdate();

                context.getLogger().info(
                    "Invoice inserted successfully. "
                    + "InvoiceId: " + invoiceId
                    + ", Rows inserted: " + rows);
            }

        } catch (Exception e) {

            context.getLogger().severe(
                "Invoice SQL processing failed: "
                + e.getMessage());

            throw new RuntimeException(
                "Invoice SQL processing failed", e);
        }
    }

    private static String requireSetting(String name) {

        //String value = System.getenv(name);

        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                "Missing application setting: " + name);
        }

        return value;
    }
}
