package org.example;

import java.sql.*;

public class MiniQueue {

    static final String URL = "jdbc:postgresql://ep-misty-snowflake-a8mguukm-pooler.eastus2.azure.neon.tech:5432/SQS_DB?sslmode=require";
    static final String USER = "SQS_DB_owner";
    static final String PASSWORD = "npg_Bi9wbI1AqtJW";

    static Connection conn;

    public static void connect() throws SQLException {
        conn = DriverManager.getConnection(URL, USER, PASSWORD);
        conn.setAutoCommit(true);
        System.out.println("Connected");
    }

    public static void insert(String queueName, String message) throws SQLException {
        String query = "INSERT INTO messages (queue_name, body) VALUES (?, ?)";
        PreparedStatement stmt = conn.prepareStatement(query);
        stmt.setString(1, queueName);
        stmt.setString(2, message);
        stmt.executeUpdate();
        System.out.println("Inserted");
    }

    public static void read(String queueName, int pollCount, int visibilityTimeoutMinutes) throws SQLException {
        String query = """
            UPDATE messages
            SET visibility_timeout = NOW() + (? || ' minutes')::INTERVAL,
                receive_count = receive_count + 1,
                status = 'inflight'
            WHERE id = (
                SELECT id FROM messages
                WHERE queue_name = ?
                AND (visibility_timeout IS NULL OR visibility_timeout < NOW())
                AND status = 'queued'
                ORDER BY sent_at
                LIMIT ?
                FOR UPDATE SKIP LOCKED
            )
            RETURNING *;
            """;

        PreparedStatement stmt = conn.prepareStatement(query);
        stmt.setInt(1, visibilityTimeoutMinutes);
        stmt.setString(2, queueName);
        stmt.setInt(3, pollCount);

        ResultSet rs = stmt.executeQuery();
        while (rs.next()) {
            System.out.println("Message: " + rs.getLong("id") + " | " + rs.getString("body"));
        }
    }

    public static void commit(long messageId) throws SQLException {
        String query = "UPDATE messages SET status = 'processed' WHERE id = ? RETURNING *";
        PreparedStatement stmt = conn.prepareStatement(query);
        stmt.setLong(1, messageId);
        ResultSet rs = stmt.executeQuery();
        if (rs.next()) {
            System.out.println("Committed message ID: " + messageId);
        }
    }

    public static void main(String[] args) throws SQLException {
        connect();

         insert("email", "Send hello@example.com");
         read("email", 1, 1);
         commit(2);
    }
}
