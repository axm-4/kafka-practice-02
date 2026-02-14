package org.example.client;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.errors.WakeupException;
import org.example.common.SimpleMessage;
import org.example.consumer.AbstractSimpleMessageConsumer;

import java.io.PrintStream;
import java.time.Duration;
import java.util.Objects;

public class IncomingMessagesPrinter extends AbstractSimpleMessageConsumer {
    protected final PrintStream targetPrintStream;
    protected final String username;

    protected IncomingMessagesPrinter(String serverAddress,
                                      String username,
                                      String topicName,
                                      PrintStream targetPrintStream) {
        super(serverAddress, username, topicName);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // Начало чтения с самого начала
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true"); // Автоматический коммит смещений
        properties.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "6000");  // Время ожидания активности от консьюмера
        this.username = username;
        this.targetPrintStream = Objects.requireNonNull(targetPrintStream);
    }

    @Override
    public void awaitMessages() {
        init();
        try {
            while (!Thread.interrupted()) {
                ConsumerRecords<String, SimpleMessage> records = consumer.poll(Duration.ofMillis(100)); // Получение сообщений
                if (records.isEmpty()) {
                    continue;
                }
                for (ConsumerRecord<String, SimpleMessage> record : records) {
                    String recipient = record.key();
                    if (this.username.equals(recipient)) {
                        targetPrintStream.println(record.value());
                    }
                }
                consumer.commitSync();
            }
        } catch (WakeupException e) {
            System.out.println("Считывание завершается");
        } finally {
            consumer.close();
        }
    }
}
