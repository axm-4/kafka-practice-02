package org.example.client;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.example.common.CommonMessageSerializer;
import org.example.common.SimpleMessage;

import java.util.HashSet;
import java.util.Properties;
import java.util.Set;

public class ChatClient implements AutoCloseable {
    private static final String WRITE_TOPIC_NAME = "messages";
    private static final String READ_TOPIC_NAME = "filtered_messages";
    private static final String BLACKLIST_TOPIC_NAME = "blocked_users";
    private static final String CENSORSHIP_TOPIC_NAME = "censorship_words";

    private final Set<String> blacklist = new HashSet<>(); // Храним локально
    private final KafkaProducer<String, Object> commonProducer;
    private final IncomingMessagesPrinter incomingMessagesPrinter;
    private final String username;

    public ChatClient(String serverAddress, String username) {
        this.username = username;
        this.commonProducer = configureProducer(serverAddress);
        this.incomingMessagesPrinter
                = new IncomingMessagesPrinter(serverAddress, username, READ_TOPIC_NAME, System.out);
    }

    public void sendMessage(String recipient, String text) {
        var message = new SimpleMessage(this.username, text);
        ProducerRecord<String, Object> record = new ProducerRecord<>(WRITE_TOPIC_NAME, recipient, message);
        // Добавляем Callback
        commonProducer.send(record, (metadata, exception) -> {
            if (exception != null) {
                System.err.printf("[Ошибка]: Не удалось отправить сообщение для %s: %s%n",
                        recipient, exception.getMessage());
            }
        });
    }

    public void blockUser(String usernameToBlock) {
        if (usernameToBlock == null || usernameToBlock.isBlank()) {
            return;
        }
        if (blacklist.add(usernameToBlock)) {
            ProducerRecord<String, Object> record =
                    new ProducerRecord<>(BLACKLIST_TOPIC_NAME, this.username, blacklist);
            commonProducer.send(record);
            System.out.println("[Система]: Пользователь " + usernameToBlock + " добавлен в ваш бан-лист.");
        } else {
            System.out.println("[Система]: " + usernameToBlock + " уже заблокирован.");
        }
    }

    public void unblockUser(String usernameToUnblock) {
        if (usernameToUnblock == null || usernameToUnblock.isBlank()) {
            return;
        }
        if (blacklist.remove(usernameToUnblock.trim())) {
            ProducerRecord<String, Object> record = new ProducerRecord<>(BLACKLIST_TOPIC_NAME, this.username, blacklist);
            commonProducer.send(record);
            System.out.println("[Система]: Пользователь " + usernameToUnblock + " удален из вашего бан-листа.");
        } else {
            System.out.println("[Система]: " + usernameToUnblock + " не найден в списке заблокированных.");
        }
    }

    public void banWord(String badWord) {
        if (badWord == null || badWord.isBlank()) {
            return;
        }

        // Ключ: само слово (чтобы StreamProcessor мог быстро его найти).
        // Значение: просто заглушка "BANNED", так как нам важен только ключ.
        ProducerRecord<String, Object> record =
                new ProducerRecord<>(CENSORSHIP_TOPIC_NAME, badWord.toLowerCase().trim(), "BANNED");

        commonProducer.send(record);
        System.out.println("[Система]: Слово '" + badWord + "' отправлено в глобальный список цензуры.");
    }

    public void unbanWord(String word) {
        if (word == null || word.isBlank()) {
            return;
        }
        String wordKey = word.toLowerCase().trim();
        ProducerRecord<String, Object> record = new ProducerRecord<>(CENSORSHIP_TOPIC_NAME, wordKey, null); // tombstone
        commonProducer.send(record);
        System.out.println("[Система]: Слово '" + wordKey + "' удалено из списка цензуры.");
    }

    @Override
    public synchronized void close() {
        if (commonProducer != null) {
            commonProducer.flush();
            commonProducer.close();
        }
        if (incomingMessagesPrinter != null) {
            incomingMessagesPrinter.close();
        }
    }

    public void startReadingMessagesInBackground() {
        Thread readingThread = new Thread(incomingMessagesPrinter::awaitMessages);
        readingThread.setDaemon(true);
        readingThread.start();
    }

    private static KafkaProducer<String, Object> configureProducer(String serverAddress) {
        var properties = new Properties();
        properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, serverAddress);
        properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, CommonMessageSerializer.class.getName());
        properties.put(ProducerConfig.ACKS_CONFIG, "all");
        properties.put(ProducerConfig.RETRIES_CONFIG, 3);
        return new KafkaProducer<>(properties);
    }
}