package org.example;

import org.example.client.ChatClient;

import java.util.Scanner;

public class Main {
    public static void main(String[] args) {
        String serverAddress = System.getenv("CHAT_CLIENT_SERVER_ADDRESS");
        String username = System.getenv("CHAT_CLIENT_USER_NAME");

        System.out.printf("Клиент чата с именем '%s' будет подключен к '%s'", username, serverAddress);

        try (final var client = new ChatClient(serverAddress, username);
             Scanner scanner = new Scanner(System.in)) {
            System.out.printf("Подключение установлено. Имя пользователя: '%s'\n", username);
            client.startReadingMessagesInBackground();
            System.out.println("Вводите сообщения. Формат: <получатель> <сообщение>. Введите exit для завершения.");
            String inputLine;
            while (scanner.hasNextLine()) {
                inputLine = scanner.nextLine();
                String[] parts = inputLine.split("\\s+", 2); // Разбить на 2 части: команда и всё остальное
                String command = parts[0].toLowerCase();
                if ("block".equals(command)) {
                    if (parts.length < 2) {
                        System.out.println("Использование: block <username>");
                    } else {
                        String targetUserToBlock = parts[1];
                        client.blockUser(targetUserToBlock);
                    }
                } else if ("unblock".equals(command)) {
                    if (parts.length < 2) {
                        System.out.println("Использование: unblock <username>");
                    } else {
                        String targetUserToUnlock = parts[1];
                        client.unblockUser(targetUserToUnlock);
                    }
                } else if ("unbanword".equals(command)) {
                    if (parts.length < 2) {
                        System.out.println("Использование: unbanword <слово>");
                    } else {
                        String word = parts[1].toLowerCase().trim();
                        client.unbanWord(word);
                    }
                } else if ("banword".equals(command)) {
                    if (parts.length < 2) {
                        System.out.println("Использование: banword <слово>");
                    } else {
                        String badWord = parts[1].toLowerCase().trim();
                        client.banWord(badWord);
                    }
                } else if ("exit".equals(command)) {
                    break;
                } else {
                    if (parts.length < 2) {
                        System.out.println("Ошибка! Формат: <получатель> <сообщение>");
                    } else {
                        String recipient = parts[0]; // Первое слово — ключ (получатель)
                        String text = parts[1];      // Остальное — само сообщение
                        client.sendMessage(recipient, text);
                        System.out.println("Отправлено для " + recipient + ": " + text);
                    }
                }
            }
        }
    }
}