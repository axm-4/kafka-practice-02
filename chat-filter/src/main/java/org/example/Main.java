package org.example;

public class Main {

    public static void main(String[] args) {
        final String serverAddress = System.getenv("CHAT_FILTER_SERVER_ADDRESS");
        final String stateDirPath = System.getenv("CHAT_FILTER_STATE_DIR_PATH");
        try (final var filter = new ChatFilter(serverAddress, stateDirPath)) {
            filter.startFiltering();
            System.out.println("Фильтр запущен и ожидает сообщений...");
            filter.join(); // Блокируем поток, чтобы контейнер не умер
        }
    }
}