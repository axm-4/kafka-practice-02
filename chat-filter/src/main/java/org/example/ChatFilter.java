package org.example;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.FixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.example.common.CommonMessageSerializer;
import org.example.common.SimpleMessage;
import org.example.common.SimpleMessageDeserializer;
import org.example.common.StringSetDeserializer;

import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.regex.Pattern;

public class ChatFilter implements AutoCloseable {
    private static final String RAW_MESSAGES_TOPIC_NAME = "messages";
    private static final String FILTERED_MESSAGES_TOPIC_NAME = "filtered_messages";
    private static final String BLACKLIST_TOPIC_NAME = "blocked_users";
    private static final String CENSORSHIP_TOPIC_NAME = "censorship_words";
    private static final String CENSORSHIP_STORE_NAME = "censorship_words-store";
    private static final String BLACKLIST_STORE_NAME = "blocked_users-store";

    private final String serverAddress;
    private final String stateDirPath;
    private KafkaStreams streams;

    public ChatFilter(String serverAddress, String stateDirPath) {
        this.serverAddress = serverAddress;
        this.stateDirPath = stateDirPath;
    }

    public synchronized void startFiltering() {
        initStreams();
        streams.start();
    }

    private synchronized void initStreams() {
        if (streams == null) {
            StreamsBuilder builder = new StreamsBuilder();
            Serde<SimpleMessage> messageSerde
                    = Serdes.serdeFrom(new CommonMessageSerializer<>(), new SimpleMessageDeserializer());
            Serde<Set<String>> setSerde
                    = Serdes.serdeFrom(new CommonMessageSerializer<>(), new StringSetDeserializer());

            // 2. KTable для блокировок (Ключ: получатель, Значение: набор заблокированных username)
            KTable<String, Set<String>> blocklistTable = builder.table(
                    BLACKLIST_TOPIC_NAME,
                    Consumed.with(Serdes.String(), setSerde),
                    Materialized.as(BLACKLIST_STORE_NAME)
            );

            // 3. GlobalKTable для цензуры (чтобы была доступна всем)
            builder.globalTable(
                    CENSORSHIP_TOPIC_NAME,
                    Consumed.with(Serdes.String(), Serdes.String()),
                    Materialized.as(CENSORSHIP_STORE_NAME)
            );

            // 4. Основной поток обработки
            builder.stream(RAW_MESSAGES_TOPIC_NAME, Consumed.with(Serdes.String(), messageSerde))
                    .peek((k, v) -> System.out.println("ПОЛУЧЕНО ИЗ messages: key=" + k + " val=" + v)) // для отладкии
                    // --- ПОДЗАДАЧА 1: Блокировка ---
                    .leftJoin(blocklistTable, (msg, blacklist) -> {
                        if (blacklist != null && blacklist.contains(msg.getSender())) {
                            return null; // Удаляем сообщение от забаненного
                        }
                        return msg;
                    })
                    .filter((key, msg) -> msg != null)
                    // --- ПОДЗАДАЧА 2: Цензура ---
                    // Здесь мы проходим по сообщению и маскируем слова
                    .processValues(CensorshipWordProcessor::new)
                    .to(FILTERED_MESSAGES_TOPIC_NAME, Produced.with(Serdes.String(), messageSerde));
            this.streams = new KafkaStreams(builder.build(), getConfigProps());
        }
    }

    private Properties getConfigProps() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "chat-filter-service");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, this.serverAddress);
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDirPath);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        return props;
    }

    @Override
    public void close() {
        if (streams != null) {
            streams.close();
        }
    }

    public void join() {
        if (streams != null) {
            final CountDownLatch latch = new CountDownLatch(1);
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                this.close();
                latch.countDown();
            }));
            try {
                latch.await();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static class CensorshipWordProcessor implements FixedKeyProcessor<String, SimpleMessage, SimpleMessage> {
        private FixedKeyProcessorContext<String, SimpleMessage> context;
        private ReadOnlyKeyValueStore<String, String> wordStore;

        @Override
        public void init(FixedKeyProcessorContext<String, SimpleMessage> context) {
            this.context = context; // Сохраняем контекст для forward
            this.wordStore = context.getStateStore(CENSORSHIP_STORE_NAME);
        }

        @Override
        public void process(FixedKeyRecord<String, SimpleMessage> record) {
            SimpleMessage msg = record.value();
            String text = msg.getText();
            String updatedText = text;
            try (KeyValueIterator<String, String> it = wordStore.all()) {
                while (it.hasNext()) {
                    String badWord = it.next().key;
                    String escapedBadWord = Pattern.quote(badWord); // Экранируем спецсимволы, чтобы "." или "*" не сломали регулярку
                    updatedText = text.replaceAll("(?i)" + escapedBadWord, "***");
                }
            }
            SimpleMessage updatedMessage = new SimpleMessage(msg.getSender(), updatedText);
            context.forward(record.withValue(updatedMessage));
        }
    }
}
