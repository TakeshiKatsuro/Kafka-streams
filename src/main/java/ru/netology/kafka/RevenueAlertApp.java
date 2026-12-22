package ru.netology.kafka;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import ksql.Product;
import ksql.Purchase;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.Joined;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Suppressed;

import java.time.Duration;
import java.util.Map;
import java.util.Properties;


public class RevenueAlertApp {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "revenue-alert-app-v2");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, SpecificAvroSerde.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        Map<String, String> serdeConfig = Map.of(
                AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, "http://localhost:8081",
                "specific.avro.reader", "true"
        );

        SpecificAvroSerde<Purchase> purchaseSerde = new SpecificAvroSerde<>();
        purchaseSerde.configure(serdeConfig, false);

        SpecificAvroSerde<Product> productSerde = new SpecificAvroSerde<>();
        productSerde.configure(serdeConfig, false);

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, Purchase> purchases = builder.stream("purchases", Consumed.with(Serdes.String(), purchaseSerde));
        KTable<String, Product> products = builder.table("products", Consumed.with(Serdes.String(), productSerde));

        KStream<String, Purchase> purchasesByProduct = purchases
                .selectKey((key, purchase) -> String.valueOf(purchase.getProductid()));

        KStream<String, Double> revenuePerPurchase = purchasesByProduct.join(
                products,
                (purchase, product) -> (double) purchase.getQuantity() * product.getPrice(),
                Joined.with(Serdes.String(), purchaseSerde, productSerde)
        );

        TimeWindows hopping = TimeWindows
                .ofSizeAndGrace(Duration.ofMinutes(1), Duration.ofSeconds(5))
                .advanceBy(Duration.ofSeconds(10)); // окно шириной 1 мин, шаг 10 сек

        KStream<Windowed<String>, Double> windowedRevenue = revenuePerPurchase
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Double()))
                .windowedBy(hopping)
                .reduce(Double::sum, Materialized.with(Serdes.String(), Serdes.Double()))
                .suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
                .toStream();

        windowedRevenue
                .filter((k, sum) -> sum > 3000.0)
                .map((k, sum) -> KeyValue.pair(k.key(),
                        String.format("АЛЕРТ: product=%s sum=%.2f за последнюю минуту", k.key(), sum)))
                .peek((k, msg) -> System.out.println(">>> " + msg))
                .to("product-alerts", Produced.with(Serdes.String(), Serdes.String()));


        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));

        System.out.println("Приложение запущено. Ожидание даннных из топиков...");
        streams.start();

        // Блокируем основной поток, чтобы приложение не завершилось
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
    }
}