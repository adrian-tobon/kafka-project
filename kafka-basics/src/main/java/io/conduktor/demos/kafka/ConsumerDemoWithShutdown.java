package io.conduktor.demos.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;

public class ConsumerDemoWithShutdown {

    private static final Logger LOG = LoggerFactory.getLogger(ConsumerDemoWithShutdown.class.getSimpleName());

    public static void main(String[] args) {
        LOG.info("i am kafka Consumer");

        String groupId = "java_consumer_group";
        String topic = "java_topic_1";

        //producer properties
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "127.0.0.1:9092");

        /*props.setProperty("security.protocol", "SASL_SSL");
        props.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"tech-support\" password=\"5Hv6Iv4Q4MIXlIdjI3zrt5tYLFSziTcZ\";");
        props.setProperty("sasl.mechanism", "PLAIN");*/

        //deserializador para el consumidor, convierte bytes a los diferentes objetos (string, avro, etc)
        props.setProperty("key.deserializer", StringDeserializer.class.getName());
        props.setProperty("value.deserializer", StringDeserializer.class.getName());

        //consumer group
        props.setProperty("group.id", groupId);

        props.setProperty("auto.offset.reset", "earliest");

        //create a consumer
        KafkaConsumer<String, String> consumer = new KafkaConsumer<String, String>(props);

        //get a reference to the main thread
        final Thread mainThread = Thread.currentThread();

        //add the shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread() {
            public void run() {
                LOG.info("Shutting down consumer thread, lets exit by calling consumer.wakeup()...");
                consumer.wakeup();

                //join the main thread to allow the execution of the code in the main thread
                try {
                    mainThread.join();
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        });

        try {
            //subscribe to a topic
            consumer.subscribe(Arrays.asList(topic));

            //poll for data
            while (true) {
                //LOG.info("polling records");
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {
                    LOG.info("Key: " + record.value() + " Value: " + record.value());
                    LOG.info("Partition: " + record.partition() + " Offset: " + record.offset());

                }

            }
        }catch (WakeupException e) {
            LOG.info("Consumer is starting to shutdown");
        } catch (Exception e) {
            LOG.error("Consumer exception", e);
        }finally {
            consumer.close();
            LOG.info("Shutting down consumer thread");
        }
    }
}
