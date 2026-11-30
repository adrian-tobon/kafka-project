package io.conduktor.demos.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;

public class ProducerDemo {

    private static final Logger LOG = LoggerFactory.getLogger(ProducerDemo.class.getSimpleName());

    public static void main(String[] args) {
        LOG.info("i am kafka producer");

        //producer properties
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "127.0.0.1:9092");

        /*props.setProperty("security.protocol", "SASL_SSL");
        props.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"tech-support\" password=\"5Hv6Iv4Q4MIXlIdjI3zrt5tYLFSziTcZ\";");
        props.setProperty("sasl.mechanism", "PLAIN");*/

        //serializador para el productor, convierte los diferentes objetos (string, avro, etc) a bytes
        props.setProperty("key.serializer", StringSerializer.class.getName());
        props.setProperty("value.serializer", StringSerializer.class.getName());

        //create producer
        KafkaProducer<String, String> producer = new KafkaProducer<String, String>(props);

        //producer record
        ProducerRecord<String, String> producerRecord = new ProducerRecord<>("java_topic_1", "hola");

        //send data
        producer.send(producerRecord);

        //flush (envia todos los datos y se bloquea hasta que finaliza - syncrono) and close conection
        producer.flush();
        producer.close();
    }
}
