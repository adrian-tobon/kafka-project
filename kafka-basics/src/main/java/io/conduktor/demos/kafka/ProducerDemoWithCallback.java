package io.conduktor.demos.kafka;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.Random;

public class ProducerDemoWithCallback {

    private static final Logger LOG = LoggerFactory.getLogger(ProducerDemoWithCallback.class.getSimpleName());

    public static void main(String[] args) {
        LOG.info("i am kafka producer");

        //producer properties
        Properties props = new Properties();
        props.setProperty("bootstrap.servers", "127.0.0.1:9092");

        /*props.setProperty("security.protocol", "SASL_SSL");
        props.setProperty("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"tech-support\" password=\"5Hv6Iv4Q4MIXlIdjI3zrt5tYLFSziTcZ\";");
        props.setProperty("sasl.mechanism", "PLAIN");*/

        props.setProperty("key.serializer", StringSerializer.class.getName());
        props.setProperty("value.serializer", StringSerializer.class.getName());

        //props.setProperty("batch", "400");

        //props.setProperty("partitioner.class", RoundRobinPartitioner.class.getName());

        //create producer
        KafkaProducer<String, String> producer = new KafkaProducer<String, String>(props);

        for(int j=0;j<10;j++){
            //send data
            for (int i=0; i<30; i++) {

                //producer record
                Random random = new Random();
                ProducerRecord<String, String> producerRecord = new ProducerRecord<>("java_topic_1",  String.valueOf(random.nextInt()));

                producer.send(producerRecord, new  Callback() {
                    @Override
                    public void onCompletion(RecordMetadata metadata, Exception exception) {
                        //se ejecuta cuando cuando un mensaje es enviado o ocurre un excepcion
                        if (exception != null) {
                            LOG.error("onCompletion exception", exception);
                        }else{
                            LOG.info("Receive new metadata \n" +
                                    "Topic: " + metadata.topic() + "\n" +
                                    "Partition: " + metadata.partition() + "\n" +
                                    "Offset: " + metadata.offset() + "\n" +
                                    "Timestamp: " + metadata.timestamp());
                        }
                    }
                });

            }

            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }


        }


        //flush (envia todos los datos y se bloquea hasta que finaliza - syncrono) and close conection
        producer.flush();
        producer.close();
    }
}
