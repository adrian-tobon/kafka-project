package io.conduktor.demos.kafka;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.Random;

public class ProducerDemoWithKeys {

    private static final Logger LOG = LoggerFactory.getLogger(ProducerDemoWithKeys.class.getSimpleName());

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
               String topic = "java_topic_1";
               String key = "id_" + j;
               String value = "hello world " + i;
                ProducerRecord<String, String> producerRecord = new ProducerRecord<>(topic,key,value);

                producer.send(producerRecord, new  Callback() {
                    @Override
                    public void onCompletion(RecordMetadata metadata, Exception exception) {
                        //se ejecuta cuando cuando un mensaje es enviado o ocurre un excepcion
                        if (exception != null) {
                            LOG.error("onCompletion exception", exception);
                        }else{
                            LOG.info("Receive new metadata \n" +
                                    "Key: " + key + "\n" +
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
