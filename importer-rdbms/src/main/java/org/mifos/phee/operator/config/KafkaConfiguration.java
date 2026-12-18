package org.mifos.phee.operator.config;

import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.config.TopicConfig;
import org.mifos.phee.operator.config.properties.ImportFailureProperties;
import org.mifos.phee.operator.streams.failure.ImportStreamsExceptionHandler;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.kafka.annotation.KafkaStreamsDefaultConfiguration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaStreamsConfiguration;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.apache.kafka.streams.StreamsConfig.*;

@EnableKafka
@EnableKafkaStreams
@Configuration
public class KafkaConfiguration {

    private Logger logger = LoggerFactory.getLogger(this.getClass());

    @Value("${kafka.brokers}")
    private String kafkaBrokers;

    // The Kafka Streams application.id: it names the consumer group whose offsets say where the import has got to.
    // This read the literal "kafka.consumer-group" (no ${}), so every importer has run under that name; the shipped
    // value is that same name, so reading the setting moves nothing and nothing is re-imported (#29 / #50).
    // Changing it starts the import again from the topic's reset point.
    @Value("${kafka.consumer-group}")
    private String consumerGroup;


    @Bean
    KafkaListenerContainerFactory<ConcurrentMessageListenerContainer<String, String>> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, String> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3);  // TODO externalize
        factory.getContainerProperties().setPollTimeout(3000); // TODO externalize

        return factory;
    }

    @Bean
    public ConsumerFactory<String, String> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(consumerConfigs());
    }

    @Bean(name = KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME)
    KafkaStreamsConfiguration kStreamsConfig() {
        logger.info("kafka Brokers :{}",kafkaBrokers);
        logger.info("consumer group :{}",consumerGroup);
        Map<String, Object> props = new HashMap<>();
        props.put(APPLICATION_ID_CONFIG, consumerGroup);
        props.put(BOOTSTRAP_SERVERS_CONFIG, kafkaBrokers);
        props.put(DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(COMMIT_INTERVAL_MS_CONFIG, 1000);
        return new KafkaStreamsConfiguration(props);
    }

    /** PHEE-554: a record retried past the in-place limit replaces the stream thread instead of stopping the import. */
    @Bean
    StreamsBuilderFactoryBeanConfigurer importStreamsExceptionHandler() {
        return factoryBean -> factoryBean.setStreamsUncaughtExceptionHandler(new ImportStreamsExceptionHandler());
    }

    @Bean
    KafkaAdmin kafkaAdmin() {
        return new KafkaAdmin(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBrokers));
    }

    /**
     * The retry and dead-letter topics, created at startup if they don't exist (PHEE-554): Kafka Streams stops on a
     * source topic that's missing. One partition each, like zeebe-export, and an explicit retention, so dead letters
     * aren't lost after the broker's 7-day default. An existing topic is left as it is.
     */
    @Bean
    KafkaAdmin.NewTopics importerFailureTopics(ImportFailureProperties failure) {
        return new KafkaAdmin.NewTopics(failureTopic(failure.retryTopic(), failure), failureTopic(failure.deadLetterTopic(), failure));
    }

    static NewTopic failureTopic(String name, ImportFailureProperties failure) {
        return TopicBuilder.name(name).partitions(1).replicas(failure.topicReplicas())
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(failure.topicRetention().toMillis())).build();
    }

    public Map<String, Object> consumerConfigs() {
        String hostname = buildKafkaClientId(logger);
        logger.info("configuring Kafka consumer {} for bootstrap servers {}", hostname, kafkaBrokers);

        Map<String, Object> properties = new HashMap<>();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaBrokers);
        properties.put(ConsumerConfig.CLIENT_ID_CONFIG, hostname);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, hostname);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        // These should be added when kafka auth is enabled
//        properties.put("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required username=\"admin\" password=\"admin\"");
//        properties.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
//        properties.put("security.protocol", "SASL_PLAINTEXT");

        return properties;
    }

    public static String buildKafkaClientId(Logger logger) {
        String clientId;
        try {
            clientId = InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            logger.error("failed to resolve local hostname, picking random clientId");
            clientId = UUID.randomUUID().toString();
        }
        logger.info("using Kafka client id {}", clientId);
        return clientId;
    }
}
