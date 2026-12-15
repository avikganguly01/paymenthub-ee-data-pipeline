package org.mifos.phee.operator.config;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.beans.factory.config.YamlPropertiesFactoryBean;
import org.springframework.core.env.PropertiesPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;

/**
 * #29 / #50: the Streams application.id was injected as the literal "kafka.consumer-group", whatever was configured.
 * It is read from the setting now, and the shipped setting is that same name, so a running importer keeps its consumer
 * group (and its offsets) and re-imports nothing.
 */
class KafkaConsumerGroupTest {

    @Test
    void theApplicationIdIsReadFromTheSettingAndShipsAsTheNameEveryImporterAlreadyUses() throws NoSuchFieldException {
        String expression = KafkaConfiguration.class.getDeclaredField("consumerGroup").getAnnotation(Value.class).value();
        assertEquals("${kafka.consumer-group}", expression);

        YamlPropertiesFactoryBean yaml = new YamlPropertiesFactoryBean();
        yaml.setResources(new ClassPathResource("application.yml"));
        Properties shipped = yaml.getObject();
        StandardEnvironment environment = new StandardEnvironment();
        environment.getPropertySources().addFirst(new PropertiesPropertySource("application.yml", shipped));

        assertEquals("kafka.consumer-group", environment.resolveRequiredPlaceholders(expression));
    }
}
