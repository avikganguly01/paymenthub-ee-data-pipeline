package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Field;
import java.util.List;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.TopologyDescription;
import org.junit.jupiter.api.Test;
import org.mifos.phee.operator.config.properties.ImporterKafkaProperties;

/**
 * #28: the importer grouped records into session windows by key, but every key is unique (the exporter's
 * partition-position), so each window held one record and only added delay. The topology is now the topic straight into
 * the importer, one record at a time: no window, no state store, no repartition.
 */
class StreamsTopologyTest {

    @Test
    void theTopicGoesStraightToTheImporterWithNoWindowOrStore() throws Exception {
        StreamsBuilder builder = new StreamsBuilder();
        StreamsSetup setup = new StreamsSetup();
        set(setup, "importerKafkaProperties", new ImporterKafkaProperties("zeebe-export"));
        set(setup, "streamsBuilder", builder);

        setup.setup();

        TopologyDescription topology = builder.build().describe();
        assertEquals(1, topology.subtopologies().size());
        List<TopologyDescription.Node> nodes = List.copyOf(topology.subtopologies().iterator().next().nodes());
        assertEquals(2, nodes.size(), "a source and the importer: " + topology);
        assertTrue(nodes.stream().anyMatch(n -> n instanceof TopologyDescription.Source s && s.topicSet().contains("zeebe-export")));
        assertTrue(nodes.stream().filter(n -> n instanceof TopologyDescription.Processor)
                .allMatch(n -> ((TopologyDescription.Processor) n).stores().isEmpty()), "no state store: " + topology);
    }

    private static void set(Object target, String name, Object value) throws ReflectiveOperationException {
        Field field = StreamsSetup.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }
}
