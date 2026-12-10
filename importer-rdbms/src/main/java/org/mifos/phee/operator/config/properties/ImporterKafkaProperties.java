package org.mifos.phee.operator.config.properties;

import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Which topic the importer reads.
 *
 * <p>
 * {@code importer.kafka.aggreation-window-seconds} (typo included) set the width of a session window the importer no
 * longer uses (#28): a deployment that still sets it is not refused, the value is just not read.
 * </p>
 */
@Validated
@ConfigurationProperties(prefix = "importer.kafka")
public record ImporterKafkaProperties(@NotNull String topic) {}
