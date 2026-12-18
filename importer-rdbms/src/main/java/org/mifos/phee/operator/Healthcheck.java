package org.mifos.phee.operator;

import com.sun.net.httpserver.HttpServer;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.streams.KafkaStreams;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.function.Supplier;
import org.mifos.phee.operator.config.properties.ImportFailureProperties;
import org.mifos.phee.operator.streams.failure.ImportRetryState;

/**
 * The endpoint the deployment's liveness and readiness probes call (port 5000, "/"). It answers 200
 * only while Kafka Streams is RUNNING or REBALANCING, and 503 otherwise, so a pod whose stream has
 * died is restarted instead of looking healthy.
 */
@Service
public class Healthcheck {
    private Logger logger = LoggerFactory.getLogger(this.getClass());

    private final int port;
    private final Supplier<KafkaStreams.State> streamsState;
    // PHEE-554: how long the importer has been retrying a record, and how long it may before it reports not ready
    private final Supplier<Duration> retryingFor;
    private final Duration unreadyAfter;
    private HttpServer server;

    @Autowired
    public Healthcheck(StreamsBuilderFactoryBean streamsBuilderFactoryBean, ImportRetryState importRetryState,
            ImportFailureProperties importFailureProperties) {
        this(5000, () -> {
            KafkaStreams kafkaStreams = streamsBuilderFactoryBean.getKafkaStreams();
            return kafkaStreams == null ? null : kafkaStreams.state();
        }, importRetryState::retryingFor, importFailureProperties.unreadyAfter());
    }

    Healthcheck(int port, Supplier<KafkaStreams.State> streamsState) {
        this(port, streamsState, () -> Duration.ZERO, Duration.ofMinutes(2));
    }

    Healthcheck(int port, Supplier<KafkaStreams.State> streamsState, Supplier<Duration> retryingFor, Duration unreadyAfter) {
        this.port = port;
        this.streamsState = streamsState;
        this.retryingFor = retryingFor;
        this.unreadyAfter = unreadyAfter;
    }

    /**
     * Ready: alive, and not stuck retrying a record for longer than {@code importer.failure.unready-after}, which
     * means a database is down and every tenant's import is waiting (PHEE-554). The liveness probe mustn't use this:
     * a restart doesn't bring a database back.
     */
    static boolean isReady(KafkaStreams.State state, Duration retryingFor, Duration unreadyAfter) {
        return isHealthy(state) && retryingFor.compareTo(unreadyAfter) <= 0;
    }

    static boolean isHealthy(KafkaStreams.State state) {
        return state == KafkaStreams.State.RUNNING || state == KafkaStreams.State.REBALANCING;
    }

    @PostConstruct
    public void start() throws IOException {
        logger.info("starting healthcheck service on port {}", port);
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/", exchange -> {
            // The context registered on "/" also matches every other path, so check the
            // path here. Javalin, which this replaced, only answered on "/" and gave 404
            // for anything else.
            int status = 404;
            if ("/".equals(exchange.getRequestURI().getPath())) {
                KafkaStreams.State state = streamsState.get();
                status = isHealthy(state) ? 200 : 503;
                if (status != 200) {
                    logger.warn("healthcheck failing, Kafka Streams state is {}", state);
                }
            }
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        server.createContext("/ready", exchange -> {
            int status = 404;
            if ("/ready".equals(exchange.getRequestURI().getPath())) {
                Duration retrying = retryingFor.get();
                status = isReady(streamsState.get(), retrying, unreadyAfter) ? 200 : 503;
                if (status != 200) {
                    logger.warn("readiness failing, Kafka Streams state is {}, retrying a record for {}", streamsState.get(), retrying);
                }
            }
            exchange.sendResponseHeaders(status, -1);
            exchange.close();
        });
        server.start();
    }

    // The server's thread would otherwise keep the JVM alive after the application context has
    // failed or closed, answering probes for an importer that no longer runs.
    @PreDestroy
    public void stop() {
        if (server != null) {
            server.stop(0);
        }
    }

    int boundPort() {
        return server.getAddress().getPort();
    }
}
