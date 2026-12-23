package org.mifos.ops.zeebe;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;

@SpringBootTest
class PhEeZeebeOpsApplicationTests {

    @Test
    void contextLoads() {
    }

    /** The deployment expects the operations API on 5000 and the probes on 8080. */
    @Test
    void theShippedPortsAreTheOnesTheDeploymentExpects(@Autowired Environment environment) {
        assertThat(environment.getProperty("server.port")).isEqualTo("5000");
        assertThat(environment.getProperty("management.server.port")).isEqualTo("8080");
    }

}
