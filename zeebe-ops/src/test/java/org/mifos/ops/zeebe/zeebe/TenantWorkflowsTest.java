package org.mifos.ops.zeebe.zeebe;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TenantWorkflowsTest {

    private static final byte[] WORKFLOW = """
            <?xml version="1.0" encoding="UTF-8"?>
            <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="d" targetNamespace="http://bpmn.io/schema/bpmn">
              <bpmn:process id="old-DFSPID" name="old" isExecutable="true">
                <bpmn:serviceTask id="task">
                  <bpmn:extensionElements><zeebe:taskDefinition type="transfer-DFSPID"/></bpmn:extensionElements>
                </bpmn:serviceTask>
              </bpmn:process>
            </bpmn:definitions>
            """.getBytes(UTF_8);

    @ParameterizedTest
    @ValueSource(strings = { "bulk_processor-DFSPID.bpmn", "bulk-processor-DFSPID.bpmn" })
    void aDfspidFileBecomesOnePerTenant(String fileName) {
        Map<String, byte[]> files = TenantWorkflows.forTenants(fileName, WORKFLOW, List.of("greenbank", "redbank"));

        assertThat(files.keySet()).containsExactly("upload/bulk_processor-greenbank.bpmn", "upload/bulk_processor-redbank.bpmn");
        assertThat(new String(files.get("upload/bulk_processor-redbank.bpmn"), UTF_8))
                .contains("id=\"bulk_processor-redbank\"", "name=\"bulk_processor-redbank\"", "type=\"transfer-redbank\"")
                .doesNotContain("DFSPID", "greenbank");
    }

    @Test
    void aNameWithoutDfspidGivesBackTheSameBytes() {
        byte[] bytes = "not even XML, DFSPID\r\n".getBytes(UTF_8);

        Map<String, byte[]> files = TenantWorkflows.forTenants("payment.bpmn", bytes, List.of("greenbank", "redbank"));

        assertThat(files).containsOnlyKeys("upload/payment.bpmn");
        assertThat(files.get("upload/payment.bpmn")).isEqualTo(bytes);
    }
}
