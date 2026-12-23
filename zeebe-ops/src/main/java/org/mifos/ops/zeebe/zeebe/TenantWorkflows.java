package org.mifos.ops.zeebe.zeebe;

import static java.nio.charset.StandardCharsets.UTF_8;

import io.camunda.zeebe.model.bpmn.Bpmn;
import io.camunda.zeebe.model.bpmn.BpmnModelInstance;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.camunda.bpm.model.xml.instance.DomElement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Turns one DFSPID workflow file into one for each tenant. */
public final class TenantWorkflows {

    private static final Logger log = LoggerFactory.getLogger(TenantWorkflows.class);

    private TenantWorkflows() {}

    /** Resource name to content, in tenant order. A file without DFSPID in its name is returned as it is. */
    public static Map<String, byte[]> forTenants(String fileName, byte[] bpmn, List<String> tenants) {
        if (!fileName.contains("DFSPID")) {
            return Map.of("upload/" + fileName, bpmn);
        }

        BpmnModelInstance instance = Bpmn.readModelFromStream(new ByteArrayInputStream(bpmn));
        String baseId = fileName.substring(0, fileName.indexOf("DFSPID") - 1).replace("-", "_");
        Map<String, byte[]> files = new LinkedHashMap<>();

        for (String tenant : tenants) {
            String tenantSpecificId = String.format("%s-%s", baseId, tenant);
            log.info("Creating tenant specific: {}", tenantSpecificId);
            BpmnModelInstance tenantSpecificInstance = instance.clone();
            DomElement processElement = tenantSpecificInstance.getDocument().getRootElement().getChildElements().get(0);
            processElement.setAttribute("id", tenantSpecificId);
            processElement.setAttribute("name", tenantSpecificId);
            ByteArrayOutputStream written = new ByteArrayOutputStream();
            Bpmn.writeModelToStream(written, tenantSpecificInstance);
            Bpmn.validateModel(tenantSpecificInstance);
            files.put(String.format("upload/%s.bpmn", tenantSpecificId), written.toString(UTF_8).replace("DFSPID", tenant).getBytes(UTF_8));
        }
        return files;
    }
}
