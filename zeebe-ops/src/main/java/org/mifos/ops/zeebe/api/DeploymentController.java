package org.mifos.ops.zeebe.api;

import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.response.DeploymentEvent;
import java.io.IOException;
import java.util.List;
import org.mifos.ops.zeebe.zeebe.TenantWorkflows;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;
import org.springframework.web.multipart.MultipartHttpServletRequest;

/** Uploads BPMN files to Zeebe. */
@RestController
public class DeploymentController {

    private static final Logger log = LoggerFactory.getLogger(DeploymentController.class);

    private final ZeebeClient zeebeClient;
    private final List<String> tenants;

    public DeploymentController(ZeebeClient zeebeClient, @Value("#{'${tenants}'.split(',')}") List<String> tenants) {
        this.zeebeClient = zeebeClient;
        this.tenants = tenants;
    }

    @PostMapping("/zeebe/upload")
    public ResponseEntity<String> upload(MultipartHttpServletRequest request) throws IOException {
        // the first file of the request, whatever its field is called
        MultipartFile file = request.getFileMap().values().iterator().next();
        // the name comes from the caller: keep only what follows the last slash or backslash
        String fileName = file.getOriginalFilename().replaceAll(".*[/\\\\]", "");
        log.info("Uploading {} to zeebe", fileName);

        StringBuilder response = new StringBuilder("Deployment created with keys: ");
        TenantWorkflows.forTenants(fileName, file.getBytes(), tenants).forEach((name, bpmn) -> {
            // one command for each file: a command keeps the resources added to it
            DeploymentEvent deployment = zeebeClient.newDeployCommand().addResourceBytes(bpmn, name).send().join();
            response.append(String.format("\n{%s : %s}", name, deployment.getKey()));
        });
        log.info("{}", response);
        return ResponseEntity.status(HttpStatus.OK).contentType(MediaType.TEXT_PLAIN).body(response.toString());
    }
}
