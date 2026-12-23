package org.mifos.ops.zeebe.api;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.mifos.ops.zeebe.api.ProcessController.json;
import static org.mifos.ops.zeebe.zeebe.ZeebeMessages.OPERATOR_MANUAL_RECOVERY;

import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.response.ProcessInstanceEvent;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.Map;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.json.JSONArray;
import org.json.JSONException;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Starts, cancels and resolves workflows. Bodies are read as they arrive, whatever their Content-Type says, because plain
 * {@code curl -d} calls them form data.
 */
@RestController
public class WorkflowController {

    private static final Logger log = LoggerFactory.getLogger(WorkflowController.class);

    private final ZeebeClient zeebeClient;
    private final RestHighLevelClient esClient;

    public WorkflowController(ZeebeClient zeebeClient, RestHighLevelClient esClient) {
        this.zeebeClient = zeebeClient;
        this.esClient = esClient;
    }

    /** Starts the latest version of a process. The body, a JSON object, becomes its variables. */
    @PostMapping("/channel/workflow/{bpmnProcessId}")
    public ResponseEntity<String> start(@PathVariable String bpmnProcessId, InputStream body) throws IOException {
        log.info("Starting new workflow {}", bpmnProcessId);
        Map<String, Object> variables = new JSONObject(text(body)).toMap();

        ProcessInstanceEvent job = zeebeClient.newCreateInstanceCommand()
                .bpmnProcessId(bpmnProcessId)
                .latestVersion()
                .variables(variables)
                .send()
                .join();
        JSONObject response = new JSONObject();
        response.put("bpmnProcessId", job.getBpmnProcessId());
        response.put("processInstanceKey", job.getProcessInstanceKey());
        response.put("processDefinitionKey", job.getProcessDefinitionKey());
        return json(response);
    }

    /** Body: {@code {"processId": [123, 456]}}. */
    @PutMapping("/channel/workflow")
    public ResponseEntity<String> cancelMany(InputStream body) throws IOException {
        log.info("bulk cancellation by process id");
        return json(cancel(new JSONObject(text(body)).getJSONArray("processId")));
    }

    /** Body: {@code {"state": "Activity_1m5hpl9", "retries": 12}}. */
    @PostMapping("/channel/workflow/cancel")
    public ResponseEntity<String> cancelByState(InputStream body) throws IOException {
        log.info("Canceling the workflow");
        JSONObject requestBody = new JSONObject(text(body));
        String state = requestBody.getString("state");
        Long retryCount = requestBody.getLong("retries");

        TermsAggregationBuilder nameAgg = AggregationBuilders.terms("1")
                .field("value.processInstanceKey")
                .size(10);

        // Known fault, kept: the second query() replaces the first, so the state is not searched for.
        SearchSourceBuilder builder = new SearchSourceBuilder().aggregation(nameAgg)
                .query(QueryBuilders.matchQuery("value.elementId", state))
                .query(QueryBuilders.rangeQuery("value.retries").gte(retryCount));

        return json(cancel(keys(builder)));
    }

    /** Body: {@code {"key": "initiatorFspId", "value": "\"greenbank\""}}, a variable's name and value. */
    @PostMapping("/channel/workflow/cancelbyvalue")
    public ResponseEntity<String> cancelByValue(InputStream body) throws IOException {
        log.info("Cancelling the process by matching variable name and value");
        JSONObject object = new JSONObject(text(body));
        String key = object.getString("key");
        Object value = object.get("value");

        TermsAggregationBuilder definitionNameAggregation = AggregationBuilders.terms("1")
                .field("value.processDefinitionKey")
                .size(5);

        BoolQueryBuilder query = QueryBuilders.boolQuery()
                .filter(QueryBuilders.matchPhraseQuery("value.name", key))
                .filter(QueryBuilders.matchPhraseQuery("value.value", value));

        SearchSourceBuilder builder = new SearchSourceBuilder().aggregation(definitionNameAggregation)
                .query(query);

        // Known fault, kept: these are process definition keys, cancelled as if they were instance keys.
        return json(cancel(keys(builder)));
    }

    @PostMapping("/channel/workflow/{workflowInstanceKey}/cancel")
    public ResponseEntity<Void> cancelOne(@PathVariable String workflowInstanceKey) {
        log.info("operator workflow cancel {}", workflowInstanceKey);
        zeebeClient.newCancelInstanceCommand(Long.parseLong(workflowInstanceKey)).send().join();
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/channel/transaction/{transactionId}/resolve")
    public ResponseEntity<Void> resolveTransaction(@PathVariable String transactionId, InputStream body) throws IOException {
        log.info("operator transaction resolve");
        Map<String, Object> variables = new JSONObject(text(body)).toMap();

        zeebeClient.newPublishMessageCommand()
                .messageName(OPERATOR_MANUAL_RECOVERY)
                .correlationKey(transactionId)
                .timeToLive(Duration.ofMillis(30000))
                .variables(variables)
                .send()
                .join();
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/channel/job/resolve")
    public ResponseEntity<Void> resolveJob(InputStream body) throws IOException {
        log.info("operator job resolve");
        JSONObject request = new JSONObject(text(body));
        JSONObject incident = request.getJSONObject("incident");
        Map<String, Object> variables = request.getJSONObject("variables").toMap();

        zeebeClient.newSetVariablesCommand(incident.getLong("elementInstanceKey"))
                .variables(variables)
                .send()
                .join();

        zeebeClient.newUpdateRetriesCommand(incident.getLong("jobKey"))
                .retries(incident.getInt("newRetries"))
                .send()
                .join();

        zeebeClient.newResolveIncidentCommand(incident.getLong("key"))
                .send()
                .join();
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/channel/workflow/resolve")
    public ResponseEntity<Void> resolveWorkflow(InputStream body) throws IOException {
        log.info("operator workflow resolve");
        JSONObject request = new JSONObject(text(body));
        JSONObject incident = request.getJSONObject("incident");
        Map<String, Object> variables = request.getJSONObject("variables").toMap();

        zeebeClient.newSetVariablesCommand(incident.getLong("elementInstanceKey"))
                .variables(variables)
                .send()
                .join();

        zeebeClient.newResolveIncidentCommand(incident.getLong("key"))
                .send()
                .join();
        return ResponseEntity.noContent().build();
    }

    /** The keys in the buckets of the aggregation named "1". */
    private JSONArray keys(SearchSourceBuilder builder) throws IOException {
        SearchResponse response = esClient.search(new SearchRequest().indices("zeebe-*").source(builder), RequestOptions.DEFAULT);
        JSONArray buckets = new JSONObject(response.toString()).getJSONObject("aggregations").getJSONObject("lterms#1")
                .getJSONArray("buckets");
        JSONArray keys = new JSONArray();
        buckets.forEach(elm -> keys.put(((JSONObject) elm).getLong("key")));
        return keys;
    }

    private JSONObject cancel(JSONArray processIds) {
        JSONArray success = new JSONArray();
        JSONArray failed = new JSONArray();

        processIds.forEach(elm -> {
            long processId = Long.parseLong(elm.toString());
            try {
                zeebeClient.newCancelInstanceCommand(processId).send().join();
                success.put(processId);
            } catch (Exception e) {
                failed.put(processId);
                log.error("Cancellation of process id {} failed\n{}", processId, e.getMessage());
            }
        });

        JSONObject response = new JSONObject();
        response.put("success", success);
        response.put("failed", failed);
        response.put("cancellationSuccessful", success.length());
        response.put("cancellationFailed", failed.length());
        return response;
    }

    private static String text(InputStream body) throws IOException {
        return new String(body.readAllBytes(), UTF_8);
    }

    /** org.json and parseLong repeat the caller's values in their messages, so only the type is logged. */
    @ExceptionHandler({ JSONException.class, NumberFormatException.class })
    void refuse(Exception e, HttpServletRequest request, HttpServletResponse response) throws IOException {
        log.error("{} {} refused: {}", request.getMethod(), request.getRequestURI(), e.getClass().getSimpleName());
        response.sendError(HttpStatus.INTERNAL_SERVER_ERROR.value());
    }
}
