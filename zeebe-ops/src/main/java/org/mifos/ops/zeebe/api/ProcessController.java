package org.mifos.ops.zeebe.api;

import java.io.IOException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.GetIndexRequest;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.json.JSONArray;
import org.json.JSONObject;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

/**
 * Reads processes from Elasticsearch. Path keys are taken as text and parsed here, so that one that is not a number answers 500,
 * as it always has, and not 400.
 */
@RestController
public class ProcessController {

    private static final Logger log = LoggerFactory.getLogger(ProcessController.class);

    private final RestHighLevelClient esClient;

    public ProcessController(RestHighLevelClient esClient) {
        this.esClient = esClient;
    }

    static ResponseEntity<String> json(JSONObject body) {
        return ResponseEntity.status(HttpStatus.OK).contentType(MediaType.APPLICATION_JSON).body(body.toString());
    }

    /** Process definition keys by BPMN process ID. */
    @GetMapping("/channel/process")
    public ResponseEntity<String> processes() throws IOException {
        log.info("get process definition key and name");
        TermsAggregationBuilder definitionKeyAggregation = AggregationBuilders.terms("defKey")
                .field("value.processDefinitionKey")
                .size(1005);
        TermsAggregationBuilder definitionNameAggregation = AggregationBuilders.terms("processId")
                .field("value.bpmnProcessId")
                .size(5)
                .subAggregation(definitionKeyAggregation);

        JSONObject response = new JSONObject();
        buckets(new SearchSourceBuilder().aggregation(definitionNameAggregation), "sterms#processId").forEach(element -> {
            String processId = ((JSONObject) element).getString("key");
            JSONArray processDefinitionsKeys = new JSONArray();

            // loop over each internal aggregation to get the processDefinitionKey
            ((JSONObject) element).getJSONObject("lterms#defKey").getJSONArray("buckets")
                    .forEach(elm -> processDefinitionsKeys.put(((JSONObject) elm).getLong("key")));

            response.put(processId, processDefinitionsKeys);
        });
        return json(response);
    }

    /** Current state and variables. Answers 404 for any failure after the key is read. */
    @GetMapping("/channel/process/{key}")
    public ResponseEntity<String> process(@PathVariable String key) {
        log.info("Fetch process variable and current state");
        long processKey = Long.parseLong(key);
        try {
            JSONObject processVariables = processVariables(processKey);
            String state = currentState(processKey);
            JSONObject response = new JSONObject();
            response.put("currentState", state);
            response.put("processVariables", processVariables);
            return json(response);
        } catch (Exception e) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).contentType(MediaType.TEXT_PLAIN).body(e.toString());
        }
    }

    @GetMapping("/channel/process/variable/{key}")
    public ResponseEntity<String> variables(@PathVariable String key) throws IOException {
        log.info("Fetch process variable");
        return json(processVariables(Long.parseLong(key)));
    }

    /** The tasks already executed, by process definition key. */
    @GetMapping({ "/channel/process/{key}/task", "/channel/process/{key}/task/" })
    public ResponseEntity<String> tasks(@PathVariable String key) throws IOException {
        log.info("Fetching the executed task");
        long processDefinitionKey = Long.parseLong(key);
        TermsAggregationBuilder workerAggregation = AggregationBuilders.terms("worker")
                .field("value.worker")
                .size(5);

        BoolQueryBuilder query = QueryBuilders.boolQuery()
                .filter(QueryBuilders.matchPhraseQuery("intent", "ELEMENT_COMPLETED"))
                .filter(QueryBuilders.matchPhraseQuery("value.processDefinitionKey", processDefinitionKey));

        JSONArray taskList = new JSONArray();
        buckets(new SearchSourceBuilder().aggregation(workerAggregation).query(query), "sterms#worker")
                .forEach(elm -> taskList.put(((JSONObject) elm).getString("key")));
        return json(new JSONObject().put("tasks", taskList));
    }

    /** Whether Elasticsearch can be reached. Answers 200 either way. */
    @GetMapping("/es/health")
    public ResponseEntity<String> health() {
        log.info("Testing es connection");
        JSONObject response = new JSONObject();
        try {
            esClient.indices().get(new GetIndexRequest("*"), RequestOptions.DEFAULT);
            response.put("status", "UP");
        } catch (Exception e) {
            response.put("status", "down");
            response.put("reason", e.getMessage());
        }
        return json(response);
    }

    /** The first value of each variable. */
    private JSONObject processVariables(long processInstanceKey) throws IOException {
        TermsAggregationBuilder valueAgg = AggregationBuilders.terms("value")
                .field("value.value")
                .size(100);
        TermsAggregationBuilder nameAgg = AggregationBuilders.terms("key")
                .field("value.name")
                .size(100)
                .subAggregation(valueAgg);

        SearchSourceBuilder builder = new SearchSourceBuilder().aggregation(nameAgg)
                .query(QueryBuilders.matchQuery("value.processInstanceKey", processInstanceKey));

        JSONObject variables = new JSONObject();
        buckets(builder, "sterms#key").forEach(elm -> {
            JSONObject bucket = (JSONObject) elm;
            Object value = ((JSONObject) bucket.getJSONObject("sterms#value").getJSONArray("buckets").get(0)).get("key");
            variables.put(bucket.getString("key"), value);
        });
        return variables;
    }

    private String currentState(long processDefinitionKey) throws Exception {
        TermsAggregationBuilder workerAggregation = AggregationBuilders.terms("worker")
                .field("value.worker")
                .size(5);

        BoolQueryBuilder query = QueryBuilders.boolQuery()
                .filter(QueryBuilders.boolQuery()
                        .should(QueryBuilders.matchPhraseQuery("intent", "ELEMENT_ACTIVATED"))
                        .should(QueryBuilders.matchPhraseQuery("intent", "ELEMENT_ACTIVATING"))
                        .minimumShouldMatch(1))
                .mustNot(QueryBuilders.matchPhraseQuery("intent", "ELEMENT_COMPLETED"))
                .filter(QueryBuilders.matchPhraseQuery("value.processDefinitionKey", processDefinitionKey));

        JSONArray workers = buckets(new SearchSourceBuilder().aggregation(workerAggregation).query(query), "sterms#worker");
        if (workers.isEmpty()) {
            throw new Exception("Unable to fetch current state");
        }
        return ((JSONObject) workers.get(0)).getString("key");
    }

    private JSONArray buckets(SearchSourceBuilder builder, String aggregation) throws IOException {
        SearchResponse response = esClient.search(new SearchRequest().indices("zeebe-*").source(builder), RequestOptions.DEFAULT);
        return new JSONObject(response.toString()).getJSONObject("aggregations").getJSONObject(aggregation).getJSONArray("buckets");
    }
}
