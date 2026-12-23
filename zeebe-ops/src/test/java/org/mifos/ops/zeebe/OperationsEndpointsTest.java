package org.mifos.ops.zeebe;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.any;
import static com.github.tomakehurst.wiremock.client.WireMock.anyRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.anyUrl;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.client.WireMock.urlPathEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.options;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import io.camunda.zeebe.client.ZeebeClient;
import io.camunda.zeebe.client.api.ZeebeFuture;
import io.camunda.zeebe.client.api.command.ClientException;
import io.camunda.zeebe.client.api.command.CreateProcessInstanceCommandStep1.CreateProcessInstanceCommandStep3;
import io.camunda.zeebe.client.api.command.DeployProcessCommandStep1.DeployProcessCommandBuilderStep2;
import io.camunda.zeebe.client.api.command.PublishMessageCommandStep1.PublishMessageCommandStep3;
import io.camunda.zeebe.client.api.command.SetVariablesCommandStep1;
import io.camunda.zeebe.client.api.command.SetVariablesCommandStep1.SetVariablesCommandStep2;
import io.camunda.zeebe.client.api.response.DeploymentEvent;
import io.camunda.zeebe.client.api.response.ProcessInstanceEvent;
import io.camunda.zeebe.client.api.response.PublishMessageResponse;
import io.camunda.zeebe.client.impl.ZeebeObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Answers;
import org.mockito.InOrder;
import org.mockito.stubbing.Answer;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.util.TestSocketUtils;
import org.springframework.util.ClassUtils;
import org.xmlunit.builder.DiffBuilder;
import org.xmlunit.diff.Diff;

/**
 * Records what every operator endpoint answers, and what it sends to Zeebe and Elasticsearch. It was written against the Camel routes, so
 * that the conversion to Spring can be shown to change nothing. It must not depend on Camel to compile.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT)
@ExtendWith(OutputCaptureExtension.class)
class OperationsEndpointsTest {

    private static final int CAMEL_PORT = TestSocketUtils.findAvailableTcpPort();
    private static final int SPRING_PORT = TestSocketUtils.findAvailableTcpPort();
    private static final int MANAGEMENT_PORT = TestSocketUtils.findAvailableTcpPort();
    private static final int PORT = ClassUtils.isPresent("org.apache.camel.CamelContext", null) ? CAMEL_PORT : SPRING_PORT;

    @RegisterExtension
    static final WireMockExtension ELASTIC = WireMockExtension.newInstance().options(options().dynamicPort()).build();

    private static final String JSON = "application/json";
    private static final String FORM = "application/x-www-form-urlencoded";
    private static final String MULTIPART = "multipart/form-data; boundary=XyZ";
    private static final String PLAIN = "<definitions>\n  <!-- DFSPID stays -->\n</definitions>";

    @MockitoBean(answers = Answers.RETURNS_DEEP_STUBS)
    private ZeebeClient zeebe;

    private final HttpClient http = HttpClient.newHttpClient();

    /** The resources of each deploy command sent. */
    private final List<List<String>> deployments = new ArrayList<>();

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("camel.server-port", () -> CAMEL_PORT);
        registry.add("server.port", () -> SPRING_PORT);
        registry.add("management.server.port", () -> MANAGEMENT_PORT);
        registry.add("elasticsearch.url", ELASTIC::baseUrl);
    }

    @AfterEach
    void removeWhatCamelLeavesAfterAFailedUpload() throws IOException {
        Files.deleteIfExists(Path.of("upload/broken-DFSPID.bpmn"));
        Files.deleteIfExists(Path.of("upload/refused.bpmn"));
    }

    // POST /zeebe/upload

    @ParameterizedTest
    @ValueSource(strings = { "file", "bpmn" })
    void uploadDeploysAPlainFileUnderItsName(String field) throws Exception {
        Map<String, String> deployed = recordDeployments();

        HttpResponse<String> answer = upload(field, "payment.bpmn", PLAIN);

        assertStatus(answer, 200);
        assertThat(answer.body()).isEqualTo("Deployment created with keys: \n{upload/payment.bpmn : 2251799813686414}");
        assertThat(deployments).containsExactly(List.of("upload/payment.bpmn"));
        // with or without the line break that today_aPlainUploadGainsALineBreak records
        assertThat(deployed.get("upload/payment.bpmn")).isIn(PLAIN, PLAIN + "\r\n");
    }

    @Test
    void aPlainUploadKeepsItsBytes() throws Exception {
        Map<String, String> deployed = recordDeployments();

        upload("payment.bpmn", PLAIN);

        assertThat(deployed.get("upload/payment.bpmn")).isEqualTo(PLAIN);
    }

    @Test
    void uploadDeploysADfspidFileOncePerTenant() throws Exception {
        Map<String, String> deployed = recordDeployments();

        HttpResponse<String> answer = upload("bulk-processor-DFSPID.bpmn", workflow("anything-DFSPID"));

        assertStatus(answer, 200);
        // the hyphen in the file name becomes an underscore
        assertThat(answer.body()).isEqualTo("Deployment created with keys: "
                + "\n{upload/bulk_processor-greenbank.bpmn : 2251799813686414}"
                + "\n{upload/bulk_processor-redbank.bpmn : 2251799813686415}"
                + "\n{upload/bulk_processor-bluebank.bpmn : 2251799813686416}");
        // one command for each tenant
        assertThat(deployments).containsExactly(List.of("upload/bulk_processor-greenbank.bpmn"),
                List.of("upload/bulk_processor-redbank.bpmn"), List.of("upload/bulk_processor-bluebank.bpmn"));
        for (String tenant : List.of("greenbank", "redbank", "bluebank")) {
            String expected = rewritten("bulk_processor-" + tenant, tenant);
            Diff diff = DiffBuilder.compare(expected).withTest(deployed.get("upload/bulk_processor-" + tenant + ".bpmn")).ignoreWhitespace()
                    .checkForSimilar().build();
            assertThat(diff.hasDifferences()).as(diff.toString()).isFalse();
        }
    }

    @Test
    void uploadRefusesADfspidFileThatIsNotBpmn() throws Exception {
        assertFailure(upload("broken-DFSPID.bpmn", "not xml"));
        verifyNoInteractions(zeebe);
    }

    @Test
    void uploadFailsWhenZeebeRefusesTheDeployment() throws Exception {
        recordDeployments();
        ZeebeFuture<?> refused = mock(ZeebeFuture.class);
        doThrow(new ClientException("refused")).when(refused).join();
        DeployProcessCommandBuilderStep2 command = (DeployProcessCommandBuilderStep2) zeebe.newDeployCommand();
        doReturn(refused).when(command).send();

        assertFailure(upload("refused.bpmn", PLAIN));
    }

    @Test
    void eachFileGetsItsOwnDeployCommand() throws Exception {
        recordDeployments();

        upload("bulk-processor-DFSPID.bpmn", workflow("anything-DFSPID"));

        // a real builder keeps the resources added before, so one command cannot serve two files
        verify(zeebe, times(3)).newDeployCommand();
    }

    @Test
    void anUploadedNameCannotLeaveTheFolder() throws Exception {
        recordDeployments();

        assertStatus(upload("../../evil.bpmn", PLAIN), 200);

        assertThat(deployments).containsExactly(List.of("upload/evil.bpmn"));
        for (String file : List.of("evil.bpmn", "upload/evil.bpmn", "upload/../../evil.bpmn", "../../evil.bpmn")) {
            assertThat(Path.of(file)).doesNotExist();
        }
    }

    @Test
    void aLargeWorkflowIsAccepted() throws Exception {
        Map<String, String> deployed = recordDeployments();
        String large = "x".repeat(3 * 1024 * 1024);

        assertStatus(upload("large.bpmn", large), 200);

        assertThat(deployed.get("upload/large.bpmn")).hasSize(large.length());
    }

    // POST /channel/workflow/{bpmnProcessId}

    @Test
    void startAnswersTheThreeKeys() throws Exception {
        CreateProcessInstanceCommandStep3 command = startCommand("payment-greenbank");

        HttpResponse<String> answer = send("POST", "/channel/workflow/payment-greenbank", JSON, "{\"a\":1}");

        assertStatus(answer, 200);
        assertThat(contentType(answer)).isEqualTo(JSON);
        assertThat(json(answer.body())).isEqualTo(
                json("{\"bpmnProcessId\":\"payment-greenbank\",\"processInstanceKey\":2251799813686414,\"processDefinitionKey\":2251799813686415}"));
        verify(command.send()).join();
    }

    @Test
    void aStartedWorkflowGetsItsVariables() throws Exception {
        CreateProcessInstanceCommandStep3 command = startCommand("payment-greenbank");

        assertStatus(send("POST", "/channel/workflow/payment-greenbank", JSON, "{\"a\":1,\"b\":{\"c\":2}}"), 200);

        assertThat(variablesOf(command)).isEqualTo(json("{\"a\":1,\"b\":{\"c\":2}}"));
    }

    @Test
    void aStartedWorkflowKeepsItsDecimals() throws Exception {
        CreateProcessInstanceCommandStep3 command = startCommand("payment-greenbank");

        assertStatus(send("POST", "/channel/workflow/payment-greenbank", JSON, NESTED), 200);

        assertThat(exactJson(textVariablesOf(command))).isEqualTo(exactJson(NESTED));
        assertThat(textVariablesOf(command)).contains("\"amount\":100.00", "\"fee\":10.0");
    }

    /** A raw tab inside a string and a trailing comma: not standard JSON, but it has always been accepted. */
    private static final String LOOSE = "{\"payeePhone\":\"0711222345\",\"note\":\"a\tb\",}";

    @Test
    void startAcceptsLooseJson() throws Exception {
        CreateProcessInstanceCommandStep3 command = startCommand("payment-greenbank");

        assertStatus(send("POST", "/channel/workflow/payment-greenbank", JSON, LOOSE), 200);

        assertThat(variablesOf(command)).isEqualTo(json("{\"payeePhone\":\"0711222345\",\"note\":\"a\\tb\"}"));
    }

    @Test
    void transactionResolveAcceptsLooseJson() throws Exception {
        PublishMessageCommandStep3 command = publishCommand("tx-1");

        assertStatus(send("POST", "/channel/transaction/tx-1/resolve", JSON, LOOSE), 204);

        assertThat(variablesOf(command)).isEqualTo(json("{\"payeePhone\":\"0711222345\",\"note\":\"a\\tb\"}"));
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            POST | /channel/workflow/payment-greenbank | {"0711222345":1,"0711222345":2}
            POST | /channel/workflow/payment-greenbank | ["0711222345"]
            POST | /channel/transaction/tx-1/resolve   | {"0711222345":1,"0711222345":2}
            PUT  | /channel/workflow                   | {"processId":"0711222345"}
            PUT  | /channel/workflow                   | {"processId":["0711222345x"]}
            POST | /channel/workflow/cancel            | {"state":"a","retries":"0711222345x"}
            POST | /channel/workflow/cancelbyvalue     | {"key":{"phone":"0711222345"},"value":1}
            POST | /channel/workflow/cancelbyvalue     | {"key":"a","value":{"phone":"0711222345"}}
            POST | /channel/job/resolve                | {"incident":{},"variables":"0711222345"}
            POST | /channel/job/resolve                | {"incident":"0711222345","variables":{}}
            POST | /channel/job/resolve                | {"incident":{"elementInstanceKey":"0711222345x"},"variables":{}}
            POST | /channel/workflow/resolve           | {"incident":{},"variables":"0711222345"}
            POST | /channel/workflow/resolve           | {"incident":{"elementInstanceKey":"0711222345x"},"variables":{}}
            """)
    void aRefusedBodyIsNotWrittenToTheLog(String method, String path, String body, CapturedOutput log) throws Exception {
        searchFindsTwoKeys();

        assertFailure(send(method, path, JSON, body));
        assertThat(log.getAll()).doesNotContain("0711222345");
    }

    @Test
    void aRefusedBodyIsLoggedWithWhereItFailed(CapturedOutput log) throws Exception {
        assertFailure(send("POST", "/channel/job/resolve", JSON, "{\"incident\":{},\"variables\":\"0711222345\"}"));

        assertThat(log.getAll()).doesNotContain("0711222345")
                .containsPattern("JSONException[\\s\\S]*WorkflowController\\.resolveJob\\(WorkflowController\\.java:\\d+\\)");
    }

    @Test
    void anUnreadableSearchResultIsLoggedWithWhereItFailed(CapturedOutput log) throws Exception {
        searchAnswers("");

        assertFailure(send("POST", "/channel/workflow/cancel", JSON, "{\"state\":\"Activity_1\",\"retries\":3}"));

        assertThat(log.getAll())
                .containsPattern("JSONException[\\s\\S]*WorkflowController\\.keys\\(WorkflowController\\.java:\\d+\\)");
        verifyNoInteractions(zeebe);
    }

    private static final String NESTED = "{\"b\":{\"c\":2},\"l\":[1,{\"d\":null}],\"n\":null,\"x\":12345678901234567.89,"
            + "\"amount\":100.00,\"inner\":{\"fee\":10.0}}";

    @Test
    void aResolvedTransactionKeepsItsVariables() throws Exception {
        PublishMessageCommandStep3 message = publishCommand("tx-1");

        assertStatus(send("POST", "/channel/transaction/tx-1/resolve", JSON, NESTED), 204);

        assertThat(exactJson(textVariablesOf(message))).isEqualTo(exactJson(NESTED));
        assertThat(textVariablesOf(message)).contains("\"amount\":100.00", "\"fee\":10.0");
    }

    @ParameterizedTest
    @ValueSource(strings = { "/channel/job/resolve", "/channel/workflow/resolve" })
    void aResolvedIncidentKeepsItsVariables(String path) throws Exception {
        SetVariablesCommandStep2 setVariables = mock(SetVariablesCommandStep2.class, RETURNS_DEEP_STUBS);
        SetVariablesCommandStep1 command = setVariablesCommand(2251799813686414L, setVariables);

        assertStatus(send("POST", path, JSON, INCIDENT.replace("{\"state\":\"done\",\"count\":2}", NESTED)), 204);

        assertThat(exactJson(textVariablesOf(command))).isEqualTo(exactJson(NESTED));
        assertThat(textVariablesOf(command)).contains("\"amount\":100.00", "\"fee\":10.0");
    }

    @Test
    void startRefusesABodyThatIsNotJson() throws Exception {
        CreateProcessInstanceCommandStep3 command = startCommand("payment-greenbank");

        assertFailure(send("POST", "/channel/workflow/payment-greenbank", JSON, "nonsense"));
        verify(command, never()).send();
    }

    // PUT /channel/workflow

    @Test
    void bulkCancelReportsWhatWasAndWasNotCancelled() throws Exception {
        failToCancel(2251799813686415L);

        HttpResponse<String> answer = send("PUT", "/channel/workflow", JSON,
                "{\"processId\":[2251799813686414,\"2251799813686415\",2251799813686416]}");

        assertStatus(answer, 200);
        assertThat(contentType(answer)).isEqualTo(JSON);
        assertThat(json(answer.body())).isEqualTo(cancellation("[2251799813686414,2251799813686416]", "[2251799813686415]"));
        assertThat(cancelledKeys()).containsExactly(2251799813686414L, 2251799813686415L, 2251799813686416L);
        assertThat(ELASTIC.findAll(anyRequestedFor(anyUrl()))).isEmpty();
    }

    @Test
    void bulkCancelRefusesABodyWithoutProcessIds() throws Exception {
        assertFailure(send("PUT", "/channel/workflow", JSON, "{}"));
        verifyNoInteractions(zeebe);
    }

    // POST /channel/workflow/cancel

    @Test
    void cancelByStateSearchesOnRetriesOnlyAndCancelsWhatItFinds() throws Exception {
        searchFindsTwoKeys();
        failToCancel(2251799813686415L);

        HttpResponse<String> answer = send("POST", "/channel/workflow/cancel", JSON, "{\"state\":\"Activity_1\",\"retries\":3}");

        assertStatus(answer, 200);
        assertThat(contentType(answer)).isEqualTo(JSON);
        assertThat(json(answer.body())).isEqualTo(cancellation("[2251799813686414]", "[2251799813686415]"));
        assertThat(cancelledKeys()).containsExactly(2251799813686414L, 2251799813686415L);
        // "state" is not in the search: the route's second query() replaces the first
        assertSearched("""
                {"query":{"range":{"value.retries":{"from":3,"to":null,"include_lower":true,"include_upper":true,"boost":1.0}}},
                 "aggregations":{"1":{"terms":{"field":"value.processInstanceKey","size":10,"min_doc_count":1,"shard_min_doc_count":0,
                   "show_term_doc_count_error":false,"order":[{"_count":"desc"},{"_key":"asc"}]}}}}
                """);
    }

    @ParameterizedTest
    @ValueSource(strings = { "{\"state\":\"Activity_1\"}", "{\"retries\":3}", "{\"state\":\"Activity_1\",\"retries\":\"abc\"}" })
    void cancelByStateRefusesAnIncompleteBody(String body) throws Exception {
        searchFindsTwoKeys();

        assertFailure(send("POST", "/channel/workflow/cancel", JSON, body));
        verifyNoInteractions(zeebe);
    }

    // POST /channel/workflow/cancelbyvalue

    @ParameterizedTest
    @ValueSource(strings = { "\"\\\"greenbank\\\"\"", "100" })
    void cancelByValueCancelsTheProcessDefinitionKeysItFinds(String value) throws Exception {
        searchFindsTwoKeys();
        failToCancel(2251799813686415L);

        HttpResponse<String> answer = send("POST", "/channel/workflow/cancelbyvalue", JSON,
                "{\"key\":\"initiatorFspId\",\"value\":" + value + "}");

        assertStatus(answer, 200);
        assertThat(contentType(answer)).isEqualTo(JSON);
        assertThat(json(answer.body())).isEqualTo(cancellation("[2251799813686414]", "[2251799813686415]"));
        // these are process definition keys, handed to Zeebe as if they were process instance keys
        assertThat(cancelledKeys()).containsExactly(2251799813686414L, 2251799813686415L);
        assertSearched("""
                {"query":{"bool":{"filter":[
                   {"match_phrase":{"value.name":{"query":"initiatorFspId","slop":0,"zero_terms_query":"NONE","boost":1.0}}},
                   {"match_phrase":{"value.value":{"query":%s,"slop":0,"zero_terms_query":"NONE","boost":1.0}}}],
                   "adjust_pure_negative":true,"boost":1.0}},
                 "aggregations":{"1":{"terms":{"field":"value.processDefinitionKey","size":5,"min_doc_count":1,"shard_min_doc_count":0,
                   "show_term_doc_count_error":false,"order":[{"_count":"desc"},{"_key":"asc"}]}}}}
                """.formatted(value));
    }

    @Test
    void cancelByValueRefusesABodyWithoutKey() throws Exception {
        assertFailure(send("POST", "/channel/workflow/cancelbyvalue", JSON, "{\"value\":\"x\"}"));
        verifyNoInteractions(zeebe);
        assertThat(ELASTIC.findAll(anyRequestedFor(anyUrl()))).isEmpty();
    }

    // POST /channel/workflow/{key}/cancel

    @Test
    void cancelOneSendsTheKeyAndAnswersNoContent() throws Exception {
        ZeebeFuture<?> sent = zeebe.newCancelInstanceCommand(2251799813686414L).send();
        clearInvocations(zeebe);

        HttpResponse<String> answer = send("POST", "/channel/workflow/2251799813686414/cancel", JSON, "");

        assertStatus(answer, 204);
        assertThat(answer.body()).isEmpty();
        assertThat(cancelledKeys()).containsExactly(2251799813686414L);
        verify(sent).join();
    }

    @Test
    void cancelOneRefusesAKeyThatIsNotANumber() throws Exception {
        assertFailure(send("POST", "/channel/workflow/abc/cancel", JSON, ""));
        verifyNoInteractions(zeebe);
    }

    @Test
    void cancelOneRefusesWhenZeebeDoes() throws Exception {
        failToCancel(2251799813686414L);

        assertFailure(send("POST", "/channel/workflow/2251799813686414/cancel", JSON, ""));
    }

    // POST /channel/transaction/{id}/resolve

    @Test
    void transactionResolvePublishesTheRecoveryMessage() throws Exception {
        PublishMessageCommandStep3 command = publishCommand("tx-1");

        HttpResponse<String> answer = send("POST", "/channel/transaction/tx-1/resolve", JSON,
                "{\"state\":\"done\",\"amount\":10.5,\"count\":2,\"ok\":true}");

        assertStatus(answer, 204);
        assertThat(answer.body()).isEmpty();
        verify(command).timeToLive(Duration.ofSeconds(30));
        assertThat(variablesOf(command)).isEqualTo(json("{\"state\":\"done\",\"amount\":10.5,\"count\":2,\"ok\":true}"));
        verify(command.send()).join();
    }

    @Test
    void transactionResolveRefusesABodyThatIsNotJson() throws Exception {
        PublishMessageCommandStep3 command = publishCommand("tx-1");

        assertFailure(send("POST", "/channel/transaction/tx-1/resolve", JSON, "nonsense"));
        verify(command, never()).send();
    }

    // POST /channel/job/resolve and /channel/workflow/resolve

    private static final String INCIDENT = """
            {"incident":{"elementInstanceKey":2251799813686414,"jobKey":2251799813686415,"newRetries":3,"key":2251799813686416},
             "variables":{"state":"done","count":2}}
            """;

    @Test
    void jobResolveSetsVariablesThenRetriesThenResolves() throws Exception {
        SetVariablesCommandStep2 setVariables = mock(SetVariablesCommandStep2.class, RETURNS_DEEP_STUBS);
        SetVariablesCommandStep1 variables = setVariablesCommand(2251799813686414L, setVariables);
        var retries = zeebe.newUpdateRetriesCommand(2251799813686415L).retries(3);
        var resolve = zeebe.newResolveIncidentCommand(2251799813686416L);
        ZeebeFuture<?> variablesSet = setVariables.send();
        ZeebeFuture<?> retriesUpdated = retries.send();
        ZeebeFuture<?> resolved = resolve.send();
        clearInvocations(setVariables, retries, resolve);

        HttpResponse<String> answer = send("POST", "/channel/job/resolve", JSON, INCIDENT);

        assertStatus(answer, 204);
        assertThat(answer.body()).isEmpty();
        assertThat(variablesOf(variables)).isEqualTo(json("{\"state\":\"done\",\"count\":2}"));
        InOrder order = inOrder(setVariables, variablesSet, retries, retriesUpdated, resolve, resolved);
        order.verify(setVariables).send();
        order.verify(variablesSet).join();
        order.verify(retries).send();
        order.verify(retriesUpdated).join();
        order.verify(resolve).send();
        order.verify(resolved).join();
    }

    @Test
    void jobResolveRefusesABodyWithoutVariables() throws Exception {
        assertFailure(send("POST", "/channel/job/resolve", JSON, "{\"incident\":{}}"));
        verifyNoInteractions(zeebe);
    }

    @Test
    void workflowResolveSetsVariablesThenResolves() throws Exception {
        SetVariablesCommandStep2 setVariables = mock(SetVariablesCommandStep2.class, RETURNS_DEEP_STUBS);
        SetVariablesCommandStep1 variables = setVariablesCommand(2251799813686414L, setVariables);
        var resolve = zeebe.newResolveIncidentCommand(2251799813686416L);
        ZeebeFuture<?> variablesSet = setVariables.send();
        ZeebeFuture<?> resolved = resolve.send();
        clearInvocations(setVariables, resolve);
        clearInvocations(zeebe);

        HttpResponse<String> answer = send("POST", "/channel/workflow/resolve", JSON, INCIDENT);

        assertStatus(answer, 204);
        assertThat(answer.body()).isEmpty();
        assertThat(variablesOf(variables)).isEqualTo(json("{\"state\":\"done\",\"count\":2}"));
        InOrder order = inOrder(setVariables, variablesSet, resolve, resolved);
        order.verify(setVariables).send();
        order.verify(variablesSet).join();
        order.verify(resolve).send();
        order.verify(resolved).join();
        assertThat(mockingDetails(zeebe).getInvocations()).extracting(call -> call.getMethod().getName())
                .containsExactly("newSetVariablesCommand", "newResolveIncidentCommand");
    }

    @ParameterizedTest
    @ValueSource(strings = { "/channel/job/resolve", "/channel/workflow/resolve" })
    void resolveStopsWhenZeebeRefusesTheVariables(String path) throws Exception {
        SetVariablesCommandStep2 setVariables = mock(SetVariablesCommandStep2.class, RETURNS_DEEP_STUBS);
        setVariablesCommand(2251799813686414L, setVariables);
        ZeebeFuture<?> variablesSet = setVariables.send();
        doThrow(new ClientException("refused")).when(variablesSet).join();
        clearInvocations(zeebe);

        assertFailure(send("POST", path, JSON, INCIDENT));
        assertThat(mockingDetails(zeebe).getInvocations()).extracting(call -> call.getMethod().getName())
                .containsExactly("newSetVariablesCommand");
    }

    // Bodies that are not JSON (start and transaction resolve have their own tests, above)

    @ParameterizedTest
    @CsvSource({ "PUT, /channel/workflow", "POST, /channel/workflow/cancel", "POST, /channel/workflow/cancelbyvalue",
        "POST, /channel/job/resolve", "POST, /channel/workflow/resolve" })
    void aBodyThatIsNotJsonIsRefused(String method, String path) throws Exception {
        assertFailure(send(method, path, JSON, "nonsense"));
        verifyNoInteractions(zeebe);
    }

    // What plain curl -d sends

    @Test
    void startAcceptsJsonSentAsAForm() throws Exception {
        CreateProcessInstanceCommandStep3 command = startCommand("payment-greenbank");

        HttpResponse<String> answer = send("POST", "/channel/workflow/payment-greenbank", FORM, "{\"a\":1}");

        assertStatus(answer, 200);
        assertThat(json(answer.body()).get("processInstanceKey").asLong()).isEqualTo(2251799813686414L);
        verify(command.send()).join();
    }

    @Test
    void bulkCancelAcceptsJsonSentAsAForm() throws Exception {
        HttpResponse<String> answer = send("PUT", "/channel/workflow", FORM, "{\"processId\":[2251799813686414]}");

        assertStatus(answer, 200);
        assertThat(json(answer.body())).isEqualTo(cancellation("[2251799813686414]", "[]"));
        assertThat(cancelledKeys()).containsExactly(2251799813686414L);
    }

    @Test
    void cancelByStateAcceptsJsonSentAsAForm() throws Exception {
        searchFindsTwoKeys();

        HttpResponse<String> answer = send("POST", "/channel/workflow/cancel", FORM, "{\"state\":\"Activity_1\",\"retries\":3}");

        assertStatus(answer, 200);
        assertThat(cancelledKeys()).containsExactly(2251799813686414L, 2251799813686415L);
    }

    @Test
    void cancelByValueAcceptsJsonSentAsAForm() throws Exception {
        searchFindsTwoKeys();

        HttpResponse<String> answer = send("POST", "/channel/workflow/cancelbyvalue", FORM, "{\"key\":\"amount\",\"value\":100}");

        assertStatus(answer, 200);
        assertThat(cancelledKeys()).containsExactly(2251799813686414L, 2251799813686415L);
    }

    @Test
    void transactionResolveAcceptsJsonSentAsAForm() throws Exception {
        PublishMessageCommandStep3 command = publishCommand("tx-1");

        assertStatus(send("POST", "/channel/transaction/tx-1/resolve", FORM, "{\"state\":\"a+b%20&c=d\"}"), 204);

        assertThat(variablesOf(command)).isEqualTo(json("{\"state\":\"a+b%20&c=d\"}"));
    }

    @ParameterizedTest
    @ValueSource(strings = { "/channel/job/resolve", "/channel/workflow/resolve" })
    void incidentResolveAcceptsJsonSentAsAForm(String path) throws Exception {
        SetVariablesCommandStep2 setVariables = mock(SetVariablesCommandStep2.class, RETURNS_DEEP_STUBS);
        SetVariablesCommandStep1 command = setVariablesCommand(2251799813686414L, setVariables);

        assertStatus(send("POST", path, FORM, INCIDENT), 204);

        assertThat(variablesOf(command)).isEqualTo(json("{\"state\":\"done\",\"count\":2}"));
    }

    @Test
    void workflowResolveRefusesABodyWithoutIncident() throws Exception {
        assertFailure(send("POST", "/channel/workflow/resolve", JSON, "{\"variables\":{}}"));
        verifyNoInteractions(zeebe);
    }

    // GET /channel/process

    @Test
    void processListGroupsDefinitionKeysByProcessId() throws Exception {
        searchAnswers("\"sterms#processId\":" + buckets("{\"key\":\"payment\",\"doc_count\":2,\"lterms#defKey\":"
                + buckets("{\"key\":2251799813686414,\"doc_count\":1},{\"key\":2251799813686415,\"doc_count\":1}") + "}"));

        HttpResponse<String> answer = send("GET", "/channel/process", null, null);

        assertStatus(answer, 200);
        assertThat(json(answer.body())).isEqualTo(json("{\"payment\":[2251799813686414,2251799813686415]}"));
        assertSearched("""
                {"aggregations":{"processId":{
                  "terms":{"field":"value.bpmnProcessId","size":5,"min_doc_count":1,"shard_min_doc_count":0,
                    "show_term_doc_count_error":false,"order":[{"_count":"desc"},{"_key":"asc"}]},
                  "aggregations":{"defKey":{"terms":{"field":"value.processDefinitionKey","size":1005,"min_doc_count":1,
                    "shard_min_doc_count":0,"show_term_doc_count_error":false,"order":[{"_count":"desc"},{"_key":"asc"}]}}}}}}
                """);
    }

    // GET /channel/process/{key}

    @Test
    void processAnswersItsStateAndVariables() throws Exception {
        searchAnswers(variableBuckets() + ",\"sterms#worker\":" + buckets("{\"key\":\"payer\",\"doc_count\":2},{\"key\":\"payee\",\"doc_count\":1}"));

        HttpResponse<String> answer = send("GET", "/channel/process/2251799813686414", null, null);

        assertStatus(answer, 200);
        assertThat(json(answer.body()))
                .isEqualTo(json("{\"currentState\":\"payer\",\"processVariables\":{\"initiatorFspId\":\"\\\"greenbank\\\"\"}}"));
        // one number is searched for twice: as a process instance key, then as a process definition key
        assertSearched(variableSearch(2251799813686414L), """
                {"query":{"bool":{"filter":[
                   {"bool":{"should":[
                       {"match_phrase":{"intent":{"query":"ELEMENT_ACTIVATED","slop":0,"zero_terms_query":"NONE","boost":1.0}}},
                       {"match_phrase":{"intent":{"query":"ELEMENT_ACTIVATING","slop":0,"zero_terms_query":"NONE","boost":1.0}}}],
                     "adjust_pure_negative":true,"minimum_should_match":"1","boost":1.0}},
                   {"match_phrase":{"value.processDefinitionKey":{"query":2251799813686414,"slop":0,"zero_terms_query":"NONE","boost":1.0}}}],
                   "must_not":[{"match_phrase":{"intent":{"query":"ELEMENT_COMPLETED","slop":0,"zero_terms_query":"NONE","boost":1.0}}}],
                   "adjust_pure_negative":true,"boost":1.0}},
                 "aggregations":{"worker":{"terms":{"field":"value.worker","size":5,"min_doc_count":1,"shard_min_doc_count":0,
                   "show_term_doc_count_error":false,"order":[{"_count":"desc"},{"_key":"asc"}]}}}}
                """);
    }

    @Test
    void processWithoutAStateIsNotFound() throws Exception {
        searchAnswers(variableBuckets() + ",\"sterms#worker\":" + buckets(""));

        HttpResponse<String> answer = send("GET", "/channel/process/2251799813686414", null, null);

        assertStatus(answer, 404);
        assertThat(answer.body()).isEqualTo("java.lang.Exception: Unable to fetch current state");
    }

    @Test
    void processIsAlsoNotFoundWhenElasticsearchFails() throws Exception {
        elasticsearchFails();

        HttpResponse<String> answer = send("GET", "/channel/process/2251799813686414", null, null);

        assertStatus(answer, 404);
        assertThat(answer.body()).isEqualTo("ElasticsearchStatusException[Elasticsearch exception [type=some_error, reason=boom]]");
    }

    @ParameterizedTest
    @CsvSource(delimiter = '|', textBlock = """
            GET  | /channel/process                           |
            GET  | /channel/process/variable/2251799813686414 |
            GET  | /channel/process/2251799813686414/task/    |
            POST | /channel/workflow/cancel                   | {"state":"Activity_1","retries":3}
            POST | /channel/workflow/cancelbyvalue            | {"key":"amount","value":100}
            """)
    void aFailedSearchIsAFailure(String method, String path, String body) throws Exception {
        elasticsearchFails();

        assertFailure(send(method, path, body == null ? null : JSON, body));
        verifyNoInteractions(zeebe);
    }

    @Test
    void processRefusesAKeyThatIsNotANumber() throws Exception {
        assertFailure(send("GET", "/channel/process/abc", null, null));
        assertThat(ELASTIC.findAll(anyRequestedFor(anyUrl()))).isEmpty();
    }

    // GET /channel/process/{key}/task/

    @ParameterizedTest
    @ValueSource(strings = { "/task/", "/task" })
    void tasksAreTheWorkersOfCompletedElements(String ending) throws Exception {
        searchAnswers("\"sterms#worker\":" + buckets("{\"key\":\"payer\",\"doc_count\":2},{\"key\":\"payee\",\"doc_count\":1}"));

        HttpResponse<String> answer = send("GET", "/channel/process/2251799813686414" + ending, null, null);

        assertStatus(answer, 200);
        assertThat(json(answer.body())).isEqualTo(json("{\"tasks\":[\"payer\",\"payee\"]}"));
        assertSearched("""
                {"query":{"bool":{"filter":[
                   {"match_phrase":{"intent":{"query":"ELEMENT_COMPLETED","slop":0,"zero_terms_query":"NONE","boost":1.0}}},
                   {"match_phrase":{"value.processDefinitionKey":{"query":2251799813686414,"slop":0,"zero_terms_query":"NONE","boost":1.0}}}],
                   "adjust_pure_negative":true,"boost":1.0}},
                 "aggregations":{"worker":{"terms":{"field":"value.worker","size":5,"min_doc_count":1,"shard_min_doc_count":0,
                   "show_term_doc_count_error":false,"order":[{"_count":"desc"},{"_key":"asc"}]}}}}
                """);
    }

    @Test
    void tasksRefuseAKeyThatIsNotANumber() throws Exception {
        assertFailure(send("GET", "/channel/process/abc/task/", null, null));
        assertThat(ELASTIC.findAll(anyRequestedFor(anyUrl()))).isEmpty();
    }

    // GET /channel/process/variable/{key}

    @Test
    void variablesAreTheFirstValueOfEachName() throws Exception {
        searchAnswers(variableBuckets());

        HttpResponse<String> answer = send("GET", "/channel/process/variable/2251799813686414", null, null);

        assertStatus(answer, 200);
        assertThat(json(answer.body())).isEqualTo(json("{\"initiatorFspId\":\"\\\"greenbank\\\"\"}"));
        assertSearched(variableSearch(2251799813686414L));
    }

    @Test
    void variablesRefuseAKeyThatIsNotANumber() throws Exception {
        assertFailure(send("GET", "/channel/process/variable/abc", null, null));
        assertThat(ELASTIC.findAll(anyRequestedFor(anyUrl()))).isEmpty();
    }

    // GET /es/health

    @Test
    void healthIsUpWhenElasticsearchListsItsIndices() throws Exception {
        elasticsearchAnswers(200, "{}");

        HttpResponse<String> answer = send("GET", "/es/health", null, null);

        assertStatus(answer, 200);
        assertThat(json(answer.body())).isEqualTo(json("{\"status\":\"UP\"}"));
        ELASTIC.verify(getRequestedFor(urlPathEqualTo("/*")));
    }

    @Test
    void healthIsDownWithAReasonWhenElasticsearchFails() throws Exception {
        elasticsearchFails();

        HttpResponse<String> answer = send("GET", "/es/health", null, null);

        assertStatus(answer, 200);
        assertThat(json(answer.body()))
                .isEqualTo(json("{\"status\":\"down\",\"reason\":\"Elasticsearch exception [type=some_error, reason=boom]\"}"));
    }

    // What Camel does that the conversion drops

    @Test
    void aFailureAnswersWithoutAStackTrace() throws Exception {
        HttpResponse<String> answer = send("POST", "/channel/workflow/cancelbyvalue", JSON, "{\"value\":\"x\"}");

        assertStatus(answer, 500);
        assertThat(answer.body()).doesNotContain("JSONException", "\tat ");
    }

    @Test
    void answersNameTheirOwnContentType() throws Exception {
        recordDeployments();
        String text = "text/plain";
        elasticsearchAnswers(200, "{}");

        assertThat(contentType(send("GET", "/es/health", null, null))).isEqualTo(JSON);
        assertThat(contentType(upload("payment.bpmn", PLAIN))).isEqualTo(text);
        HttpResponse<String> noContent = send("POST", "/channel/workflow/2251799813686414/cancel", JSON, "");
        assertStatus(noContent, 204);
        assertThat(contentType(noContent)).isNull();

        searchAnswers("\"sterms#processId\":" + buckets("") + "," + variableBuckets() + ",\"sterms#worker\":" + buckets(""));
        for (String path : List.of("/channel/process", "/channel/process/variable/1", "/channel/process/1/task")) {
            HttpResponse<String> answer = send("GET", path, null, null);
            assertStatus(answer, 200);
            assertThat(contentType(answer)).as(path).isEqualTo(JSON);
        }
        HttpResponse<String> notFound = send("GET", "/channel/process/1", null, null);
        assertStatus(notFound, 404);
        assertThat(contentType(notFound)).isEqualTo(text);

        searchAnswers(variableBuckets() + ",\"sterms#worker\":" + buckets("{\"key\":\"payer\",\"doc_count\":1}"));
        assertThat(contentType(send("GET", "/channel/process/1", null, null))).isEqualTo(JSON);
    }

    // Zeebe

    /** A step that returns itself, and refuses variables text that is not JSON, as the real client does. */
    private static final Answer<Object> STEP = call -> {
        if (call.getMethod().getName().equals("variables") && call.getArgument(0) instanceof String text) {
            new ZeebeObjectMapper().validateJson("variables", text);
        }
        return RETURNS_SELF.answer(call);
    };

    /**
     * Resource name to content, in the order deployed. Each send() is noted in {@link #deployments} and answered with one key,
     * 2251799813686414 for the first.
     */
    private Map<String, String> recordDeployments() {
        Map<String, String> deployed = new LinkedHashMap<>();
        List<String> added = new ArrayList<>();
        DeployProcessCommandBuilderStep2 command = mock(DeployProcessCommandBuilderStep2.class, RETURNS_SELF);
        when(command.addResourceFile(anyString())).thenAnswer(call -> {
            added.add(call.getArgument(0));
            deployed.put(call.getArgument(0), Files.readString(Path.of(call.<String>getArgument(0))));
            return command;
        });
        when(command.addResourceBytes(any(), anyString())).thenAnswer(call -> {
            added.add(call.getArgument(1));
            deployed.put(call.getArgument(1), new String(call.<byte[]>getArgument(0), StandardCharsets.UTF_8));
            return command;
        });
        when(command.send()).thenAnswer(call -> {
            DeploymentEvent event = mock(DeploymentEvent.class);
            when(event.getKey()).thenReturn(2251799813686414L + deployments.size());
            deployments.add(List.copyOf(added));
            added.clear();
            ZeebeFuture<?> future = mock(ZeebeFuture.class);
            doReturn(event).when(future).join();
            return future;
        });
        when(zeebe.newDeployCommand()).thenReturn(command);
        return deployed;
    }

    private CreateProcessInstanceCommandStep3 startCommand(String processId) {
        CreateProcessInstanceCommandStep3 command = mock(CreateProcessInstanceCommandStep3.class, STEP);
        @SuppressWarnings("unchecked")
        ZeebeFuture<ProcessInstanceEvent> future = mock(ZeebeFuture.class);
        ProcessInstanceEvent event = mock(ProcessInstanceEvent.class);
        when(command.send()).thenReturn(future);
        when(future.join()).thenReturn(event);
        when(event.getBpmnProcessId()).thenReturn(processId);
        when(event.getProcessInstanceKey()).thenReturn(2251799813686414L);
        when(event.getProcessDefinitionKey()).thenReturn(2251799813686415L);
        when(zeebe.newCreateInstanceCommand().bpmnProcessId(processId).latestVersion()).thenReturn(command);
        return command;
    }

    private PublishMessageCommandStep3 publishCommand(String correlationKey) {
        PublishMessageCommandStep3 command = mock(PublishMessageCommandStep3.class, STEP);
        @SuppressWarnings("unchecked")
        ZeebeFuture<PublishMessageResponse> future = mock(ZeebeFuture.class);
        when(command.send()).thenReturn(future);
        when(zeebe.newPublishMessageCommand().messageName("operator-manual-recovery").correlationKey(correlationKey)).thenReturn(command);
        return command;
    }

    /** Every form of variables() leads to the same next step. */
    private SetVariablesCommandStep1 setVariablesCommand(long key, SetVariablesCommandStep2 next) {
        SetVariablesCommandStep1 command = mock(SetVariablesCommandStep1.class, call -> next);
        when(zeebe.newSetVariablesCommand(key)).thenReturn(command);
        return command;
    }

    /** The variables as the broker would receive them, whichever form of variables() was called. */
    private static JsonNode variablesOf(Object command) throws JsonProcessingException {
        Object variables = mockingDetails(command).getInvocations().stream()
                .filter(call -> call.getMethod().getName().equals("variables"))
                .findFirst().orElseThrow().getArgument(0);
        return json(variables instanceof String text ? text : new ZeebeObjectMapper().toJson(variables));
    }

    /** The variables as the text the client sends, so that nothing is rounded while comparing. */
    private static String textVariablesOf(Object command) {
        Object variables = mockingDetails(command).getInvocations().stream()
                .filter(call -> call.getMethod().getName().equals("variables"))
                .findFirst().orElseThrow().getArgument(0);
        return variables instanceof String text ? text : new ZeebeObjectMapper().toJson(variables);
    }

    private static JsonNode exactJson(String text) throws JsonProcessingException {
        return new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).readTree(text);
    }

    private void failToCancel(long key) {
        ZeebeFuture<?> sent = zeebe.newCancelInstanceCommand(key).send();
        doThrow(new ClientException("no such instance")).when(sent).join();
        clearInvocations(zeebe);
    }

    private List<Long> cancelledKeys() {
        List<Long> keys = new ArrayList<>();
        mockingDetails(zeebe).getInvocations().stream()
                .filter(call -> call.getMethod().getName().equals("newCancelInstanceCommand"))
                .forEach(call -> keys.add(call.getArgument(0)));
        return keys;
    }

    private static JsonNode cancellation(String success, String failed) throws JsonProcessingException {
        return json("{\"success\":" + success + ",\"failed\":" + failed + ",\"cancellationSuccessful\":" + json(success).size()
                + ",\"cancellationFailed\":" + json(failed).size() + "}");
    }

    // Elasticsearch

    private static void elasticsearchAnswers(int status, String body) {
        // without X-Elastic-Product the client refuses to read the answer
        ELASTIC.stubFor(any(anyUrl()).willReturn(aResponse().withStatus(status).withHeader("Content-Type", JSON)
                .withHeader("X-Elastic-Product", "Elasticsearch").withBody(body)));
        ELASTIC.stubFor(get(urlEqualTo("/")).atPriority(1).willReturn(aResponse().withHeader("Content-Type", JSON)
                .withHeader("X-Elastic-Product", "Elasticsearch").withBody("""
                        {"name":"n","cluster_name":"c","cluster_uuid":"u","tagline":"You Know, for Search",
                         "version":{"number":"7.17.28","build_flavor":"default","build_type":"docker","build_hash":"h",
                           "build_date":"2026-01-01T00:00:00Z","build_snapshot":false,"lucene_version":"8.11.3",
                           "minimum_wire_compatibility_version":"6.8.0","minimum_index_compatibility_version":"6.0.0"}}
                        """)));
    }

    private static void elasticsearchFails() {
        elasticsearchAnswers(500, "{\"error\":{\"type\":\"some_error\",\"reason\":\"boom\"},\"status\":500}");
    }

    private static void searchAnswers(String aggregations) {
        elasticsearchAnswers(200, "{\"took\":1,\"timed_out\":false,\"_shards\":{\"total\":1,\"successful\":1,\"skipped\":0,\"failed\":0},"
                + "\"hits\":{\"total\":{\"value\":0,\"relation\":\"eq\"},\"max_score\":null,\"hits\":[]},"
                + "\"aggregations\":{" + aggregations + "}}");
    }

    private static void searchFindsTwoKeys() {
        searchAnswers("\"lterms#1\":" + buckets("{\"key\":2251799813686414,\"doc_count\":4},{\"key\":2251799813686415,\"doc_count\":1}"));
    }

    private static String buckets(String buckets) {
        return "{\"doc_count_error_upper_bound\":0,\"sum_other_doc_count\":0,\"buckets\":[" + buckets + "]}";
    }

    private static String variableBuckets() {
        return "\"sterms#key\":" + buckets("{\"key\":\"initiatorFspId\",\"doc_count\":2,\"sterms#value\":"
                + buckets("{\"key\":\"\\\"greenbank\\\"\",\"doc_count\":1},{\"key\":\"\\\"redbank\\\"\",\"doc_count\":1}") + "}");
    }

    private static String variableSearch(long key) {
        return """
                {"query":{"match":{"value.processInstanceKey":{"query":%d,"operator":"OR","prefix_length":0,"max_expansions":50,
                   "fuzzy_transpositions":true,"lenient":false,"zero_terms_query":"NONE","auto_generate_synonyms_phrase_query":true,
                   "boost":1.0}}},
                 "aggregations":{"key":{
                  "terms":{"field":"value.name","size":100,"min_doc_count":1,"shard_min_doc_count":0,
                    "show_term_doc_count_error":false,"order":[{"_count":"desc"},{"_key":"asc"}]},
                  "aggregations":{"value":{"terms":{"field":"value.value","size":100,"min_doc_count":1,"shard_min_doc_count":0,
                    "show_term_doc_count_error":false,"order":[{"_count":"desc"},{"_key":"asc"}]}}}}}}
                """.formatted(key);
    }

    private static void assertSearched(String... bodies) throws JsonProcessingException {
        List<JsonNode> expected = new ArrayList<>();
        for (String body : bodies) {
            expected.add(json(body));
        }
        List<JsonNode> sent = new ArrayList<>();
        for (var request : ELASTIC.findAll(postRequestedFor(anyUrl()))) {
            assertThat(request.getUrl()).startsWith("/zeebe-*/_search?");
            assertThat(request.queryParameter("typed_keys").values()).containsExactly("true");
            sent.add(json(request.getBodyAsString()));
        }
        assertThat(sent).containsExactlyElementsOf(expected);
    }

    // HTTP

    private HttpResponse<String> send(String method, String path, String contentType, String body)
            throws IOException, InterruptedException {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + PORT + path))
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        if (contentType != null) {
            request.header("Content-Type", contentType);
        }
        return http.send(request.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> upload(String fileName, String content) throws IOException, InterruptedException {
        return upload("file", fileName, content);
    }

    private HttpResponse<String> upload(String field, String fileName, String content) throws IOException, InterruptedException {
        return send("POST", "/zeebe/upload", MULTIPART, "--XyZ\r\n"
                + "Content-Disposition: form-data; name=\"" + field + "\"; filename=\"" + fileName + "\"\r\n"
                + "Content-Type: application/octet-stream\r\n\r\n"
                + content + "\r\n--XyZ--\r\n");
    }

    private static void assertStatus(HttpResponse<String> answer, int status) {
        assertThat(answer.statusCode()).as(answer.body()).isEqualTo(status);
    }

    private static String contentType(HttpResponse<String> answer) {
        return answer.headers().firstValue("Content-Type").orElse(null);
    }

    private static void assertFailure(HttpResponse<String> answer) {
        assertStatus(answer, 500);
    }

    private static JsonNode json(String text) throws JsonProcessingException {
        return new ObjectMapper().readTree(text);
    }

    /**
     * What a DFSPID file is turned into for one tenant. The process takes its ID and name from the file name, whatever they were, and
     * the BPMN library adds the schema's default attributes when it writes the model out.
     */
    private static String rewritten(String processId, String tenant) {
        return """
                <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                    xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" expressionLanguage="http://www.w3.org/1999/XPath" id="d"
                    targetNamespace="http://bpmn.io/schema/bpmn" typeLanguage="http://www.w3.org/2001/XMLSchema">
                  <bpmn:process id="%1$s" isClosed="false" isExecutable="true" name="%1$s" processType="None">
                    <bpmn:startEvent id="start" isInterrupting="true" parallelMultiple="false">
                      <bpmn:outgoing>f1</bpmn:outgoing>
                    </bpmn:startEvent>
                    <bpmn:serviceTask completionQuantity="1" id="task" implementation="##WebService" isForCompensation="false"
                        startQuantity="1">
                      <bpmn:extensionElements><zeebe:taskDefinition type="transfer-%2$s"/></bpmn:extensionElements>
                      <bpmn:incoming>f1</bpmn:incoming>
                    </bpmn:serviceTask>
                    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="task"/>
                  </bpmn:process>
                </bpmn:definitions>
                """.formatted(processId, tenant);
    }

    private static String workflow(String processId) {
        return """
                <?xml version="1.0" encoding="UTF-8"?>
                <bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL"
                    xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="d" targetNamespace="http://bpmn.io/schema/bpmn">
                  <bpmn:process id="%s" name="%s" isExecutable="true">
                    <bpmn:startEvent id="start"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
                    <bpmn:serviceTask id="task">
                      <bpmn:extensionElements><zeebe:taskDefinition type="transfer-DFSPID"/></bpmn:extensionElements>
                      <bpmn:incoming>f1</bpmn:incoming>
                    </bpmn:serviceTask>
                    <bpmn:sequenceFlow id="f1" sourceRef="start" targetRef="task"/>
                  </bpmn:process>
                </bpmn:definitions>
                """.formatted(processId, processId);
    }
}
