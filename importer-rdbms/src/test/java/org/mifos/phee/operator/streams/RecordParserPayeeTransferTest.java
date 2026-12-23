package org.mifos.phee.operator.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jayway.jsonpath.DocumentContext;
import java.lang.reflect.Field;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.util.List;
import org.mifos.phee.operator.config.TransferTransformerConfig;
import org.mifos.phee.operator.importer.JsonPathReader;
import org.mifos.phee.operator.entity.transfer.Transfer;
import org.mifos.phee.operator.entity.transfer.TransferRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;

/**
 * PHEE-519: the payee flow (PayeeQuoteTransfer) was mapped from channelRequest, which only the payer side has,
 * so every incoming transfer was stored with no amount, currency or parties. The mapping under test is the shipped one
 * (application-local.yml); the variables are shaped as a Gazelle PayeeQuoteTransfer-bluebank instance sets them.
 */
class RecordParserPayeeTransferTest {

    private static final String BPMN = "PayeeQuoteTransfer";
    private static final long INSTANCE = 2251799813693829L;
    private final Transfer transfer = new Transfer(INSTANCE);
    private RecordParser parser;

    @BeforeEach
    void setUp() throws Exception {
        List<PropertySource<?>> yaml = new YamlPropertySourceLoader().load("local", new ClassPathResource("application-local.yml"));
        TransferTransformerConfig config = new Binder(ConfigurationPropertySources.from(yaml)).bind("transfer", TransferTransformerConfig.class)
                .get();
        parser = new RecordParser();
        parser.variableRepository = RecordParserVariableOrderTest.storedVariables(java.util.Map.of());
        parser.transferTransformerConfig = config;
        parser.transferRepository = (TransferRepository) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[] { TransferRepository.class }, (proxy, method, args) -> switch (method.getName()) {
                    case "save" -> args[0];
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "TransferRepository fake";
                    default -> throw new UnsupportedOperationException(method.getName());
                });
        InFlightTransferManager manager = new InFlightTransferManager() {
            @Override
            public Transfer retrieveOrCreateTransfer(String bpmn, DocumentContext record, String processType) {
                return transfer;
            }
        };
        Field field = RecordParser.class.getDeclaredField("inFlightTransferManager");
        field.setAccessible(true);
        field.set(parser, manager);
        Field mapper = RecordParser.class.getDeclaredField("objectMapper");
        mapper.setAccessible(true);
        mapper.set(parser, new ObjectMapper());
    }

    /** {@code jsonValue} is the variable's value as Zeebe exports it: JSON text. */
    private void variable(String name, String jsonValue) throws Exception {
        String escaped = jsonValue.replace("\\", "\\\\").replace("\"", "\\\"");
        DocumentContext document = JsonPathReader.parse("""
                {"recordType":"EVENT","intent":"CREATED","valueType":"VARIABLE","timestamp":1795431473883,
                 "value":{"processInstanceKey":%d,"name":"%s","value":"%s"}}
                """.formatted(INSTANCE, name, escaped));
        parser.processVariable(document, BPMN, INSTANCE, 1L, 1795431473883L, "TRANSFER", document);
    }

    @Test
    void anIncomingTransferGetsItsAmountCurrencyAndParties() throws Exception {
        // the connector stores the quote request as a JSON string
        String quote = "{\"payer\":{\"partyIdInfo\":{\"partyIdType\":\"MSISDN\",\"partyIdentifier\":\"0413356886\",\"fspId\":\"greenbank\"}},"
                + "\"payee\":{\"partyIdInfo\":{\"partyIdType\":\"MSISDN\",\"partyIdentifier\":\"0495822412\",\"fspId\":\"bluebank\"}},"
                + "\"amount\":{\"amount\":\"16\",\"currency\":\"USD\"}}";
        variable("quoteSwitchRequest", "\"" + quote.replace("\\", "\\\\").replace("\"", "\\\"") + "\"");

        assertEquals(0, transfer.getAmount().compareTo(new BigDecimal("16")), "amount " + transfer.getAmount());
        assertEquals("USD", transfer.getCurrency());
        assertEquals("MSISDN", transfer.getPayerPartyIdType());
        assertEquals("0413356886", transfer.getPayerPartyId());
        assertEquals("greenbank", transfer.getPayerDfspId());
        assertEquals("MSISDN", transfer.getPayeePartyIdType());
        assertEquals("0495822412", transfer.getPayeePartyId());
        assertEquals("bluebank", transfer.getPayeeDfspId());
    }

    /**
     * The amount reaches the entity exactly, from the quote request's string. (The transfers.AMOUNT column still rounds
     * decimals: that's PHEE-530.)
     */
    @Test
    void aLargeDecimalAmountReachesTheEntityExactly() throws Exception {
        String quote = "{\"payer\":{\"partyIdInfo\":{\"partyIdType\":\"MSISDN\",\"partyIdentifier\":\"1\",\"fspId\":\"greenbank\"}},"
                + "\"payee\":{\"partyIdInfo\":{\"partyIdType\":\"MSISDN\",\"partyIdentifier\":\"2\",\"fspId\":\"bluebank\"}},"
                + "\"amount\":{\"amount\":\"12345678901234.5678\",\"currency\":\"USD\"}}";
        variable("quoteSwitchRequest", "\"" + quote.replace("\\", "\\\\").replace("\"", "\\\"") + "\"");

        assertEquals(0, transfer.getAmount().compareTo(new BigDecimal("12345678901234.5678")), "amount " + transfer.getAmount());
    }

    @Test
    void noPayeeFlowEntryReadsChannelRequest() {
        List<TransferTransformerConfig.Flow> payee = parser.transferTransformerConfig.getFlows().stream()
                .filter(flow -> BPMN.equals(flow.getName())).toList();
        assertFalse(payee.isEmpty());
        assertTrue(payee.stream().flatMap(flow -> flow.getTransformers().stream())
                .noneMatch(t -> "channelRequest".equals(t.getVariableName())));
    }

    @Test
    void theMinimalMockTransactionRequestFlowStoresTheExternalId() {
        assertTrue(parser.transferTransformerConfig.findFlow("minimal_mock_transfer_request").orElseThrow().getTransformers().stream()
                .anyMatch(t -> "externalId".equals(t.getField()) && "externalId".equals(t.getVariableName())));
    }
}
