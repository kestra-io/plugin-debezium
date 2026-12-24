package io.kestra.plugin.debezium.mysql;

import java.io.ByteArrayOutputStream;
import java.io.ObjectOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;

// properties() builds the config before any database connection, so this needs no running MySQL.
@KestraTest
class PropertiesRenderingTest {

    private static final String LITERAL = "{{ 7 * 7 }}";

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void givenInlineMap_whenValueResolvesToAnExpression_thenItStaysText() throws Exception {
        var props = properties("""
            {"custom.value": "{{ inputs.value }}", "custom.mixed": "a-{{ inputs.value }}", "max.batch.size": 100}
            """, Map.of("value", LITERAL));

        assertThat(props.getProperty("custom.value"), is(LITERAL));
        assertThat(props.getProperty("custom.mixed"), is("a-" + LITERAL));
        assertThat(props.getProperty("max.batch.size"), is("100"));
    }

    @Test
    void givenInlineMap_whenKeyResolvesToAnExpression_thenTheKeyStaysText() throws Exception {
        var props = properties("""
            {"{{ inputs.key }}": "set"}
            """, Map.of("key", "{{ 'custom.other' }}"));

        assertThat(props.getProperty("{{ 'custom.other' }}"), is("set"));
        assertThat(props.getProperty("custom.other"), nullValue());
    }

    @Test
    void givenInlineMap_whenKeyResolvesToADeniedKey_thenItIsRejected() {
        var exception = assertThrows(
            IllegalArgumentException.class,
            () -> properties("""
                {"{{ inputs.key }}": "com.example.Connector"}
                """, Map.of("key", "connector.class"))
        );

        assertThat(exception.getMessage(), containsString("connector.class"));
    }

    @Test
    void givenWholeMapExpression_whenEntriesHoldExpressions_thenTheyStayText() throws Exception {
        var props = properties("{{ inputs.props }}", Map.of("props", Map.of("custom.value", LITERAL)));
        assertThat(props.getProperty("custom.value"), is(LITERAL));

        props = properties("{{ inputs.props }}", Map.of("props", Map.of(LITERAL, "set")));
        assertThat(props.getProperty(LITERAL), is("set"));
        assertThat(props.getProperty("49"), nullValue());
    }

    @Test
    void givenNameAndTopicPrefix_whenResolvedToExpressions_thenIdentityMatchesTheProperties() throws Exception {
        var task = task("""
            {"name": "{{ inputs.value }}", "topic.prefix": "{{ inputs.value }}"}
            """);
        var runContext = runContext(task, Map.of("value", LITERAL));
        var workingDir = runContext.workingDir().path();
        var props = task.properties(runContext, workingDir.resolve("offsets.dat"), workingDir.resolve("dbhistory.dat"));

        assertThat(props.getProperty("name"), is(LITERAL));
        assertThat(props.getProperty("topic.prefix"), is(LITERAL));
        // the offset lookup must use the very same name and topic.prefix as the connector config
        assertThat(task.hasLegacyOffsets(runContext, offsets(LITERAL, LITERAL)), is(true));
    }

    private static byte[] offsets(String name, String topicPrefix) throws Exception {
        var map = new HashMap<byte[], byte[]>();
        map.put(("[\"" + name + "\",{\"server\":\"" + topicPrefix + "\"}]").getBytes(StandardCharsets.UTF_8), new byte[0]);

        var bytes = new ByteArrayOutputStream();
        try (var output = new ObjectOutputStream(bytes)) {
            output.writeObject(map);
        }
        return bytes.toByteArray();
    }

    private static Capture task(String properties) {
        return Capture.builder()
            .id(IdUtils.create())
            .type(Capture.class.getName())
            .serverId(Property.ofValue("123456789"))
            .hostname(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue("63306"))
            .username(Property.ofValue("root"))
            .password(Property.ofValue("mysql_passwd"))
            .properties(Property.ofExpression(properties))
            .build();
    }

    private RunContext runContext(Capture task, Map<String, Object> inputs) {
        return TestsUtils.mockRunContext(runContextFactory, task, inputs);
    }

    private Properties properties(String properties, Map<String, Object> inputs) throws Exception {
        var task = task(properties);
        var runContext = runContext(task, inputs);
        var workingDir = runContext.workingDir().path();
        return task.properties(runContext, workingDir.resolve("offsets.dat"), workingDir.resolve("dbhistory.dat"));
    }
}
