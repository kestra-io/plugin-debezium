package io.kestra.plugin.debezium.postgres;

import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.util.Map;
import java.util.Properties;

import org.bouncycastle.openssl.jcajce.JcaPEMWriter;
import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;

import jakarta.inject.Inject;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

// Only builds the connector config, so this needs no running PostgreSQL.
@KestraTest
class SslKeyRenderingTest {

    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void givenSslKeyResolvingToTextWithAnExpression_thenTheKeyIsNotRenderedAgain() throws Exception {
        var generator = KeyPairGenerator.getInstance("RSA");
        generator.initialize(2048);
        var privateKey = generator.generateKeyPair().getPrivate();
        var pem = new StringWriter();
        try (var writer = new JcaPEMWriter(pem)) {
            writer.writeObject(privateKey);
        }

        var task = Capture.builder()
            .id(IdUtils.create())
            .type(Capture.class.getName())
            .hostname(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue("5432"))
            .database(Property.ofValue("postgres"))
            .slotName(Property.ofValue("kestra_slot"))
            .sslKey(Property.ofExpression("{{ inputs.key }}"))
            .sslKeyPassword(Property.ofValue("unused"))
            .build();
        // the PEM parser skips any text before the BEGIN line, so it can carry a literal expression
        var runContext = TestsUtils.mockRunContext(runContextFactory, task, Map.of("key", "{{ notAVariable }}\n" + pem));

        var properties = new Properties();
        PostgresService.handleProperties(properties, runContext, task);

        assertThat(Files.readAllBytes(Path.of(properties.getProperty("database.sslkey"))), is(privateKey.getEncoded()));
    }
}
