package io.kestra.plugin.debezium.mongodb;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import jakarta.inject.Inject;
import jakarta.validation.Validator;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@KestraTest
class MongoConnectionValidationTest {

    @Inject
    private Validator validator;

    @Test
    void captureRequiresConnectionStringButNotHostnameOrPort() {
        Capture capture = Capture.builder()
            .connectionString(Property.ofValue("mongodb://localhost:27017"))
            .build();

        assertTrue(validator.validateProperty(capture, "connectionString").isEmpty());
        assertTrue(validator.validateProperty(capture, "hostname").isEmpty());
        assertTrue(validator.validateProperty(capture, "port").isEmpty());

        Capture missingConnectionString = Capture.builder().build();
        assertFalse(validator.validateProperty(missingConnectionString, "connectionString").isEmpty());
    }

    @Test
    void realtimeTriggerRequiresConnectionStringButNotHostnameOrPort() {
        RealtimeTrigger trigger = RealtimeTrigger.builder()
            .connectionString(Property.ofValue("mongodb://localhost:27017"))
            .build();

        assertTrue(validator.validateProperty(trigger, "connectionString").isEmpty());
        assertTrue(validator.validateProperty(trigger, "hostname").isEmpty());
        assertTrue(validator.validateProperty(trigger, "port").isEmpty());

        RealtimeTrigger missingConnectionString = RealtimeTrigger.builder().build();
        assertFalse(validator.validateProperty(missingConnectionString, "connectionString").isEmpty());
    }
}
