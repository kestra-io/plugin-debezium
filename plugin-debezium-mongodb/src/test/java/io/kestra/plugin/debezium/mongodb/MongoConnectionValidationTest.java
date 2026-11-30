package io.kestra.plugin.debezium.mongodb;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.validations.ModelValidator;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

@KestraTest
class MongoConnectionValidationTest {

    @Inject
    private ModelValidator modelValidator;

    @Test
    void captureRequiresConnectionStringButNotHostnameOrPort() {
        var capture = Capture.builder()
            .id("capture")
            .type(Capture.class.getName())
            .connectionString(Property.ofValue("mongodb://localhost:27017"))
            .build();

        assertThat(modelValidator.isValid(capture)).isEmpty();

        var missingConnectionString = Capture.builder()
            .id("capture")
            .type(Capture.class.getName())
            .build();

        assertThat(modelValidator.isValid(missingConnectionString)).isPresent();
    }

    @Test
    void realtimeTriggerRequiresConnectionStringButNotHostnameOrPort() {
        var trigger = RealtimeTrigger.builder()
            .id("realtime")
            .type(RealtimeTrigger.class.getName())
            .connectionString(Property.ofValue("mongodb://localhost:27017"))
            .build();

        assertThat(modelValidator.isValid(trigger)).isEmpty();

        var missingConnectionString = RealtimeTrigger.builder()
            .id("realtime")
            .type(RealtimeTrigger.class.getName())
            .build();

        assertThat(modelValidator.isValid(missingConnectionString)).isPresent();
    }
}
