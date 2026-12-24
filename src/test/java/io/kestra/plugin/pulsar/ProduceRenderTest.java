package io.kestra.plugin.pulsar;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.junit.jupiter.api.Test;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.serializers.FileSerde;
import io.kestra.core.storages.StorageInterface;
import io.kestra.core.tenant.TenantService;
import io.kestra.core.utils.IdUtils;

import jakarta.inject.Inject;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

@KestraTest
class ProduceRenderTest {
    private static final String SERVICE_URL = "pulsar://localhost:26650";
    private static final String EXPRESSION = "{{ 7 * 7 }}";

    @Inject
    private RunContextFactory runContextFactory;

    @Inject
    private StorageInterface storageInterface;

    @Test
    void recordReadFromFileIsKeptAsText() throws Exception {
        var output = new ByteArrayOutputStream();
        FileSerde.write(output, record(EXPRESSION));
        var from = storageInterface.put(
            TenantService.MAIN_TENANT,
            null,
            URI.create("/" + IdUtils.create() + ".ion"),
            new ByteArrayInputStream(output.toByteArray())
        );

        var sent = produce(from.toString(), SerdeType.STRING, 1).getFirst();

        assertThat(sent.getKey(), is(EXPRESSION));
        assertThat(value(sent), is(EXPRESSION));
        assertThat(sent.getProperty("header"), is(EXPRESSION));
    }

    @Test
    void inlineMapIsRenderedOnce() throws Exception {
        var record = record("{{ inputs.text }}");
        record.put("value", Map.of("nested", Map.of("list", List.of("{{ inputs.text }}"))));

        var sent = produce(record, SerdeType.JSON, 1).getFirst();

        assertThat(sent.getKey(), is(EXPRESSION));
        assertThat(value(sent), is("{\"nested\":{\"list\":[\"" + EXPRESSION + "\"]}}"));
        assertThat(sent.getProperty("header"), is(EXPRESSION));
    }

    @Test
    void inlineListOfMapsIsRenderedOnce() throws Exception {
        var from = List.of(record("{{ inputs.text }}"), record("{{ inputs.text }}"));

        for (var sent : produce(from, SerdeType.STRING, 2)) {
            assertThat(sent.getKey(), is(EXPRESSION));
            assertThat(value(sent), is(EXPRESSION));
            assertThat(sent.getProperty("header"), is(EXPRESSION));
        }
    }

    private static String value(Message<byte[]> message) {
        return new String(message.getValue(), UTF_8);
    }

    // a LinkedHashMap, as `Data` returns a list starting with a `Map.of` unrendered
    private static Map<String, Object> record(String text) {
        var record = new LinkedHashMap<String, Object>();
        record.put("key", text);
        record.put("value", text);
        record.put("properties", Map.of("header", text));
        return record;
    }

    private List<Message<byte[]>> produce(Object from, SerdeType serializer, int count) throws Exception {
        var topic = "tu_" + IdUtils.create();
        var task = Produce.builder()
            .uri(Property.ofValue(SERVICE_URL))
            .serializer(Property.ofValue(serializer))
            .topic(Property.ofValue(topic))
            .from(from)
            .build();

        var output = task.run(runContextFactory.of(Map.of("inputs", Map.of("text", EXPRESSION))));
        assertThat(output.getMessagesCount(), is(count));

        try (
            var client = PulsarClient.builder().serviceUrl(SERVICE_URL).build();
            var reader = client.newReader(Schema.BYTES).topic(topic).startMessageId(MessageId.earliest).create()
        ) {
            var messages = new ArrayList<Message<byte[]>>();
            for (int i = 0; i < count; i++) {
                var message = reader.readNext(10, TimeUnit.SECONDS);
                assertThat(message, notNullValue());
                messages.add(message);
            }
            return messages;
        }
    }
}
