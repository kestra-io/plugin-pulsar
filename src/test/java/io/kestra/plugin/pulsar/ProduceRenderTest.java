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
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TypedMessageBuilder;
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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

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

    @Test
    void topicIsRenderedOnce() throws Exception {
        var builder = runWithMockedClient(Produce.builder().topic(Property.ofExpression("{{ inputs.text }}")));

        verify(builder).topic(EXPRESSION);
    }

    @Test
    void producerNameIsRenderedOnce() throws Exception {
        var builder = runWithMockedClient(task().producerName(Property.ofExpression("{{ inputs.text }}")));

        verify(builder).producerName(EXPRESSION);
    }

    @Test
    void encryptionKeyIsRenderedOnce() throws Exception {
        var builder = runWithMockedClient(task().encryptionKey(Property.ofExpression("{{ inputs.text }}")));

        verify(builder).defaultCryptoKeyReader(EXPRESSION);
    }

    @Test
    void producerPropertiesAreRenderedOnce() throws Exception {
        var builder = runWithMockedClient(
            task().producerProperties(Property.ofExpression("{\"{{ inputs.text }}\": \"{{ inputs.text }}\"}"))
        );

        verify(builder).properties(Map.of(EXPRESSION, EXPRESSION));
    }

    private static Produce.ProduceBuilder<?, ?> task() {
        return Produce.builder().topic(Property.ofValue("topic"));
    }

    // the producer settings are not all observable from a broker, so assert what reaches the producer builder
    @SuppressWarnings("unchecked")
    private ProducerBuilder<byte[]> runWithMockedClient(Produce.ProduceBuilder<?, ?> task) throws Exception {
        ProducerBuilder<byte[]> builder = mock(ProducerBuilder.class, RETURNS_SELF);
        Producer<byte[]> producer = mock(Producer.class);
        var client = mock(PulsarClient.class);
        when(client.newProducer()).thenReturn(builder);
        when(builder.create()).thenReturn(producer);
        when(producer.newMessage()).thenReturn(mock(TypedMessageBuilder.class));

        var built = task.uri(Property.ofValue(SERVICE_URL)).from(Map.of("value", "value")).build();

        try (var service = mockStatic(PulsarService.class)) {
            service.when(() -> PulsarService.client(any(), any())).thenReturn(client);
            built.run(runContextFactory.of(Map.of("inputs", Map.of("text", EXPRESSION))));
        }
        return builder;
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
