package com.kafkalab;

import com.kafkalab.events.OrderCreatedAvro;
import com.kafkalab.events.OrderCreatedV1;
import com.kafkalab.events.OrderEvents;
import com.kafkalab.loyalty.LoyaltyApplication;
import com.kafkalab.orders.OrdersApplication;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.http.HttpStatus;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.RestClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.net.http.HttpClient;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class OrdersLoyaltyIT {
    private static final Duration WAIT = Duration.ofSeconds(30);
    private static final TopicPartition PARTITION = new TopicPartition(OrderEvents.TOPIC, 0);
    private static final String LOYALTY_GROUP = "loyalty-v1";

    @Container
    private static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:17");

    @Container
    private static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.4.0");

    private ServletWebServerApplicationContext ordersContext;
    private ServletWebServerApplicationContext loyaltyContext;
    private RestClient orders;
    private RestClient loyalty;
    private JdbcClient jdbc;
    private Admin admin;

    @BeforeAll
    void startServices() {
        ordersContext = start(OrdersApplication.class, "orders");
        loyaltyContext = start(LoyaltyApplication.class, "loyalty");
        orders = restClient(ordersContext);
        loyalty = restClient(loyaltyContext);
        jdbc = ordersContext.getBean(JdbcClient.class);
        admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()));
    }

    @AfterAll
    void stopServices() {
        if (admin != null) {
            admin.close(Duration.ofSeconds(3));
        }
        if (loyaltyContext != null) {
            loyaltyContext.close();
        }
        if (ordersContext != null) {
            ordersContext.close();
        }
    }

    @Test
    void decodesAvroAndCreditsEachEventOnlyOnce() throws Exception {
        UUID customerId = UUID.randomUUID();
        assertThat(points(customerId)).isEqualTo(new CustomerPoints(customerId, 0));

        try (var reader = readFromEnd()) {
            UUID firstOrder = placeOrder(customerId);
            var original = readEvents(reader, 1).getFirst();
            OrderCreatedV1 event = OrderCreatedAvro.decode(original.value());
            assertThat(original.value()).startsWith((byte) 0xC3, (byte) 0x01);
            assertThat(event.getOrderId()).isEqualTo(firstOrder);
            assertThat(event.getCustomerId()).isEqualTo(customerId);
            assertThat(event.getTotalCents()).isEqualTo(1250);
            assertThat(event.getOccurredAt()).isNotNull();
            assertThat(original.key()).isEqualTo(event.getEventId().toString());

            awaitCommit(original.offset());
            assertThat(points(customerId)).isEqualTo(new CustomerPoints(customerId, 12));
            long duplicateOffset = publishEvent(original.key(), original.value());
            assertThat(duplicateOffset).isGreaterThan(original.offset());
            awaitCommit(duplicateOffset);
            assertThat(points(customerId).points()).isEqualTo(12);
            assertThat(inboxEntries(event.getEventId())).isEqualTo(1);

            UUID secondOrder = placeOrder(customerId);
            assertThat(secondOrder).isNotEqualTo(firstOrder);
            await().atMost(WAIT).untilAsserted(() -> assertThat(points(customerId).points()).isEqualTo(24));
            awaitPublished(firstOrder);
            awaitPublished(secondOrder);
        }
    }

    @Test
    void consumesAnAvroEventPublishedBeforeThePackageRename() throws Exception {
        // Serialized by the original v1 writer before changing the namespace.
        byte[] payload = Base64.getDecoder().decode(
                "wwG9HbpmPMU1LkgxMTExMTExMS0xMTExLTQxMTEtODExMS0xMTExMTExMTExMTFI"
                + "MjIyMjIyMjItMjIyMi00MjIyLTgyMjItMjIyMjIyMjIyMjIySDMzMzMzMzMzLTMz"
                + "MzMtNDMzMy04MzMzLTMzMzMzMzMzMzMzM8QTgIiz2Mpo");
        UUID eventId = UUID.fromString("11111111-1111-4111-8111-111111111111");
        UUID customerId = UUID.fromString("33333333-3333-4333-8333-333333333333");

        OrderCreatedV1 event = OrderCreatedAvro.decode(payload);
        assertThat(event.getEventId()).isEqualTo(eventId);
        assertThat(event.getOrderId()).isEqualTo(UUID.fromString("22222222-2222-4222-8222-222222222222"));
        assertThat(event.getCustomerId()).isEqualTo(customerId);
        assertThat(event.getTotalCents()).isEqualTo(1250);
        assertThat(event.getOccurredAt()).isEqualTo(Instant.parse("2026-12-08T12:00:00Z"));

        long offset = publishEvent(eventId.toString(), payload);
        awaitCommit(offset);
        assertThat(points(customerId).points()).isEqualTo(12);
        assertThat(inboxEntries(eventId)).isEqualTo(1);
    }

    @Test
    void rollsBackTheOrderWhenTheOutboxInsertFails() {
        UUID customerId = UUID.randomUUID();
        long outboxBefore = jdbc.sql("SELECT count(*) FROM sales.outbox").query(Long.class).single();

        jdbc.sql("""
                ALTER TABLE sales.outbox
                ADD CONSTRAINT it_reject_insert CHECK (false) NOT VALID
                """).update();
        try {
            assertThatThrownBy(() -> placeOrder(customerId))
                    .isInstanceOf(HttpServerErrorException.InternalServerError.class);
            assertThat(jdbc.sql("SELECT count(*) FROM sales.orders WHERE customer_id = :customerId")
                    .param("customerId", customerId)
                    .query(Long.class).single()).isZero();
            assertThat(jdbc.sql("SELECT count(*) FROM sales.outbox").query(Long.class).single())
                    .isEqualTo(outboxBefore);
        } finally {
            jdbc.sql("ALTER TABLE sales.outbox DROP CONSTRAINT it_reject_insert").update();
        }
    }

    @Test
    void republishesTheSameBytesWhenMarkingTheOutboxFails() throws Exception {
        UUID customerId = UUID.randomUUID();
        UUID orderId;

        try (var reader = readFromEnd()) {
            jdbc.sql("""
                    ALTER TABLE sales.outbox ADD CONSTRAINT it_reject_publication
                    CHECK (published_at IS NULL) NOT VALID
                    """).update();
            try {
                orderId = placeOrder(customerId);
                var records = readEvents(reader, 2);
                var first = records.get(0);
                var retry = records.get(1);
                var event = OrderCreatedAvro.decode(first.value());
                assertThat(event.getOrderId()).isEqualTo(orderId);
                assertThat(retry.offset()).isGreaterThan(first.offset());
                assertThat(retry.key()).isEqualTo(first.key());
                assertThat(retry.value()).isEqualTo(first.value());
                assertThat(isPublished(orderId)).isFalse();

                awaitCommit(retry.offset());
                assertThat(points(customerId).points()).isEqualTo(12);
                assertThat(inboxEntries(event.getEventId())).isEqualTo(1);
            } finally {
                jdbc.sql("ALTER TABLE sales.outbox DROP CONSTRAINT it_reject_publication").update();
            }
        }

        awaitPublished(orderId);
        assertThat(points(customerId).points()).isEqualTo(12);
    }

    @Test
    void rollsBackTheInboxAndRetriesBeforeCommittingTheOffset() throws Exception {
        UUID customerId = UUID.randomUUID();

        try (var reader = readFromEnd()) {
            jdbc.sql("CREATE SEQUENCE loyalty.it_points_attempts").update();
            jdbc.sql("""
                    CREATE FUNCTION loyalty.it_fail_points() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        PERFORM nextval('loyalty.it_points_attempts');
                        RAISE EXCEPTION 'forced failure before writing points';
                    END;
                    $$
                    """).update();
            jdbc.sql("""
                    CREATE TRIGGER it_fail_points BEFORE INSERT ON loyalty.customer_points
                    FOR EACH ROW WHEN (NEW.customer_id = '%s'::uuid)
                    EXECUTE FUNCTION loyalty.it_fail_points()
                    """.formatted(customerId)).update();

            ConsumerRecord<String, byte[]> record;
            UUID eventId;
            try {
                UUID orderId = placeOrder(customerId);
                record = readEvents(reader, 1).getFirst();
                var event = OrderCreatedAvro.decode(record.value());
                assertThat(event.getOrderId()).isEqualTo(orderId);
                eventId = event.getEventId();

                // The sequence survives rollbacks, so a second attempt proves the first reached the points write.
                await().atMost(WAIT).untilAsserted(() ->
                        assertThat(jdbc.sql("SELECT last_value FROM loyalty.it_points_attempts")
                                .query(Long.class).single()).isGreaterThanOrEqualTo(2));
                assertThat(inboxEntries(eventId)).isZero();
                assertThat(points(customerId).points()).isZero();
                assertThat(committedOffset()).isLessThanOrEqualTo(record.offset());
            } finally {
                jdbc.sql("DROP TRIGGER it_fail_points ON loyalty.customer_points").update();
                jdbc.sql("DROP FUNCTION loyalty.it_fail_points()").update();
                jdbc.sql("DROP SEQUENCE loyalty.it_points_attempts").update();
            }

            awaitCommit(record.offset());
            awaitPublished(OrderCreatedAvro.decode(record.value()).getOrderId());
            assertThat(inboxEntries(eventId)).isEqualTo(1);
            assertThat(points(customerId).points()).isEqualTo(12);
        }
    }

    private ServletWebServerApplicationContext start(Class<?> application, String config) {
        return (ServletWebServerApplicationContext) SpringApplication.run(application,
                "--spring.config.name=" + config,
                "--server.port=0",
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword(),
                "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers());
    }

    private RestClient restClient(ServletWebServerApplicationContext context) {
        var client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        var requestFactory = new JdkClientHttpRequestFactory(client);
        requestFactory.setReadTimeout(Duration.ofSeconds(10));
        return RestClient.builder()
                .baseUrl("http://127.0.0.1:" + context.getWebServer().getPort())
                .requestFactory(requestFactory)
                .build();
    }

    private UUID placeOrder(UUID customerId) {
        var response = orders.post().uri("/orders").body(new OrderRequest(customerId, 1250))
                .retrieve().toEntity(OrderResponse.class);
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        return response.getBody().orderId();
    }

    private CustomerPoints points(UUID customerId) {
        return loyalty.get().uri("/customers/{customerId}/points", customerId)
                .retrieve().body(CustomerPoints.class);
    }

    private KafkaConsumer<String, byte[]> readFromEnd() {
        var consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false),
                new StringDeserializer(), new ByteArrayDeserializer());
        consumer.assign(List.of(PARTITION));
        consumer.seekToEnd(List.of(PARTITION));
        consumer.position(PARTITION, WAIT);
        return consumer;
    }

    private List<ConsumerRecord<String, byte[]>> readEvents(KafkaConsumer<String, byte[]> consumer, int minimum) {
        var events = new ArrayList<ConsumerRecord<String, byte[]>>();
        await().pollInSameThread().atMost(WAIT).until(() -> {
            events.addAll(consumer.poll(Duration.ofMillis(200)).records(PARTITION));
            return events.size() >= minimum;
        });
        return events;
    }

    private long publishEvent(String key, byte[] payload) throws Exception {
        try (var producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()),
                new StringSerializer(), new ByteArraySerializer())) {
            return producer.send(new ProducerRecord<>(OrderEvents.TOPIC, key, payload))
                    .get(10, TimeUnit.SECONDS).offset();
        }
    }

    private void awaitCommit(long consumedOffset) {
        await().atMost(WAIT).untilAsserted(() -> assertThat(committedOffset()).isGreaterThan(consumedOffset));
    }

    private long committedOffset() throws Exception {
        OffsetAndMetadata offset = admin.listConsumerGroupOffsets(LOYALTY_GROUP)
                .partitionsToOffsetAndMetadata()
                .get(5, TimeUnit.SECONDS)
                .get(PARTITION);
        return offset == null ? -1 : offset.offset();
    }

    private long inboxEntries(UUID eventId) {
        return jdbc.sql("SELECT count(*) FROM loyalty.inbox WHERE event_id = :eventId")
                .param("eventId", eventId)
                .query(Long.class).single();
    }

    private void awaitPublished(UUID orderId) {
        await().atMost(WAIT).untilAsserted(() -> assertThat(isPublished(orderId)).isTrue());
    }

    private boolean isPublished(UUID orderId) {
        return jdbc.sql("SELECT published_at IS NOT NULL FROM sales.outbox WHERE order_id = :orderId")
                .param("orderId", orderId)
                .query(Boolean.class).single();
    }

    private record OrderRequest(UUID customerId, long totalCents) {
    }

    private record OrderResponse(UUID orderId) {
    }

    private record CustomerPoints(UUID customerId, long points) {
    }
}
