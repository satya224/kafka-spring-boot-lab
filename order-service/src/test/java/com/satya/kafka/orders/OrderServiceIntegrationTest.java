package com.satya.kafka.orders;

import com.satya.kafka.orders.model.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@DirtiesContext
@EmbeddedKafka(partitions = 3, topics = "orders.created")
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"
})
class OrderServiceIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private EmbeddedKafkaBroker embeddedKafka;

    @Test
    void shouldPublishOrderCreatedEventToEmbeddedKafka() throws Exception {
        mockMvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "customerName": "Satya Prakash",
                                  "restaurantName": "Biryani House",
                                  "item": "Chicken Biryani",
                                  "amount": 349.00
                                }
                                """))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.orderId").exists())
                .andExpect(jsonPath("$.status").value("CREATED"));

        var consumerProps = KafkaTestUtils.consumerProps(embeddedKafka, "test-order-verifier", true);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        consumerProps.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, OrderEvent.class.getName());

        try (var consumer = new DefaultKafkaConsumerFactory<>(
                consumerProps,
                new StringDeserializer(),
                new JacksonJsonDeserializer<>(OrderEvent.class)
        ).createConsumer()) {
            consumer.subscribe(List.of("orders.created"));
            var record = KafkaTestUtils.getSingleRecord(consumer, "orders.created", Duration.ofSeconds(10));

            assertThat(record.key()).startsWith("ORD-");
            assertThat(record.value().customerName()).isEqualTo("Satya Prakash");
            assertThat(record.value().item()).isEqualTo("Chicken Biryani");
            assertThat(record.value().status()).isEqualTo("CREATED");
        }
    }
}
