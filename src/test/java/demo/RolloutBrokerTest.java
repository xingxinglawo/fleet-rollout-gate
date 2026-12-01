package demo;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest(properties = {
    "rollout.events.enabled=true",
    "spring.datasource.url=jdbc:h2:mem:rollout_broker;MODE=MySQL;DB_CLOSE_DELAY=-1",
    "spring.kafka.listener.missing-topics-fatal=true"
})
@AutoConfigureMockMvc
@EmbeddedKafka(partitions = 1, topics = RolloutEvents.TOPIC, bootstrapServersProperty = "spring.kafka.bootstrap-servers")
@EnabledIfEnvironmentVariable(named = "RUN_BROKER_TESTS", matches = "true")
class RolloutBrokerTest {
    private static final String PREFIX = "rollout-it:" + UUID.randomUUID() + ":";

    @Autowired MockMvc http;
    @Autowired ObjectMapper json;
    @Autowired JdbcTemplate db;
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired StringRedisTemplate redis;

    @DynamicPropertySource
    static void namespace(DynamicPropertyRegistry properties) {
        properties.add("rollout.events.prefix", () -> PREFIX);
    }

    void receipt(long batch, String node) throws Exception {
        http.perform(put("/rollout/" + batch + "/receipt").contentType("application/json")
                .content("{\"node\":\"" + node + "\",\"site\":\"A\"}"))
            .andExpect(status().isNoContent());
    }

    String awaitDelivery(long batch, String kind) {
        String eventId = db.queryForObject("SELECT event_id FROM rollout_outbox WHERE batch=? AND kind=?",
                String.class, batch, kind);
        await().atMost(Duration.ofSeconds(35)).untilAsserted(() -> {
            assertEquals(Boolean.TRUE, db.queryForObject(
                    "SELECT sent FROM rollout_outbox WHERE event_id=?", Boolean.class, eventId));
            assertNotNull(redis.opsForValue().get(PREFIX + eventId));
        });
        return redis.opsForValue().get(PREFIX + eventId);
    }

    @Test
    void promotionRollbackAndDuplicateTravelThroughKafkaAndRedis() throws Exception {
        String body = http.perform(post("/rollout").contentType("application/json")
                .content("""
                    {"value":"sample_every_20s","pilotSite":"A",
                     "gate":{"minNodes":2,"minRequests":100,"maxErrorBps":200}}
                    """))
            .andExpect(status().isCreated()).andReturn().getResponse().getContentAsString();
        long batch = json.readTree(body).get("batch").asLong();

        receipt(batch, "N1");
        http.perform(post("/rollout/" + batch + "/promote")).andExpect(status().isConflict());
        assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM rollout_outbox WHERE batch=?",
                Integer.class, batch));
        receipt(batch, "N2");
        http.perform(post("/rollout/" + batch + "/promote")).andExpect(status().isConflict());
        for (String node : new String[]{"N1", "N2"}) {
            http.perform(put("/rollout/{batch}/telemetry/{sampleId}", batch, "S-" + node)
                    .contentType("application/json")
                    .content(json.writeValueAsString(new RolloutGate.Sample(node, 50, 1))))
                    .andExpect(status().isOk());
        }
        http.perform(post("/rollout/" + batch + "/promote")).andExpect(status().isOk());

        String first = awaitDelivery(batch, "promoted");
        String eventId = json.readTree(first).path("event").path("eventId").asText();
        assertEquals(UUID.fromString(eventId).toString(), eventId);
        var duplicate = new RolloutEvents.Event(eventId, batch, "A", "promoted");
        kafka.send(RolloutEvents.TOPIC, Long.toString(batch), json.writeValueAsString(duplicate))
                .get(10, TimeUnit.SECONDS);

        http.perform(post("/rollout/" + batch + "/revoke")).andExpect(status().isOk());
        awaitDelivery(batch, "revoked");
        assertEquals(first, redis.opsForValue().get(PREFIX + eventId));
        assertTrue(redis.getExpire(PREFIX + eventId) > 0);
        http.perform(get("/rollout/" + batch + "/delivery"))
            .andExpect(status().isOk())
            .andExpect(jsonPath("$.events.length()").value(2))
            .andExpect(jsonPath("$.events[0].kafka").value("published"))
            .andExpect(jsonPath("$.events[1].redis").value("received"));
    }
}
