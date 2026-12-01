package demo;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.util.backoff.FixedBackOff;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnProperty(name = "rollout.events.enabled", havingValue = "true")
class RolloutMessagingConfiguration {
    @Bean
    NewTopic rolloutTopic() {
        return TopicBuilder.name(RolloutEvents.TOPIC).partitions(1).replicas(1).build();
    }

    @Bean
    DefaultErrorHandler rolloutConsumerRetry() {
        var handler = new DefaultErrorHandler(new FixedBackOff(750, FixedBackOff.UNLIMITED_ATTEMPTS));
        handler.addNotRetryableExceptions(IllegalArgumentException.class);
        return handler;
    }
}

@RestController
@ConditionalOnProperty(name = "rollout.events.enabled", havingValue = "true")
class RolloutEvents {
    static final String TOPIC = "device-rollout.v1";
    private static final Logger log = LoggerFactory.getLogger(RolloutEvents.class);

    record Event(String eventId, long batch, String site, String kind) {}
    record Delivery(String eventId, String kind, String kafka, String redis) {}
    record Pending(long sequence, Event event) {}
    record PublishedEvent(String eventId, String kind, boolean sent) {}

    private final JdbcTemplate db;
    private final KafkaTemplate<String, String> kafka;
    private final StringRedisTemplate redis;
    private final ObjectMapper json;
    private final String prefix;

    RolloutEvents(JdbcTemplate db, KafkaTemplate<String, String> kafka, StringRedisTemplate redis,
                  ObjectMapper json, @Value("${rollout.events.prefix}") String prefix) {
        this.db = db;
        this.kafka = kafka;
        this.redis = redis;
        this.json = json;
        this.prefix = prefix;
    }

    @Scheduled(fixedDelay = 500)
    void publishPending() {
        var pending = db.query("""
            SELECT sequence_no,event_id,batch,site,kind FROM rollout_outbox
            WHERE sent=FALSE ORDER BY sequence_no LIMIT 20
            """, (row, index) -> new Pending(row.getLong(1),
                    new Event(row.getString(2), row.getLong(3), row.getString(4), row.getString(5))));
        for (Pending item : pending) {
            try {
                Event event = item.event();
                kafka.send(TOPIC, Long.toString(event.batch()), json.writeValueAsString(event))
                        .get(5, TimeUnit.SECONDS);
                db.update("UPDATE rollout_outbox SET sent=TRUE WHERE sequence_no=?", item.sequence());
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException | TimeoutException | JsonProcessingException | RuntimeException error) {
                log.warn("Outbox entry {} remains pending: {}", item.sequence(), error.getClass().getSimpleName());
                return;
            }
        }
    }

    @KafkaListener(topics = TOPIC, groupId = "device-rollout-receipts-v1")
    void rememberReceipt(String body) {
        final Event event;
        try {
            event = json.readValue(body, Event.class);
        } catch (JsonProcessingException error) {
            throw new IllegalArgumentException("Expected an outbox event", error);
        }
        if (event == null || event.batch() <= 0 || event.site() == null
                || !event.site().matches("[A-Z0-9-]{1,24}")
                || !("promoted".equals(event.kind()) || "revoked".equals(event.kind()))
                || event.eventId() == null || !UUID.fromString(event.eventId()).toString().equals(event.eventId())) {
            throw new IllegalArgumentException("Invalid outbox event fields");
        }
        try {
            String marker = json.writeValueAsString(Map.of(
                    "event", event, "firstSeen", Instant.now().toString()));
            redis.opsForValue().setIfAbsent(prefix + event.eventId(), marker, Duration.ofHours(24));
        } catch (JsonProcessingException error) {
            throw new IllegalArgumentException("Could not encode receipt", error);
        }
    }

    @GetMapping("/rollout/{batch}/delivery")
    public Map<String, Object> delivery(@PathVariable long batch) {
        var events = db.query("""
            SELECT event_id,kind,sent FROM rollout_outbox
            WHERE batch=? ORDER BY sequence_no
            """, (row, index) -> new PublishedEvent(row.getString(1), row.getString(2), row.getBoolean(3)), batch);
        if (events.isEmpty()) {
            Integer found = db.queryForObject("SELECT COUNT(*) FROM rollout WHERE batch=?", Integer.class, batch);
            if (found == null || found == 0)
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown batch");
        }
        var statuses = events.stream().map(event -> new Delivery(event.eventId(), event.kind(),
                event.sent() ? "published" : "pending", receiptStatus(event.eventId()))).toList();
        return Map.of("batch", batch, "events", statuses);
    }

    private String receiptStatus(String eventId) {
        try {
            return Boolean.TRUE.equals(redis.hasKey(prefix + eventId)) ? "received" : "pending";
        } catch (DataAccessException error) {
            return "unavailable";
        }
    }
}
