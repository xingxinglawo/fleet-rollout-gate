package demo;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@JdbcTest
class RolloutOutboxTest {
    @Autowired JdbcTemplate db;

    @Test
    void failedPublishKeepsEventPendingUntilBrokerAcknowledges() {
        String eventId = "bbd77bd7-d947-4593-ac9e-b893602c0121";
        db.update("INSERT INTO rollout(batch,config_value,pilot_site,state) VALUES (900,'demo','A','GLOBAL')");
        db.update("INSERT INTO rollout_outbox(event_id,batch,site,kind) VALUES (?,900,'A','promoted')", eventId);

        @SuppressWarnings("unchecked")
        KafkaTemplate<String, String> transport = mock(KafkaTemplate.class);
        var redis = mock(StringRedisTemplate.class);
        CompletableFuture<SendResult<String, String>> failed =
                CompletableFuture.failedFuture(new IllegalStateException("demo broker unavailable"));
        when(transport.send(eq(RolloutEvents.TOPIC), eq("900"), anyString()))
                .thenReturn(failed)
                .thenReturn(CompletableFuture.completedFuture(null));
        var events = new RolloutEvents(db, transport, redis, new ObjectMapper(), "qa:");

        events.publishPending();
        assertEquals(Boolean.FALSE, sent(eventId));
        events.publishPending();
        assertEquals(Boolean.TRUE, sent(eventId));
        events.publishPending();
        verify(transport, times(2)).send(eq(RolloutEvents.TOPIC), eq("900"), contains(eventId));
    }

    private Boolean sent(String eventId) {
        return db.queryForObject("SELECT sent FROM rollout_outbox WHERE event_id=?", Boolean.class, eventId);
    }
}
