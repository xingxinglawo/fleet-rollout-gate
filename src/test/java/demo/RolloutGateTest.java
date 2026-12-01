package demo;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
    "spring.datasource.url=jdbc:h2:mem:rollout-gate;MODE=MySQL;DB_CLOSE_DELAY=-1",
    "rollout.events.enabled=false"
})
@AutoConfigureMockMvc
class RolloutGateTest {
    @Autowired MockMvc mvc;
    @Autowired JdbcTemplate db;
    @Autowired ObjectMapper json;

    @BeforeEach
    void reset() {
        db.update("UPDATE rollout_head SET current_batch=NULL");
        for (String table : new String[]{"gate_sample", "gate_policy", "rollout_outbox", "receipt", "rollout"}) {
            db.update("DELETE FROM " + table);
        }
    }

    @Test
    void pilotNeedsEvidenceAndAcceptsExactErrorBudget() throws Exception {
        long batch = start();
        ack(batch, "A");
        ack(batch, "B");
        promote(batch).andExpect(status().isConflict());
        sample(batch, "S-1", "A", 50, 1).andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("WAITING"));
        promote(batch).andExpect(status().isConflict());
        sample(batch, "S-2", "B", 50, 1).andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("READY"))
            .andExpect(jsonPath("$.errorBps").value(200.0));
        assertEquals(0, eventCount(batch));
        promote(batch).andExpect(status().isOk()).andExpect(jsonPath("$.state").value("GLOBAL"));
        assertEquals(1, eventCount(batch));
        sample(batch, "S-2", "B", 50, 1).andExpect(status().isOk())
            .andExpect(jsonPath("$.requests").value(100));
        sample(batch, "S-3", "B", 10, 0).andExpect(status().isConflict());
    }

    @Test
    void badSampleBlocksPromotionAndAdditionalEvidenceCanRecover() throws Exception {
        long batch = start();
        ack(batch, "A");
        ack(batch, "B");
        sample(batch, "HIGH", "A", 50, 3).andExpect(status().isOk());
        sample(batch, "FOLLOW", "B", 50, 0).andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("BLOCKED"));
        promote(batch).andExpect(status().isConflict());
        assertEquals(0, eventCount(batch));
        sample(batch, "RECOVERY", "B", 50, 0).andExpect(status().isOk())
            .andExpect(jsonPath("$.status").value("READY"));
        mvc.perform(get("/rollout/{batch}/gate", batch)).andExpect(status().isOk())
            .andExpect(jsonPath("$.nodes[1].requests").value(100));
        promote(batch).andExpect(status().isOk());
    }

    @Test
    void rejectsConflictingDuplicateUnacknowledgedAndImpossibleSamples() throws Exception {
        long batch = start();
        sample(batch, "S", "A", 10, 0).andExpect(status().isConflict());
        ack(batch, "A");
        sample(batch, "S", "A", 10, 11).andExpect(status().isBadRequest());
        sample(batch, "S", "A", 10, 1).andExpect(status().isOk());
        sample(batch, "S", "A", 10, 1).andExpect(status().isOk())
            .andExpect(jsonPath("$.requests").value(10));
        sample(batch, "S", "A", 10, 0).andExpect(status().isConflict());
        mvc.perform(get("/rollout/{batch}/gate", batch + 9999)).andExpect(status().isNotFound());
    }

    @Test
    void invalidGateRollsBackCreation() throws Exception {
        mvc.perform(post("/rollout").contentType("application/json")
            .content("""
                {"value":"v12","pilotSite":"SZ","gate":{"minNodes":1,"minRequests":100,"maxErrorBps":200}}
                """)).andExpect(status().isBadRequest());
        assertEquals(0, db.queryForObject("SELECT COUNT(*) FROM rollout", Integer.class));
    }

    private int eventCount(long batch) {
        return db.queryForObject("SELECT COUNT(*) FROM rollout_outbox WHERE batch=?", Integer.class, batch);
    }

    private long start() throws Exception {
        var result = mvc.perform(post("/rollout").contentType("application/json")
            .content("""
                {"value":"v12","pilotSite":"SZ","gate":{"minNodes":2,"minRequests":100,"maxErrorBps":200}}
                """)).andExpect(status().isCreated()).andReturn();
        return json.readTree(result.getResponse().getContentAsString()).path("batch").asLong();
    }

    private void ack(long batch, String node) throws Exception {
        mvc.perform(put("/rollout/{batch}/receipt", batch).contentType("application/json")
            .content(json.writeValueAsString(new RolloutController.Receipt(node, "SZ"))))
            .andExpect(status().isNoContent());
    }

    private ResultActions sample(long batch, String id, String node, long calls, long errors) throws Exception {
        return mvc.perform(put("/rollout/{batch}/telemetry/{sampleId}", batch, id).contentType("application/json")
            .content(json.writeValueAsString(new RolloutGate.Sample(node, calls, errors))));
    }

    private ResultActions promote(long batch) throws Exception {
        return mvc.perform(post("/rollout/{batch}/promote", batch));
    }
}
