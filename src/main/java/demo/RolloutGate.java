package demo;

import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

@Component
class RolloutGate {
    record Policy(int minNodes, long minRequests, int maxErrorBps) {}
    record Sample(String node, long requests, long errors) {}
    record NodeEvidence(String node, long requests, long errors) {}
    enum Status { DISABLED, WAITING, BLOCKED, READY }
    record Report(long batch, String releaseState, Status status, Policy policy,
                  long requests, long errors, Double errorBps, List<NodeEvidence> nodes) {}

    private static final long MAX_REQUESTS_PER_SAMPLE = 100_000_000L;
    private static final int MAX_SAMPLES = 10_000;
    private final JdbcTemplate db;

    RolloutGate(JdbcTemplate db) {
        this.db = db;
    }

    void configure(long batch, Policy policy) {
        if (policy == null) return;
        if (policy.minNodes() < 2 || policy.minNodes() > 100
                || policy.minRequests() < policy.minNodes()
                || policy.minRequests() > MAX_REQUESTS_PER_SAMPLE * MAX_SAMPLES
                || policy.maxErrorBps() < 0 || policy.maxErrorBps() > 10_000) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid telemetry gate policy");
        }
        db.update("INSERT INTO gate_policy VALUES (?, ?, ?, ?)",
            batch, policy.minNodes(), policy.minRequests(), policy.maxErrorBps());
    }

    Report report(long batch, String state) {
        List<Policy> policies = db.query("SELECT * FROM gate_policy WHERE batch=?",
            (row, index) -> new Policy(row.getInt("min_nodes"), row.getLong("min_requests"),
                row.getInt("max_error_bps")), batch);
        if (policies.isEmpty()) {
            return new Report(batch, state, Status.DISABLED, null, 0, 0, null, List.of());
        }

        Policy policy = policies.get(0);
        List<NodeEvidence> nodes = db.query("""
            SELECT node_id, SUM(request_count), SUM(error_count) FROM gate_sample
            WHERE batch=? GROUP BY node_id ORDER BY node_id
            """, (row, index) -> new NodeEvidence(row.getString(1), row.getLong(2), row.getLong(3)), batch);
        long requests = nodes.stream().mapToLong(NodeEvidence::requests).sum();
        long errors = nodes.stream().mapToLong(NodeEvidence::errors).sum();
        Status status;
        if (nodes.size() < policy.minNodes() || requests < policy.minRequests()) {
            status = Status.WAITING;
        } else if (errors * 10_000L > policy.maxErrorBps() * requests) {
            status = Status.BLOCKED;
        } else {
            status = Status.READY;
        }
        Double rate = requests == 0 ? null : (errors * 10_000.0) / requests;
        return new Report(batch, state, status, policy, requests, errors, rate, nodes);
    }

    Report record(long batch, String state, boolean current, String sampleId, Sample sample) {
        if (sample.requests() < 1 || sample.requests() > MAX_REQUESTS_PER_SAMPLE
                || sample.errors() < 0 || sample.errors() > sample.requests()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid telemetry counters");
        }

        List<Sample> previous = db.query("""
            SELECT node_id, request_count, error_count FROM gate_sample WHERE batch=? AND sample_id=?
            """, (row, index) -> new Sample(row.getString(1), row.getLong(2), row.getLong(3)), batch, sampleId);
        if (!previous.isEmpty()) {
            if (!previous.get(0).equals(sample)) {
                throw conflict("Sample ID was already used with different counters");
            }
            return report(batch, state);
        }

        Report snapshot = report(batch, state);
        if (!current || !"PILOT".equals(state) || snapshot.status() == Status.DISABLED) {
            throw conflict("Telemetry needs an active gated pilot");
        }
        Integer acknowledged = db.queryForObject("SELECT COUNT(*) FROM receipt WHERE batch=? AND node_id=?",
            Integer.class, batch, sample.node());
        if (acknowledged == 0) {
            throw conflict("Node must acknowledge the pilot before reporting");
        }
        Integer count = db.queryForObject("SELECT COUNT(*) FROM gate_sample WHERE batch=?", Integer.class, batch);
        if (count >= MAX_SAMPLES) throw conflict("Telemetry sample limit reached");
        db.update("INSERT INTO gate_sample VALUES (?, ?, ?, ?, ?)",
            batch, sampleId, sample.node(), sample.requests(), sample.errors());
        return report(batch, state);
    }

    private static ResponseStatusException conflict(String reason) {
        return new ResponseStatusException(HttpStatus.CONFLICT, reason);
    }
}
