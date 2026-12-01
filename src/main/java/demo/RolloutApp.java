package demo;

import java.sql.Statement;
import java.util.UUID;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@SpringBootApplication
public class RolloutApp {
    public static void main(String[] args) { SpringApplication.run(RolloutApp.class,args); }
}

@RestController
@RequestMapping("/rollout")
class RolloutController {
    record Draft(String value, String pilotSite, RolloutGate.Policy gate) {}
    record Receipt(String node,String site) {}
    record Batch(long batch,String value,String pilotSite,String state) {}
    record Desired(long batch,String value) {}
    private final JdbcTemplate db;

    private final RolloutGate gate;

    RolloutController(JdbcTemplate db, RolloutGate gate) {
        this.db = db;
        this.gate = gate;
    }

    private Long lockHead() {
        return db.queryForObject("SELECT current_batch FROM rollout_head WHERE id=1 FOR UPDATE", Long.class);
    }

    private Batch active(long key) {
        Long head=lockHead();
        if (head==null || head!=key) throw conflict("Batch is no longer current");
        return batch(key);
    }

    private Batch batch(long key) {
        try {
            return db.queryForObject("SELECT * FROM rollout WHERE batch=?",
                (row,index)->new Batch(row.getLong("batch"),row.getString("config_value"),
                    row.getString("pilot_site"),row.getString("state")),key);
        } catch (EmptyResultDataAccessException error) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown rollout");
        }
    }

    private ResponseStatusException conflict(String message) {
        return new ResponseStatusException(HttpStatus.CONFLICT,message);
    }

    private String token(String value,int max) {
        if (value==null || !value.matches("[A-Z0-9-]{1,"+max+"}"))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid identifier");
        return value;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    @Transactional
    public Batch start(@RequestBody Draft draft) {
        Long head=lockHead();
        if (head!=null && batch(head).state().equals("PILOT")) throw conflict("Finish current pilot first");
        String site=token(draft.pilotSite(),24);
        if (draft.value()==null || draft.value().isBlank() || draft.value().length()>200)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid configuration");
        GeneratedKeyHolder key=new GeneratedKeyHolder();
        db.update(connection->{
            var statement=connection.prepareStatement(
                "INSERT INTO rollout(config_value,pilot_site,state) VALUES (?,?,'PILOT')",
                Statement.RETURN_GENERATED_KEYS);
            statement.setString(1,draft.value());
            statement.setString(2,site);
            return statement;
        },key);
        long id=key.getKey().longValue();
        gate.configure(id, draft.gate());
        db.update("UPDATE rollout_head SET current_batch=? WHERE id=1",id);
        return batch(id);
    }

    @GetMapping("/desired")
    public Desired desired(@RequestParam String site) {
        token(site,24);
        var rows=db.query("""
            SELECT batch,config_value FROM rollout WHERE state='GLOBAL'
                OR (state='PILOT' AND pilot_site=?)
            ORDER BY batch DESC LIMIT 1
            """,(row,index)->new Desired(row.getLong(1),row.getString(2)),site);
        return rows.isEmpty()?new Desired(0,"baseline"):rows.get(0);
    }

    @PutMapping("/{key}/receipt")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    @Transactional
    public void ack(@PathVariable long key,@RequestBody Receipt input) {
        Batch release=active(key);
        String node=token(input.node(),32);
        String site=token(input.site(),24);
        if (!release.state().equals("PILOT") || !release.pilotSite().equals(site))
            throw conflict("Receipt is outside the pilot");
        Integer present=db.queryForObject("SELECT COUNT(*) FROM receipt WHERE batch=? AND node_id=?",
            Integer.class,key,node);
        if (present==0) db.update("INSERT INTO receipt VALUES(?,?,?)",key,node,site);
    }

    @GetMapping("/{key}/gate")
    @Transactional
    public RolloutGate.Report gateReport(@PathVariable long key) {
        lockHead();
        return gate.report(key, batch(key).state());
    }

    @PutMapping("/{key}/telemetry/{sampleId}")
    @Transactional
    public RolloutGate.Report recordTelemetry(@PathVariable long key, @PathVariable String sampleId,
                                               @RequestBody RolloutGate.Sample sample) {
        Long head = lockHead();
        Batch release = batch(key);
        token(sampleId, 48);
        token(sample.node(), 32);
        return gate.record(key, release.state(), head != null && head == key, sampleId, sample);
    }

    @PostMapping("/{key}/promote")
    @Transactional
    public Batch promote(@PathVariable long key) {
        Batch release=active(key);
        Integer receipts=db.queryForObject("SELECT COUNT(*) FROM receipt WHERE batch=?",Integer.class,key);
        if (!release.state().equals("PILOT") || receipts<2) throw conflict("Need two distinct pilot receipts");
        var report = gate.report(key, release.state());
        if (report.status() != RolloutGate.Status.DISABLED && report.status() != RolloutGate.Status.READY) {
            throw conflict("Telemetry gate " + report.status());
        }
        db.update("UPDATE rollout SET state='GLOBAL' WHERE batch=?",key);
        enqueue(key, release.pilotSite(), "promoted");
        return batch(key);
    }

    private void enqueue(long batch,String site,String kind) {
        db.update("INSERT INTO rollout_outbox(event_id,batch,site,kind) VALUES (?,?,?,?)",
                  UUID.randomUUID().toString(),batch,site,kind);
    }

    @PostMapping("/{key}/revoke")
    @Transactional
    public Batch revoke(@PathVariable long key) {
        Batch release=active(key);
        db.update("UPDATE rollout SET state='REVOKED' WHERE batch=?",key);
        enqueue(key, release.pilotSite(), "revoked");
        Long previous=db.queryForObject("SELECT MAX(batch) FROM rollout WHERE state='GLOBAL'",Long.class);
        db.update("UPDATE rollout_head SET current_batch=? WHERE id=1",previous);
        return batch(key);
    }
}
