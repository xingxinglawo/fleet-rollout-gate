package demo;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest
@AutoConfigureMockMvc
class RolloutTest {
    @Autowired MockMvc http;
    @Autowired ObjectMapper json;

    long start(String value) throws Exception {
        String response=http.perform(post("/rollout").contentType("application/json")
                .content("{\"value\":\""+value+"\",\"pilotSite\":\"A\"}"))
            .andExpect(status().isCreated()).andReturn().getResponse().getContentAsString();
        return json.readTree(response).get("batch").asLong();
    }

    void ack(long id,String node,String site,int status) throws Exception {
        http.perform(put("/rollout/"+id+"/receipt").contentType("application/json")
                .content("{\"node\":\""+node+"\",\"site\":\""+site+"\"}"))
            .andExpect(status().is(status));
    }

    void desired(String site,long id) throws Exception {
        http.perform(get("/rollout/desired").param("site",site)).andExpect(status().isOk())
            .andExpect(jsonPath("$.batch").value((int)id));
    }

    @Test void phasedRolloutReceiptsAndRollback() throws Exception {
        long stable=start("sample_every_30s");
        desired("A",stable);
        desired("B",0);
        ack(stable,"N1","B",409);
        ack(stable,"N1","A",204);
        ack(stable,"N1","A",204);
        http.perform(post("/rollout/"+stable+"/promote")).andExpect(status().isConflict());
        ack(stable,"N2","A",204);
        http.perform(post("/rollout/"+stable+"/promote")).andExpect(status().isOk());
        desired("B",stable);
        long pilot=start("sample_every_10s");
        desired("A",pilot);
        desired("B",stable);
        http.perform(post("/rollout/"+pilot+"/revoke")).andExpect(status().isOk());
        desired("A",stable);
        ack(pilot,"N3","A",409);
    }
}
