package com.philosophers.supervisor;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

/** API REST du superviseur en mode locked (sans Eureka). */
@SpringBootTest(properties = {"eureka.client.enabled=false", "supervisor.mode=locked"})
@AutoConfigureMockMvc
class SupervisorApplicationTests {

    @Autowired
    MockMvc mvc;

    @Test
    void takePairThenCheckThenReleaseOverHttp() throws Exception {
        mvc.perform(post("/forks/take-pair").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"philosopherId\":2,\"forks\":[2,3],\"lamport\":7}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.lamport").value(org.hamcrest.Matchers.greaterThan(7)));

        mvc.perform(get("/forks/3").param("philosopherId", "3").param("lamport", "1"))
                .andExpect(jsonPath("$.success").value(false));

        mvc.perform(get("/forks"))
                .andExpect(jsonPath("$.mode").value("locked"))
                .andExpect(jsonPath("$.owners[2]").value(2))
                .andExpect(jsonPath("$.owners[3]").value(2));

        // P4 n'est pas propriétaire : refusé
        mvc.perform(post("/forks/3/release").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"philosopherId\":4,\"forks\":[3],\"lamport\":1}"))
                .andExpect(jsonPath("$.success").value(false));

        mvc.perform(post("/forks/release-pair").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"philosopherId\":2,\"forks\":[2,3],\"lamport\":9}"))
                .andExpect(jsonPath("$.success").value(true));
    }
}
