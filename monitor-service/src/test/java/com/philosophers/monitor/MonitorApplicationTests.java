package com.philosophers.monitor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

/** Test de bout en bout du moniteur (sans Eureka) : POST /events puis dashboard. */
@SpringBootTest(properties = "eureka.client.enabled=false")
@AutoConfigureMockMvc
class MonitorApplicationTests {

    @Autowired
    MockMvc mvc;

    @Autowired
    MonitorService monitorService;

    private String json(int id, String type, long lamport, String requestId) {
        return "{\"philosopherId\":" + id + ",\"type\":\"" + type + "\",\"lamport\":" + lamport
                + ",\"timestamp\":" + System.currentTimeMillis()
                + ",\"forks\":[" + id + "," + (id + 1) + "],\"requestId\":\"" + requestId + "\"}";
    }

    @Test
    void eventsAreStoredAndShownOnDashboardWithViolation() throws Exception {
        mvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON)
                        .content(json(0, "HUNGRY", 1, "t-0-h")))
                .andExpect(status().isOk());
        mvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON)
                        .content(json(0, "EATING", 2, "t-0-e")))
                .andExpect(status().isOk());
        // P1 mange avec F1 alors que P0 mange encore avec F1 : violation attendue
        mvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON)
                        .content(json(1, "EATING", 3, "t-1-e")))
                .andExpect(status().isOk());

        assertEquals(1, monitorService.violations().size());
        mvc.perform(get("/"))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("P0 et P1")));
    }

    @Test
    void sameRequestIdIsIgnoredTheSecondTime() throws Exception {
        String body = json(3, "HUNGRY", 1, "t-doublon");
        mvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isOk());
        mvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON).content(body))
                .andExpect(status().isOk());

        long count = monitorService.lastEvents().stream()
                .filter(e -> "t-doublon".equals(e.getRequestId())).count();
        assertEquals(1, count);
    }
}
