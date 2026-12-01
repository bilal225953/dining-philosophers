package com.philosophers.monitor;

import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.philosophers.common.RequestMessage;
import com.philosophers.common.TokenNodeState;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

/** Tableau de bord en mode TOKEN : jetons par fourchette et demande en cours de chaque philosophe. */
@SpringBootTest(properties = "eureka.client.enabled=false")
@AutoConfigureMockMvc
class TokenDashboardTest {

    @Autowired
    MockMvc mvc;

    @MockitoBean
    TokenStateClient tokenClient;

    // 3 philosophes : P0 mange avec F0 et F1, P1 attend (ts 4), le jeton F2 est en transit
    private static final RequestMessage P0_REQUEST = new RequestMessage("a", 0, 3, List.of(0, 1));
    private static final RequestMessage P1_REQUEST = new RequestMessage("b", 1, 4, List.of(1, 2));
    private static final List<TokenNodeState> STATES = List.of(
            new TokenNodeState(0, 3, "EATING", Map.of(0, 0L, 1, 1L), P0_REQUEST, List.of(P0_REQUEST, P1_REQUEST), 9),
            new TokenNodeState(1, 3, "HUNGRY", Map.of(), P1_REQUEST, List.of(P0_REQUEST, P1_REQUEST), 8),
            new TokenNodeState(2, 3, "THINKING", Map.of(), null, List.of(P0_REQUEST, P1_REQUEST), 7));

    @Test
    void tokenHoldersShowInTransitWhenNobodyHasTheToken() {
        List<TokenView> views = DashboardController.tokenHolders(STATES, 0);

        assertEquals(0, views.get(0).holder());
        assertEquals("P0 (seq 1)", views.get(1).label());
        assertNull(views.get(2).holder());
        assertEquals("en transit", views.get(2).label());
    }

    @Test
    void duringATransferTheMostRecentSeqWins() {
        // lus l'un après l'autre, l'ancien (seq 1) et le nouveau détenteur (seq 2) ont tous les deux F1
        List<TokenNodeState> states = List.of(
                new TokenNodeState(0, 2, "THINKING", Map.of(1, 1L), null, List.of(), 1),
                new TokenNodeState(1, 2, "EATING", Map.of(1, 2L), null, List.of(), 2));

        assertEquals(1, DashboardController.tokenHolders(states, 0).get(1).holder());
    }

    @Test
    void currentRequestShowsItsTs() {
        assertEquals("ts=4 : F1 et F2", DashboardController.currentRequests(STATES).get(1));
        assertEquals("aucune", DashboardController.currentRequests(STATES).get(2));
    }

    @Test
    void dashboardShowsTokensAndRequestsInTokenMode() throws Exception {
        when(tokenClient.fetchAll()).thenReturn(STATES);
        mvc.perform(post("/events").contentType(MediaType.APPLICATION_JSON).content(
                "{\"philosopherId\":1,\"type\":\"HUNGRY\",\"lamport\":4,\"timestamp\":1,"
                        + "\"forks\":[1,2],\"requestId\":\"tok-1\",\"mode\":\"TOKEN\"}"))
                .andExpect(status().isOk());

        mvc.perform(get("/"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("Jetons")))
                .andExpect(content().string(containsString("P0 (seq 1)")))
                .andExpect(content().string(containsString("en transit")))
                .andExpect(content().string(containsString("ts=4 : F1 et F2")));
    }
}
