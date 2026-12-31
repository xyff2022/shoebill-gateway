package com.shoebill.gateway.proxy;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.shoebill.gateway.config.GatewayErrorCodes;
import com.shoebill.gateway.config.ShoebillProperties;
import com.shoebill.gateway.quota.QuotaSyncProducer;
import com.shoebill.gateway.records.UsageRecordWriter;
import com.shoebill.gateway.snapshot.ConfigSnapshotStore;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.GroupModelPolicy;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.GroupPolicy;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.KeyIdentity;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.ModelPolicy;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.UserIdentity;
import com.shoebill.gateway.web.GlobalExceptionAdvice;
import com.shoebill.ratelimiter.RateLimiterFacade;
import com.shoebill.reporter.ShoebillReporter;
import java.math.BigDecimal;
import java.net.http.HttpClient;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

/**
 * Regression test ensuring GET /v1/models rejects disabled users, orphaned keys,
 * and disabled/missing API keys identically to POST /v1/chat/completions.
 */
class ModelsEndpointAuthTest {

    private static final String ACTIVE_USER_KEY = "sb-sk-active-user-key-0001";
    private static final String DISABLED_USER_KEY = "sb-sk-disabled-user-key-0002";
    private static final String ORPHAN_USER_KEY = "sb-sk-orphan-user-key-0003";
    private static final String DISABLED_API_KEY = "sb-sk-disabled-api-key-0004";

    @Test
    void listModelsRejectsDisabledOrMissingUserAndAllowsActiveUser() throws Exception {
        ConfigSnapshotStore snapshotStore = mock(ConfigSnapshotStore.class);
        when(snapshotStore.get()).thenReturn(buildSnapshot());

        ChatAdmissionService admissionService = new ChatAdmissionService(
                snapshotStore,
                mock(RateLimiterFacade.class),
                mock(TokenEstimator.class),
                new PendingRequestRegistry(),
                new UpstreamRequestFactory(new ObjectMapper()),
                mock(HttpClient.class),
                mock(ExecutorService.class),
                mock(ExecutorService.class),
                mock(ExecutorService.class),
                mock(ExecutorService.class),
                mock(ScheduledExecutorService.class),
                mock(QuotaSyncProducer.class),
                mock(UsageRecordWriter.class),
                mock(ShoebillReporter.class),
                mock(ShoebillProperties.class),
                new ObjectMapper()
        );

        MockMvc mvc = MockMvcBuilders.standaloneSetup(new ChatController(admissionService, new ChatRequestValidator()))
                .setControllerAdvice(new GlobalExceptionAdvice())
                .build();

        // Active user + active key -> 200 with group-authorized active model
        mvc.perform(get("/v1/models")
                        .header("Authorization", "Bearer " + ACTIVE_USER_KEY))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.object").value("list"))
                .andExpect(jsonPath("$.data.length()").value(1))
                .andExpect(jsonPath("$.data[0].id").value("gpt-4.1"));

        // Disabled user + active key -> must be 401 / 100001 with WWW-Authenticate: Bearer
        mvc.perform(get("/v1/models")
                        .header("Authorization", "Bearer " + DISABLED_USER_KEY))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", "Bearer"))
                .andExpect(jsonPath("$.error.code").value(GatewayErrorCodes.INVALID_API_KEY))
                .andExpect(content().string(not(containsString("\"type\""))));

        // Missing user record -> 401 / 100001
        mvc.perform(get("/v1/models")
                        .header("Authorization", "Bearer " + ORPHAN_USER_KEY))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", "Bearer"))
                .andExpect(jsonPath("$.error.code").value(GatewayErrorCodes.INVALID_API_KEY));

        // Disabled API key -> 401 / 100001
        mvc.perform(get("/v1/models")
                        .header("Authorization", "Bearer " + DISABLED_API_KEY))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", "Bearer"))
                .andExpect(jsonPath("$.error.code").value(GatewayErrorCodes.INVALID_API_KEY));

        // Missing Authorization header -> 401 / 100001
        mvc.perform(get("/v1/models"))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string("WWW-Authenticate", "Bearer"))
                .andExpect(jsonPath("$.error.code").value(GatewayErrorCodes.INVALID_API_KEY));
    }

    private static GatewayConfigSnapshot buildSnapshot() {
        LocalDateTime now = LocalDateTime.of(2026, 12, 30, 0, 0, 0);
        GroupPolicy groupA = new GroupPolicy(1L, "group-a", true, 100L);
        UserIdentity activeUser = new UserIdentity(
                101L, "alice", 1L, "group-a", "active",
                new BigDecimal("10.000000"), "5h", now, BigDecimal.ZERO
        );
        UserIdentity disabledUser = new UserIdentity(
                102L, "bob-disabled", 1L, "group-a", "disabled",
                new BigDecimal("10.000000"), "5h", now, BigDecimal.ZERO
        );

        ModelPolicy activeModel = new ModelPolicy(
                10L, "gpt-4.1", 100L, "mock-provider", "http://127.0.0.1:19999/v1", true,
                "upstream-gpt-4.1", 10L, 600L, 100_000L, 256L, 60L, 5L, 30L,
                BigDecimal.ONE, BigDecimal.ZERO, BigDecimal.ONE, "active", List.of("up-key-1")
        );
        GroupModelPolicy gmA = new GroupModelPolicy(
                1001L, 1L, "group-a", 10L, "gpt-4.1",
                new BigDecimal("100"), 5L, 10L, 10L, 600L, 100_000L
        );

        return new GatewayConfigSnapshot(
                Map.of(
                        ChatAdmissionService.sha256Hex(ACTIVE_USER_KEY),
                        new KeyIdentity(201L, 101L, 1L, "sb-sk-act...0001", "active", "active"),
                        ChatAdmissionService.sha256Hex(DISABLED_USER_KEY),
                        new KeyIdentity(202L, 102L, 1L, "sb-sk-dis...0002", "active", "disabled"),
                        ChatAdmissionService.sha256Hex(ORPHAN_USER_KEY),
                        new KeyIdentity(203L, 999L, 1L, "sb-sk-orp...0003", "active", "active"),
                        ChatAdmissionService.sha256Hex(DISABLED_API_KEY),
                        new KeyIdentity(204L, 101L, 1L, "sb-sk-key...0004", "disabled", "active")
                ),
                Map.of(101L, activeUser, 102L, disabledUser),
                Map.of(1L, groupA),
                Map.of("gpt-4.1", activeModel),
                Map.of(10L, activeModel),
                Map.of("1:10", gmA),
                List.of(gmA),
                Map.of("service_qps_limit", "500"),
                new BigDecimal("500"),
                "",
                60L,
                30L,
                100L,
                60L,
                10L,
                "fp-1",
                1L
        );
    }
}
