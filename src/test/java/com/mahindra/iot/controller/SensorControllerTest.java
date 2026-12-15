package com.mahindra.iot.controller;

import com.mahindra.iot.config.SecurityConfig;
import com.mahindra.iot.model.SensorEvent;
import com.mahindra.iot.service.SensorEventService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(SensorController.class)
@Import({SecurityConfig.class, ApiExceptionHandler.class})
@TestPropertySource(properties = {"app.security.username=device", "app.security.password=test-pass"})
class SensorControllerTest {

    private static final String BODY = "{\"deviceId\":\"DEV-1\",\"sensorType\":\"TEMPERATURE\",\"value\":55}";

    @Autowired MockMvc mvc;
    @MockBean SensorEventService service;

    @Test
    void healthIsPublicForContainerProbes() throws Exception {
        mvc.perform(get("/api/v1/health")).andExpect(status().isOk()).andExpect(jsonPath("$.status").value("UP"));
    }

    @Test
    void ingestRequiresAuthentication() throws Exception {
        mvc.perform(post("/api/v1/sensor/ingest").contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isUnauthorized());
        mvc.perform(post("/api/v1/sensor/ingest").with(httpBasic("device", "nope"))
                        .contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isUnauthorized());
        verify(service, never()).ingestEvent(any());
    }

    @Test
    void authenticatedIngestWorksWithoutCsrfToken() throws Exception {
        when(service.ingestEvent(any())).thenReturn(SensorEvent.builder()
                .deviceId("DEV-1").timestamp("2026-01-01T00:00:00Z").status("CRITICAL").alertId("a-1").build());

        mvc.perform(post("/api/v1/sensor/ingest").with(httpBasic("device", "test-pass"))
                        .contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.status").value("CRITICAL"))
                .andExpect(jsonPath("$.alertFired").value(true))
                .andExpect(jsonPath("$.alertSuppressed").value(false));
    }

    @Test
    void suppressedAlertIsReported() throws Exception {
        when(service.ingestEvent(any())).thenReturn(SensorEvent.builder()
                .deviceId("DEV-1").timestamp("t").status("WARNING").alertSuppressed(true).build());

        mvc.perform(post("/api/v1/sensor/ingest").with(httpBasic("device", "test-pass"))
                        .contentType(MediaType.APPLICATION_JSON).content(BODY))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.alertFired").value(false))
                .andExpect(jsonPath("$.alertSuppressed").value(true));
    }

    @Test
    void validationErrorsAreProblemDetails() throws Exception {
        mvc.perform(post("/api/v1/sensor/ingest").with(httpBasic("device", "test-pass"))
                        .contentType(MediaType.APPLICATION_JSON).content("{\"deviceId\":\"\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("Invalid request"))
                .andExpect(jsonPath("$.errors.deviceId").value("deviceId is required"))
                .andExpect(jsonPath("$.errors.sensorType").value("sensorType is required"))
                .andExpect(jsonPath("$.errors.value").value("value is required"));
    }

    @Test
    void malformedJsonIs400() throws Exception {
        mvc.perform(post("/api/v1/sensor/ingest").with(httpBasic("device", "test-pass"))
                        .contentType(MediaType.APPLICATION_JSON).content("{bad"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void readEndpointsRequireAuthentication() throws Exception {
        mvc.perform(get("/api/v1/alerts/history")).andExpect(status().isUnauthorized());
        mvc.perform(get("/api/v1/alerts/history").with(httpBasic("device", "test-pass"))).andExpect(status().isOk());
    }
}
