package com.example.demo.collector;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.util.concurrent.CompletableFuture;

import static com.example.demo.contracts.MessageContracts.CORRELATION_HEADER;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

@SpringBootTest(properties = {
        "spring.kafka.listener.auto-startup=false",
        "management.zipkin.tracing.export.enabled=false",
        "app.read-timeout-ms=20"
})
@AutoConfigureMockMvc
@AutoConfigureObservability
class RequestTracingTests {
    private static final String TRACE_ID = "0123456789abcdef0123456789abcdef";
    private static final String TRACE_PARENT = "00-" + TRACE_ID + "-0123456789abcdef-01";

    @Autowired
    private MockMvc mvc;

    @Autowired
    private CollectorController controller;

    @MockitoBean
    private KafkaTemplate<String, String> kafka;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
    }

    @Test
    void continuesIncomingTraceAndReturnsItsId() throws Exception {
        mvc.perform(post("/messages").header("traceparent", TRACE_PARENT)
                        .contentType("application/json").content("{\"id\":7,\"msg\":\"hello\"}"))
                .andExpect(status().isAccepted())
                .andExpect(header().string("X-Trace-Id", TRACE_ID));
    }

    @Test
    void generatesDistinctTraceIdsWithoutAnIncomingContext() throws Exception {
        String first = mvc.perform(post("/messages").contentType("application/json")
                        .content("{\"id\":7,\"msg\":\"hello\"}"))
                .andExpect(status().isAccepted())
                .andExpect(header().string("X-Trace-Id", org.hamcrest.Matchers.matchesPattern("[0-9a-f]{32}")))
                .andReturn().getResponse().getHeader("X-Trace-Id");
        String second = mvc.perform(post("/messages").contentType("application/json")
                        .content("{\"id\":7,\"msg\":\"hello\"}"))
                .andExpect(status().isAccepted())
                .andReturn().getResponse().getHeader("X-Trace-Id");
        assertNotEquals(first, second);
    }

    @Test
    void includesTraceIdWhenValidationOrJsonParsingFails() throws Exception {
        for (String payload : new String[]{"{\"msg\":\"missing id\"}", "{invalid"}) {
            mvc.perform(post("/messages").header("traceparent", TRACE_PARENT)
                            .contentType("application/json").content(payload))
                    .andExpect(status().isBadRequest())
                    .andExpect(header().string("X-Trace-Id", TRACE_ID));
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    void includesTraceIdForMissingRead() throws Exception {
        when(kafka.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            ProducerRecord<String, String> request = invocation.getArgument(0);
            ConsumerRecord<String, String> reply = new ConsumerRecord<>("message-read-replies", 0, 0, "7", "null");
            reply.headers().add(request.headers().lastHeader(CORRELATION_HEADER));
            controller.receiveReply(reply);
            return CompletableFuture.completedFuture(null);
        });
        mvc.perform(post("/messages/read").header("traceparent", TRACE_PARENT)
                        .contentType("application/json").content("{\"id\":7}"))
                .andExpect(status().isNotFound())
                .andExpect(header().string("X-Trace-Id", TRACE_ID));
    }

    @Test
    void includesTraceIdWhenReadTimesOut() throws Exception {
        mvc.perform(post("/messages/read").header("traceparent", TRACE_PARENT)
                        .contentType("application/json").content("{\"id\":7}"))
                .andExpect(status().isGatewayTimeout())
                .andExpect(header().string("X-Trace-Id", TRACE_ID));
    }
}
