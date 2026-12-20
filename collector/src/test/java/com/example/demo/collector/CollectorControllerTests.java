package com.example.demo.collector;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.demo.contracts.MessageContracts.IdRequest;
import com.example.demo.contracts.MessageContracts.Message;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.concurrent.CompletableFuture;

import static com.example.demo.contracts.MessageContracts.CORRELATION_HEADER;
import static org.hamcrest.Matchers.containsString;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class CollectorControllerTests {
    private KafkaTemplate<String, String> kafka;
    private CollectorController controller;
    private MockMvc mvc;
    private SimpleMeterRegistry metrics;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        kafka = mock(KafkaTemplate.class);
        metrics = new SimpleMeterRegistry();
        controller = new CollectorController(kafka, new ObjectMapper(), 100, metrics);
        mvc = MockMvcBuilders.standaloneSetup(controller).build();
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.<SendResult<String, String>>completedFuture(null));
    }

    @SuppressWarnings("unchecked")
    @Test
    void commandsAreValidatedAndPublishedToMatchingTopics() throws Exception {
        mvc.perform(post("/messages").contentType("application/json").content("{\"id\":1,\"msg\":\"hello\"}"))
                .andExpect(status().isAccepted());
        mvc.perform(put("/messages").contentType("application/json").content("{\"id\":1,\"msg\":\"updated\"}"))
                .andExpect(status().isAccepted());
        mvc.perform(post("/messages/delete").contentType("application/json").content("{\"id\":1}"))
                .andExpect(status().isAccepted());
        mvc.perform(post("/messages").contentType("application/json").content("{\"msg\":\"hello\"}"))
                .andExpect(status().isBadRequest());
        var records = org.mockito.ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka, times(3)).send(records.capture());
        org.junit.jupiter.api.Assertions.assertEquals(java.util.List.of("message-create", "message-update", "message-delete"),
                records.getAllValues().stream().map(ProducerRecord::topic).toList());
        org.junit.jupiter.api.Assertions.assertEquals("1", records.getValue().key());
    }

    @SuppressWarnings("unchecked")
    @Test
    void readMatchesCorrelatedReply() throws Exception {
        when(kafka.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            assertEquals(1, metrics.get("app.read.pending").gauge().value());
            ProducerRecord<String, String> request = invocation.getArgument(0);
            ConsumerRecord<String, String> reply = new ConsumerRecord<>("message-read-replies", 0, 0, "1", "{\"id\":1,\"msg\":\"hello\"}");
            reply.headers().add(request.headers().lastHeader(CORRELATION_HEADER));
            controller.receiveReply(reply);
            return CompletableFuture.completedFuture(null);
        });
        mvc.perform(post("/messages/read").contentType("application/json").content("{\"id\":1}"))
                .andExpect(status().isOk()).andExpect(content().string(containsString("hello")));
        assertEquals(0, metrics.get("app.read.pending").gauge().value());
    }

    @Test
    void readTimesOutWhenNoReplyArrives() throws Exception {
        mvc.perform(post("/messages/read").contentType("application/json").content("{\"id\":1}"))
                .andExpect(status().isGatewayTimeout());
        assertEquals(0, metrics.get("app.read.pending").gauge().value());
    }

    @SuppressWarnings("unchecked")
    @Test
    void missingReadReturnsNotFound() throws Exception {
        when(kafka.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            ProducerRecord<String, String> request = invocation.getArgument(0);
            ConsumerRecord<String, String> reply = new ConsumerRecord<>("message-read-replies", 0, 0, "1", "null");
            reply.headers().add(request.headers().lastHeader(CORRELATION_HEADER));
            controller.receiveReply(reply);
            return CompletableFuture.completedFuture(null);
        });
        mvc.perform(post("/messages/read").contentType("application/json").content("{\"id\":1}"))
                .andExpect(status().isNotFound());
        assertEquals(0, metrics.get("app.read.pending").gauge().value());
    }

    @SuppressWarnings("unchecked")
    @Test
    void pendingGaugeIsClearedWhenReadPublicationFails() throws Exception {
        when(kafka.send(any(ProducerRecord.class))).thenReturn(
                CompletableFuture.failedFuture(new RuntimeException("broker unavailable")));
        mvc.perform(post("/messages/read").contentType("application/json").content("{\"id\":1}"))
                .andExpect(status().isServiceUnavailable());
        assertEquals(0, metrics.get("app.read.pending").gauge().value());
    }

    @SuppressWarnings("unchecked")
    @Test
    void failedPublishReturnsServiceUnavailable() throws Exception {
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.failedFuture(new RuntimeException("broker unavailable")));
        mvc.perform(post("/messages").contentType("application/json").content("{\"id\":1,\"msg\":\"hello\"}"))
                .andExpect(status().isServiceUnavailable());
    }

    @SuppressWarnings("unchecked")
    @Test
    void synchronousKafkaFailureReturnsServiceUnavailable() throws Exception {
        when(kafka.send(any(ProducerRecord.class))).thenThrow(new org.apache.kafka.common.errors.TimeoutException("metadata timeout"));
        mvc.perform(post("/messages").contentType("application/json").content("{\"id\":1,\"msg\":\"hello\"}"))
                .andExpect(status().isServiceUnavailable());
    }

    @SuppressWarnings("unchecked")
    @Test
    void logsRestEntryAtInfoAndIntermediateStagesAtDebugWithoutMessageContents() {
        Logger logger = (Logger) LoggerFactory.getLogger(CollectorController.class);
        Level originalLevel = logger.getLevel();
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        logger.setLevel(Level.DEBUG);
        try {
            when(kafka.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
                ProducerRecord<String, String> request = invocation.getArgument(0);
                if (request.topic().equals("message-read")) {
                    ConsumerRecord<String, String> reply = new ConsumerRecord<>(
                            "message-read-replies", 0, 0, "7", "{\"id\":7,\"msg\":\"private-content\"}");
                    reply.headers().add(request.headers().lastHeader(CORRELATION_HEADER));
                    controller.receiveReply(reply);
                }
                return CompletableFuture.completedFuture(null);
            });
            controller.create(new Message(7, "private-content"));
            controller.update(new Message(7, "private-content"));
            controller.delete(new IdRequest(7));
            controller.read(new IdRequest(7));

            assertEquals(java.util.List.of("REST create", "REST update", "REST delete", "REST read"),
                    logs.list.stream().filter(event -> event.getLevel() == Level.INFO)
                            .map(event -> event.getFormattedMessage().split(" received:")[0]).toList());
            assertEquals(4, logs.list.stream().filter(event -> event.getLevel() == Level.DEBUG
                    && event.getFormattedMessage().startsWith("Command acknowledged by Kafka:")).count());
            assertTrue(logs.list.stream().anyMatch(event -> event.getLevel() == Level.DEBUG
                    && event.getFormattedMessage().startsWith("Read completed:")));
            assertTrue(logs.list.stream().noneMatch(event -> event.getFormattedMessage().contains("private-content")));
        } finally {
            logger.detachAppender(logs);
            logger.setLevel(originalLevel);
            logs.stop();
        }
    }
}
