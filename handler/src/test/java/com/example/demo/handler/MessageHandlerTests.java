package com.example.demo.handler;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.demo.contracts.MessageContracts.Message;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static com.example.demo.contracts.MessageContracts.CORRELATION_HEADER;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class MessageHandlerTests {
    private MessageRepository messages;
    private KafkaTemplate<String, String> kafka;
    private MessageHandler handler;
    private SimpleMeterRegistry metrics;

    @SuppressWarnings("unchecked")
    @BeforeEach
    void setUp() {
        messages = mock(MessageRepository.class);
        kafka = mock(KafkaTemplate.class);
        metrics = new SimpleMeterRegistry();
        handler = new MessageHandler(messages, new ObjectMapper(), kafka, metrics);
    }

    @Test
    void writesUseTheRepository() throws Exception {
        when(messages.findById(7)).thenReturn(Optional.empty());
        handler.create("{\"id\":7,\"msg\":\"one\"}");

        MessageEntity existing = new MessageEntity(7, "one");
        when(messages.findById(7)).thenReturn(Optional.of(existing));
        handler.update("{\"id\":7,\"msg\":\"two\"}");
        handler.delete("{\"id\":7}");

        ArgumentCaptor<MessageEntity> saved = ArgumentCaptor.forClass(MessageEntity.class);
        verify(messages, times(2)).save(saved.capture());
        assertEquals(7, saved.getAllValues().get(0).getId());
        assertEquals("one", saved.getAllValues().get(0).getMsg());
        assertSame(existing, saved.getAllValues().get(1));
        assertEquals("two", existing.getMsg());
        verify(messages).deleteById(7);
        assertEquals(1, metrics.get("app.message.operations").tags("action", "create", "outcome", "created")
                .counter().count());
        assertEquals(1, metrics.get("app.message.operations").tags("action", "update", "outcome", "updated")
                .counter().count());
        assertEquals(1, metrics.get("app.message.operations").tags("action", "delete", "outcome", "completed")
                .counter().count());
    }

    @Test
    void duplicateCreateDoesNotOverwriteExistingMessage() throws Exception {
        when(messages.findById(7)).thenReturn(Optional.of(new MessageEntity(7, "existing")));

        handler.create("{\"id\":7,\"msg\":\"duplicate\"}");

        verify(messages, never()).save(any(MessageEntity.class));
        assertEquals(1, metrics.get("app.message.operations").tags("action", "create", "outcome", "existing")
                .counter().count());
    }

    @Test
    void updateOfMissingMessageDoesNothing() throws Exception {
        when(messages.findById(7)).thenReturn(Optional.empty());

        handler.update("{\"id\":7,\"msg\":\"two\"}");

        verify(messages, never()).save(any(MessageEntity.class));
        assertEquals(1, metrics.get("app.message.operations").tags("action", "update", "outcome", "missing")
                .counter().count());
    }

    @SuppressWarnings("unchecked")
    @Test
    void readSendsResultWithOriginalCorrelation() throws Exception {
        when(messages.findById(7)).thenReturn(Optional.of(new MessageEntity(7, "hello")));
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        ConsumerRecord<String, String> request = new ConsumerRecord<>("message-read", 0, 0, "7", "{\"id\":7}");
        request.headers().add(CORRELATION_HEADER, "request-1".getBytes(StandardCharsets.UTF_8));
        handler.read(request);
        ArgumentCaptor<ProducerRecord<String, String>> sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(sent.capture());
        assertEquals("message-read-replies", sent.getValue().topic());
        assertEquals("hello", new ObjectMapper().readValue(sent.getValue().value(), Message.class).msg());
        assertEquals("request-1", new String(sent.getValue().headers().lastHeader(CORRELATION_HEADER).value(), StandardCharsets.UTF_8));
        assertEquals(1, metrics.get("app.message.operations").tags("action", "read", "outcome", "found")
                .counter().count());
    }

    @SuppressWarnings("unchecked")
    @Test
    void readSendsNullWhenMessageIsMissing() throws Exception {
        when(messages.findById(7)).thenReturn(Optional.empty());
        when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        ConsumerRecord<String, String> request = new ConsumerRecord<>("message-read", 0, 0, "7", "{\"id\":7}");
        request.headers().add(CORRELATION_HEADER, "request-1".getBytes(StandardCharsets.UTF_8));

        handler.read(request);

        ArgumentCaptor<ProducerRecord<String, String>> sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafka).send(sent.capture());
        assertEquals("null", sent.getValue().value());
        assertEquals(1, metrics.get("app.message.operations").tags("action", "read", "outcome", "missing")
                .counter().count());
    }

    @Test
    void failedWriteDoesNotCountAsCompleted() {
        when(messages.findById(7)).thenReturn(Optional.empty());
        when(messages.save(any(MessageEntity.class))).thenThrow(new IllegalStateException("database unavailable"));

        assertThrows(IllegalStateException.class, () -> handler.create("{\"id\":7,\"msg\":\"hello\"}"));

        assertTrue(metrics.find("app.message.operations").counters().stream().allMatch(counter -> counter.count() == 0));
    }

    @SuppressWarnings("unchecked")
    @Test
    void failedReadReplyDoesNotCountAsCompleted() {
        when(messages.findById(7)).thenReturn(Optional.empty());
        when(kafka.send(any(ProducerRecord.class))).thenReturn(
                CompletableFuture.failedFuture(new RuntimeException("broker unavailable")));
        ConsumerRecord<String, String> request = new ConsumerRecord<>("message-read", 0, 0, "7", "{\"id\":7}");
        request.headers().add(CORRELATION_HEADER, "request-1".getBytes(StandardCharsets.UTF_8));

        assertThrows(java.util.concurrent.ExecutionException.class, () -> handler.read(request));

        assertTrue(metrics.find("app.message.operations").counters().stream().allMatch(counter -> counter.count() == 0));
    }

    @SuppressWarnings("unchecked")
    @Test
    void logsWritesAtInfoAndSkippedWritesAndReadsAtDebugWithoutMessageContents() throws Exception {
        Logger logger = (Logger) LoggerFactory.getLogger(MessageHandler.class);
        Level originalLevel = logger.getLevel();
        ListAppender<ILoggingEvent> logs = new ListAppender<>();
        logs.start();
        logger.addAppender(logs);
        logger.setLevel(Level.DEBUG);
        try {
            when(messages.findById(7)).thenReturn(Optional.empty());
            handler.create("{\"id\":7,\"msg\":\"private-content\"}");
            handler.update("{\"id\":7,\"msg\":\"private-content\"}");
            when(messages.findById(7)).thenReturn(Optional.of(new MessageEntity(7, "private-content")));
            handler.create("{\"id\":7,\"msg\":\"private-content\"}");
            handler.update("{\"id\":7,\"msg\":\"private-content\"}");
            handler.delete("{\"id\":7}");
            when(kafka.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
            ConsumerRecord<String, String> request = new ConsumerRecord<>("message-read", 0, 0, "7", "{\"id\":7}");
            request.headers().add(CORRELATION_HEADER, "request-1".getBytes(StandardCharsets.UTF_8));
            handler.read(request);

            assertEquals(java.util.List.of("Message created: id=7", "Message updated: id=7",
                            "Message delete completed: id=7"),
                    logs.list.stream().filter(event -> event.getLevel() == Level.INFO)
                            .map(ILoggingEvent::getFormattedMessage).toList());
            assertEquals(2, logs.list.stream().filter(event -> event.getLevel() == Level.DEBUG
                    && event.getFormattedMessage().contains("skipped")).count());
            assertTrue(logs.list.stream().anyMatch(event -> event.getLevel() == Level.DEBUG
                    && event.getFormattedMessage().equals("Read reply acknowledged by Kafka: id=7, correlation=request-1")));
            assertTrue(logs.list.stream().noneMatch(event -> event.getFormattedMessage().contains("private-content")));
        } finally {
            logger.detachAppender(logs);
            logger.setLevel(originalLevel);
            logs.stop();
        }
    }
}
