package com.example.demo.handler;

import com.example.demo.contracts.MessageContracts.IdRequest;
import com.example.demo.contracts.MessageContracts.Message;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.stereotype.Component;
import org.springframework.util.backoff.FixedBackOff;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.TimeUnit;

import static com.example.demo.contracts.MessageContracts.CORRELATION_HEADER;

@Component
public class MessageHandler {
    private static final Logger log = LoggerFactory.getLogger(MessageHandler.class);

    private final MessageRepository messages;
    private final ObjectMapper json;
    private final KafkaTemplate<String, String> kafka;
    private final Counter created;
    private final Counter existingCreate;
    private final Counter updated;
    private final Counter missingUpdate;
    private final Counter completedDelete;
    private final Counter foundRead;
    private final Counter missingRead;

    public MessageHandler(MessageRepository messages, ObjectMapper json, KafkaTemplate<String, String> kafka,
                          MeterRegistry metrics) {
        this.messages = messages;
        this.json = json;
        this.kafka = kafka;
        created = metrics.counter("app.message.operations", "action", "create", "outcome", "created");
        existingCreate = metrics.counter("app.message.operations", "action", "create", "outcome", "existing");
        updated = metrics.counter("app.message.operations", "action", "update", "outcome", "updated");
        missingUpdate = metrics.counter("app.message.operations", "action", "update", "outcome", "missing");
        completedDelete = metrics.counter("app.message.operations", "action", "delete", "outcome", "completed");
        foundRead = metrics.counter("app.message.operations", "action", "read", "outcome", "found");
        missingRead = metrics.counter("app.message.operations", "action", "read", "outcome", "missing");
    }

    @KafkaListener(topics = "message-create", groupId = "${app.handler-group:message-handlers}")
    public void create(String payload) throws Exception {
        Message message = json.readValue(payload, Message.class);
        log.debug("Create command received: id={}", message.id());
        if (messages.findById(message.id()).isEmpty()) {
            messages.save(new MessageEntity(message.id(), message.msg()));
            created.increment();
            log.info("Message created: id={}", message.id());
        } else {
            existingCreate.increment();
            log.debug("Create skipped for existing message: id={}", message.id());
        }
    }

    @KafkaListener(topics = "message-update", groupId = "${app.handler-group:message-handlers}")
    public void update(String payload) throws Exception {
        Message message = json.readValue(payload, Message.class);
        log.debug("Update command received: id={}", message.id());
        messages.findById(message.id()).ifPresentOrElse(existing -> {
            existing.setMsg(message.msg());
            messages.save(existing);
            updated.increment();
            log.info("Message updated: id={}", message.id());
        }, () -> {
            missingUpdate.increment();
            log.debug("Update skipped for missing message: id={}", message.id());
        });
    }

    @KafkaListener(topics = "message-delete", groupId = "${app.handler-group:message-handlers}")
    public void delete(String payload) throws Exception {
        IdRequest request = json.readValue(payload, IdRequest.class);
        log.debug("Delete command received: id={}", request.id());
        messages.deleteById(request.id());
        completedDelete.increment();
        log.info("Message delete completed: id={}", request.id());
    }

    @KafkaListener(topics = "message-read", groupId = "${app.handler-group:message-handlers}")
    public void read(ConsumerRecord<String, String> request) throws Exception {
        IdRequest id = json.readValue(request.value(), IdRequest.class);
        log.debug("Read command received: id={}", id.id());
        Header correlation = request.headers().lastHeader(CORRELATION_HEADER);
        if (correlation == null) throw new IllegalArgumentException("Read request has no correlation header");
        String correlationId = new String(correlation.value(), StandardCharsets.UTF_8);
        Message message = messages.findById(id.id())
                .map(entity -> new Message(entity.getId(), entity.getMsg()))
                .orElse(null);
        log.debug("Read lookup completed: id={}, correlation={}, found={}", id.id(), correlationId, message != null);
        ProducerRecord<String, String> reply = new ProducerRecord<>("message-read-replies", request.key(),
                json.writeValueAsString(message));
        reply.headers().add(CORRELATION_HEADER, correlation.value());
        log.debug("Publishing read reply: id={}, correlation={}", id.id(), correlationId);
        kafka.send(reply).get(10, TimeUnit.SECONDS);
        (message == null ? missingRead : foundRead).increment();
        log.debug("Read reply acknowledged by Kafka: id={}, correlation={}", id.id(), correlationId);
    }

    @Configuration
    static class RetryConfiguration {
        @Bean
        DefaultErrorHandler kafkaErrorHandler() {
            DefaultErrorHandler errorHandler = new DefaultErrorHandler(new FixedBackOff(1000L, FixedBackOff.UNLIMITED_ATTEMPTS));
            errorHandler.setClassifications(java.util.Map.of(), true);
            return errorHandler;
        }
    }
}
