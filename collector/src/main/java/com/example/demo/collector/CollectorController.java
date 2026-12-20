package com.example.demo.collector;

import com.example.demo.contracts.MessageContracts.IdRequest;
import com.example.demo.contracts.MessageContracts.Message;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import jakarta.validation.Valid;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.example.demo.contracts.MessageContracts.CORRELATION_HEADER;

@RestController
@RequestMapping("/messages")
public class CollectorController {
    private static final Logger log = LoggerFactory.getLogger(CollectorController.class);

    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    private final ConcurrentHashMap<String, CompletableFuture<String>> pending = new ConcurrentHashMap<>();
    private final long timeoutMillis;

    public CollectorController(KafkaTemplate<String, String> kafka, ObjectMapper json,
                               @Value("${app.read-timeout-ms:10000}") long timeoutMillis, MeterRegistry metrics) {
        this.kafka = kafka;
        this.json = json;
        this.timeoutMillis = timeoutMillis;
        Gauge.builder("app.read.pending", pending, ConcurrentHashMap::size)
                .description("Read requests awaiting a Kafka reply on this collector")
                .register(metrics);
    }

    @Operation(summary = "Queue a message creation; 202 means accepted, not applied")
    @ApiResponses({@ApiResponse(responseCode = "202", description = "Command accepted"),
            @ApiResponse(responseCode = "400", description = "Invalid payload"),
            @ApiResponse(responseCode = "503", description = "Kafka unavailable or acknowledgement timed out")})
    @PostMapping
    public ResponseEntity<Void> create(@Valid @RequestBody Message message) {
        log.info("REST create received: id={}", message.id());
        publish("message-create", message.id(), message, null);
        return ResponseEntity.accepted().build();
    }

    @Operation(summary = "Queue a message update; 202 means accepted, not applied")
    @ApiResponses({@ApiResponse(responseCode = "202", description = "Command accepted"),
            @ApiResponse(responseCode = "400", description = "Invalid payload"),
            @ApiResponse(responseCode = "503", description = "Kafka unavailable or acknowledgement timed out")})
    @PutMapping
    public ResponseEntity<Void> update(@Valid @RequestBody Message message) {
        log.info("REST update received: id={}", message.id());
        publish("message-update", message.id(), message, null);
        return ResponseEntity.accepted().build();
    }

    @Operation(summary = "Queue a message deletion; 202 means accepted, not applied")
    @ApiResponses({@ApiResponse(responseCode = "202", description = "Command accepted"),
            @ApiResponse(responseCode = "400", description = "Invalid payload"),
            @ApiResponse(responseCode = "503", description = "Kafka unavailable or acknowledgement timed out")})
    @PostMapping("/delete")
    public ResponseEntity<Void> delete(@Valid @RequestBody IdRequest request) {
        log.info("REST delete received: id={}", request.id());
        publish("message-delete", request.id(), request, null);
        return ResponseEntity.accepted().build();
    }

    @Operation(summary = "Read a message asynchronously through Kafka, waiting for the handler")
    @ApiResponses({@ApiResponse(responseCode = "200", description = "Message found"),
            @ApiResponse(responseCode = "400", description = "Invalid payload"),
            @ApiResponse(responseCode = "404", description = "Message not found"),
            @ApiResponse(responseCode = "503", description = "Kafka or response unavailable"),
            @ApiResponse(responseCode = "504", description = "Handler did not respond in time")})
    @PostMapping("/read")
    public ResponseEntity<Message> read(@Valid @RequestBody IdRequest request) {
        String correlation = UUID.randomUUID().toString();
        log.info("REST read received: id={}, correlation={}", request.id(), correlation);
        CompletableFuture<String> result = new CompletableFuture<>();
        pending.put(correlation, result);
        try {
            publish("message-read", request.id(), request, correlation);
            log.debug("Waiting for read reply: id={}, correlation={}", request.id(), correlation);
            String value = result.get(timeoutMillis, TimeUnit.MILLISECONDS);
            Message message = json.readValue(value, Message.class);
            log.debug("Read completed: id={}, correlation={}, found={}", request.id(), correlation, message != null);
            return message == null ? ResponseEntity.notFound().build() : ResponseEntity.ok(message);
        } catch (TimeoutException e) {
            log.debug("Read reply timed out: id={}, correlation={}", request.id(), correlation);
            throw new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT, "Handler did not respond in time", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.debug("Read interrupted: id={}, correlation={}", request.id(), correlation);
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Request interrupted", e);
        } catch (ExecutionException | JsonProcessingException e) {
            log.debug("Read reply failed: id={}, correlation={}, error={}",
                    request.id(), correlation, e.getClass().getSimpleName());
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Could not read handler response", e);
        } finally {
            pending.remove(correlation);
        }
    }

    @KafkaListener(topics = "message-read-replies", groupId = "collector-${random.uuid}",
            properties = "auto.offset.reset=earliest")
    public void receiveReply(ConsumerRecord<String, String> record) {
        Header header = record.headers().lastHeader(CORRELATION_HEADER);
        if (header != null) {
            String correlation = new String(header.value(), StandardCharsets.UTF_8);
            CompletableFuture<String> future = pending.get(correlation);
            if (future != null) {
                log.debug("Read reply received: id={}, correlation={}", record.key(), correlation);
                future.complete(record.value());
            } else {
                log.debug("Ignoring unmatched read reply: id={}, correlation={}", record.key(), correlation);
            }
        } else {
            log.debug("Ignoring read reply without correlation header: id={}", record.key());
        }
    }

    private void publish(String topic, int id, Object payload, String correlation) {
        try {
            log.debug("Publishing command: topic={}, id={}, correlation={}", topic, id, correlation);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, Integer.toString(id), json.writeValueAsString(payload));
            if (correlation != null) record.headers().add(CORRELATION_HEADER, correlation.getBytes(StandardCharsets.UTF_8));
            kafka.send(record).get(timeoutMillis, TimeUnit.MILLISECONDS);
            log.debug("Command acknowledged by Kafka: topic={}, id={}, correlation={}", topic, id, correlation);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.debug("Command publish interrupted: topic={}, id={}, correlation={}", topic, id, correlation);
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Publish interrupted", e);
        } catch (ExecutionException | TimeoutException | JsonProcessingException
                 | org.apache.kafka.common.KafkaException | org.springframework.kafka.KafkaException e) {
            log.debug("Command publish failed: topic={}, id={}, correlation={}, error={}",
                    topic, id, correlation, e.getClass().getSimpleName());
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka did not acknowledge the command", e);
        }
    }
}


