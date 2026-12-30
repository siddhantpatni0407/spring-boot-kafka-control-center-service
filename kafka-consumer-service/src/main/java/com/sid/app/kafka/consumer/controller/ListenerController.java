package com.sid.app.kafka.consumer.controller;

import com.sid.app.kafka.consumer.dto.ListenerInfoResponse;
import com.sid.app.kafka.consumer.service.ListenerControlService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Kafka listener control. Reading is open; POST operations need the admin credentials
 * (see {@code AdminAccessInterceptor}).
 */
@RestController
@RequestMapping("/api/consumer/listeners")
@Tag(name = "Listeners", description = "Inspect and control the Kafka listeners (POST needs admin Basic auth)")
public class ListenerController {

    private final ListenerControlService listeners;

    public ListenerController(ListenerControlService listeners) {
        this.listeners = listeners;
    }

    @GetMapping
    @Operation(summary = "All listeners with state, group and assigned partitions")
    public List<ListenerInfoResponse> list() {
        return listeners.list();
    }

    @GetMapping("/{id}")
    @Operation(summary = "One listener")
    public ListenerInfoResponse get(@PathVariable String id) {
        return listeners.get(id);
    }

    @PostMapping("/{id}/pause")
    @Operation(summary = "Pause fetching; the listener keeps its partitions")
    public ListenerInfoResponse pause(@PathVariable String id) {
        return listeners.pause(id);
    }

    @PostMapping("/{id}/resume")
    @Operation(summary = "Resume a paused listener")
    public ListenerInfoResponse resume(@PathVariable String id) {
        return listeners.resume(id);
    }

    @PostMapping("/{id}/stop")
    @Operation(summary = "Stop the listener and leave the consumer group")
    public ListenerInfoResponse stop(@PathVariable String id) {
        return listeners.stop(id);
    }

    @PostMapping("/{id}/start")
    @Operation(summary = "Start a stopped listener and rejoin the consumer group")
    public ListenerInfoResponse start(@PathVariable String id) {
        return listeners.start(id);
    }
}
