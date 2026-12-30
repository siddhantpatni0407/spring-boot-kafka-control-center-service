package com.sid.app.kafka.consumer.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.sid.app.kafka.consumer.dto.EventResponse;
import com.sid.app.kafka.consumer.dto.PagedResponse;
import com.sid.app.kafka.consumer.entity.EventProcessingStatus;
import com.sid.app.kafka.consumer.exception.EventNotFoundException;
import com.sid.app.kafka.consumer.exception.GlobalExceptionHandler;
import com.sid.app.kafka.consumer.service.EventQueryService;
import com.sid.app.kafka.consumer.service.EventReplayService;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

/** Web layer test of the event API: paging, sorting, status filter and error responses. */
@WebMvcTest(EventController.class)
@Import(GlobalExceptionHandler.class)
class EventControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private EventQueryService queryService;

    @MockitoBean
    private EventReplayService replayService;

    private EventResponse sampleEvent() {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        return new EventResponse(1L, "evt-1", "ORDER_CREATED", "{}", "corr", "svc", "demo_events", 1, 5L,
                EventProcessingStatus.PROCESSED, now, now, null, now, now);
    }

    @Test
    void returnsPagedEventsAndPassesSortAndPaging() throws Exception {
        PagedResponse<EventResponse> page = new PagedResponse<>(List.of(sampleEvent()), 1, 5, 11, 3, "eventType: ASC");
        when(queryService.findAll(any())).thenReturn(page);

        mockMvc.perform(get("/api/events?page=1&size=5&sort=eventType,asc"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.content[0].eventId").value("evt-1"))
                .andExpect(jsonPath("$.totalElements").value(11));

        // the request parameters must arrive in the service as a Pageable
        ArgumentCaptor<Pageable> captor = ArgumentCaptor.forClass(Pageable.class);
        verify(queryService).findAll(captor.capture());
        Pageable pageable = captor.getValue();
        assertThat(pageable.getPageNumber()).isEqualTo(1);
        assertThat(pageable.getPageSize()).isEqualTo(5);
        assertThat(pageable.getSort().getOrderFor("eventType").getDirection()).isEqualTo(Sort.Direction.ASC);
    }

    @Test
    void returns404ForUnknownEvent() throws Exception {
        when(queryService.findByEventId("nope")).thenThrow(new EventNotFoundException("nope"));

        mockMvc.perform(get("/api/events/nope"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.title").value("Event not found"));
    }

    @Test
    void filtersByStatusIgnoringCase() throws Exception {
        when(queryService.findByStatus(eq(EventProcessingStatus.FAILED), any()))
                .thenReturn(new PagedResponse<>(List.of(), 0, 20, 0, 0, "UNSORTED"));

        mockMvc.perform(get("/api/events/status/failed")).andExpect(status().isOk());
    }

    @Test
    void rejectsUnknownStatus() throws Exception {
        mockMvc.perform(get("/api/events/status/bogus")).andExpect(status().isBadRequest());
    }
}
