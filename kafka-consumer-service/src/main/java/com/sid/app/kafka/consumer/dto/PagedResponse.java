package com.sid.app.kafka.consumer.dto;

import java.util.List;
import org.springframework.data.domain.Page;

/**
 * Stable JSON shape for paged results (instead of exposing Spring Data's {@code PageImpl}).
 *
 * @param content       items of the current page
 * @param page          zero based page number
 * @param size          requested page size
 * @param totalElements number of items over all pages
 * @param totalPages    number of pages
 * @param sort          the applied sort, for example "receivedAt: DESC"
 */
public record PagedResponse<T>(
        List<T> content,
        int page,
        int size,
        long totalElements,
        int totalPages,
        String sort) {

    public static <T> PagedResponse<T> from(Page<T> page) {
        return new PagedResponse<>(
                page.getContent(),
                page.getNumber(),
                page.getSize(),
                page.getTotalElements(),
                page.getTotalPages(),
                page.getSort().toString());
    }
}
