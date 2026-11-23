package hu.unimiskolc.dwa.search_service;

import java.util.List;

public record SearchResult(long total, int page, int size, List<ProductDocument> items) {
}
