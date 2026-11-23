package hu.unimiskolc.dwa.search_service;

import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import lombok.RequiredArgsConstructor;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.elasticsearch.client.elc.NativeQuery;
import org.springframework.data.elasticsearch.core.ElasticsearchOperations;
import org.springframework.data.elasticsearch.core.SearchHit;
import org.springframework.data.elasticsearch.core.SearchHits;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/search")
@RequiredArgsConstructor
public class SearchController {

    private final ProductSearchRepository repository;
    private final ElasticsearchOperations operations;

    @GetMapping
    public SearchResult search(@RequestParam(required = false) String q,
                               @RequestParam(required = false) String category,
                               @RequestParam(required = false) Double minPrice,
                               @RequestParam(required = false) Double maxPrice,
                               @RequestParam(defaultValue = "0") int page,
                               @RequestParam(defaultValue = "10") int size) {

        Pageable pageable = PageRequest.of(page, size);

        // simple case: category only - a derived repository method is enough
        if (hasText(category) && !hasText(q) && minPrice == null && maxPrice == null) {
            Page<ProductDocument> result = repository.findByCategory(category, pageable);
            return new SearchResult(result.getTotalElements(), page, size, result.getContent());
        }

        // combined case: text + category + price range, built with ElasticsearchOperations
        NativeQuery query = NativeQuery.builder()
                .withQuery(buildQuery(q, category, minPrice, maxPrice))
                .withPageable(pageable)
                .build();

        SearchHits<ProductDocument> hits = operations.search(query, ProductDocument.class);
        List<ProductDocument> items = hits.getSearchHits().stream()
                .map(SearchHit::getContent)
                .toList();
        return new SearchResult(hits.getTotalHits(), page, size, items);
    }

    private Query buildQuery(String q, String category, Double minPrice, Double maxPrice) {
        return Query.of(root -> root.bool(bool -> {
            if (hasText(q)) {
                bool.must(match -> match.multiMatch(mm -> mm.query(q).fields("name", "description")));
            }
            if (hasText(category)) {
                bool.filter(filter -> filter.term(term -> term.field("category").value(category)));
            }
            if (minPrice != null || maxPrice != null) {
                bool.filter(filter -> filter.range(range -> range.number(number -> {
                    number.field("price");
                    if (minPrice != null) {
                        number.gte(minPrice);
                    }
                    if (maxPrice != null) {
                        number.lte(maxPrice);
                    }
                    return number;
                })));
            }
            return bool;
        }));
    }

    private boolean hasText(String value) {
        return value != null && !value.isBlank();
    }
}
