package com.findit.ia;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.Map;

@RestController
@RequestMapping("/weaviate")
public class WeaviateController {
    private final WeaviateService weaviateService;

    public WeaviateController(WeaviateService weaviateService) {
        this.weaviateService = weaviateService;
    }

    // Criar property no Weaviate
    @PostMapping
    public Mono<String> createProperty(@RequestBody Map<String, Object> property,
                                       @RequestParam(required = true) String id) {
        System.out.println("id" + id);
        return weaviateService.createProperty(property, id);
    }

    @GetMapping
    public Mono<String> createSchema() {
        return weaviateService.createSchema();
    }

    // Buscar property por similaridade semântica
    @GetMapping("/search")
    public Mono<String> searchSimilar(@RequestParam String q) {
        return weaviateService.searchSimilar(q, 0.1);
    }
}
