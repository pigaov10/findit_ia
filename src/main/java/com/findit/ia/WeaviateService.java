package com.findit.ia;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Service
public class WeaviateService {
    private final WebClient webClient;

    public WeaviateService() {
        this.webClient = WebClient.builder()
                .baseUrl("http://localhost:8080/v1")
                .build();
    }

    public Mono<String> createProperty(Map<String, Object> property, String id) {
        return webClient.post()
                .uri("/objects")
                .bodyValue(Map.of(
                        "class", "Property",
                        "id", id,
                        "properties", property
                ))
                .retrieve()
                .bodyToMono(String.class);
    }

    public Mono<String> createSchema() {
        Map<String, Object> schema = Map.of(
                "class", "Property",
                "description", "Properties Available",
                "properties", List.of(
                        Map.of("name", "title", "dataType", List.of("text")),
                        Map.of("name", "description", "dataType", List.of("text")),
                        Map.of("name", "price", "dataType", List.of("number")),
                        Map.of("name", "city", "dataType", List.of("text")),
                        Map.of("name", "district", "dataType", List.of("text")),
                        Map.of("name", "propertyType", "dataType", List.of("text")),
                        Map.of("name", "bedrooms", "dataType", List.of("int")),
                        Map.of("name", "bathrooms", "dataType", List.of("int")),
                        Map.of("name", "area", "dataType", List.of("number")),
                        Map.of("name", "yearBuilt", "dataType", List.of("int")),
                        Map.of("name", "condition", "dataType", List.of("text")),
                        Map.of("name", "features", "dataType", List.of("text[]")),
                        Map.of("name", "furnished", "dataType", List.of("boolean")),
                        Map.of("name", "floor", "dataType", List.of("int")),
                        Map.of("name", "energyCertificate", "dataType", List.of("text")),
                        Map.of("name", "latitude", "dataType", List.of("number")),
                        Map.of("name", "longitude", "dataType", List.of("number")),
                        Map.of("name", "nearby", "dataType", List.of("text[]"))
                )
        );

        return webClient.post()
                .uri("http://localhost:8080/v1/schema") // endpoint correto
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(schema)
                .retrieve()
                .bodyToMono(String.class);
    }
    /*
    public Mono<String> searchSimilar(String query) {
        String lowerQuery = query.toLowerCase();

        // Detecta filtros literais
        String propertyType = null;
        Integer bedrooms = null;
        String city = null;

        if (lowerQuery.contains("apartamento")) propertyType = "Apartamento";
        else if (lowerQuery.contains("casa")) propertyType = "Casa";

        if (lowerQuery.matches(".*t(\\d).*")) {
            bedrooms = Integer.parseInt(lowerQuery.replaceAll(".*t(\\d).*", "$1"));
        }

        List<String> cities = List.of("porto", "braga", "lisboa", "coimbra");
        for (String c : cities) {
            if (lowerQuery.contains(c)) {
                city = c.substring(0, 1).toUpperCase() + c.substring(1);
                break;
            }
        }

        // Monta filtros corretos para Weaviate
        List<String> operands = new ArrayList<>();
        if (propertyType != null)
            operands.add("{ path: [\"propertyType\"], operator: Equal, valueString: \"" + propertyType + "\" }");
        if (bedrooms != null)
            operands.add("{ path: [\"bedrooms\"], operator: Equal, valueInt: " + bedrooms + " }");
        if (city != null)
            operands.add("{ path: [\"city\"], operator: Equal, valueString: \"" + city + "\" }");

        String whereClause = "";
        if (!operands.isEmpty()) {
            whereClause = "where: { operator: And, operands: [" + String.join(",", operands) + "] }";
        }

        // Texto semântico
        String semanticText = query;
        if (propertyType != null) semanticText = semanticText.replaceAll("(?i)" + propertyType, "");
        if (bedrooms != null) semanticText = semanticText.replaceAll("(?i)T\\d", "");
        if (city != null) semanticText = semanticText.replaceAll("(?i)" + city, "");

        String graphqlQuery = "{ Get { Property(" + whereClause + ", nearText: {concepts:[\"" + semanticText.trim() + "\"]}) { title description price city district propertyType bedrooms } } }";

        return webClient.post()
                .uri("/graphql")
                .bodyValue(Map.of("query", graphqlQuery))
                .retrieve()
                .bodyToMono(String.class);
    } */

    public Mono<String> searchSimilar(String query, Double minAccuracy) {
        String lowerQuery = query.toLowerCase();

        // Detecta filtros literais
        final String propertyType;
        final Integer bedrooms;
        final String city;
        final String district;

        if (lowerQuery.contains("apartamento")) propertyType = "Apartamento";
        else if (lowerQuery.contains("casa")) propertyType = "Casa";
        else propertyType = null;

        if (lowerQuery.matches(".*t(\\d).*")) {
            bedrooms = Integer.parseInt(lowerQuery.replaceAll(".*t(\\d).*", "$1"));
        } else {
            bedrooms = null;
        }

        List<String> cities = List.of("porto", "braga", "lisboa", "coimbra");
        String tempCity = null;
        String tempDistrict = null;
        for (String c : cities) {
            if (lowerQuery.contains(c)) {
                tempCity = c.substring(0, 1).toUpperCase() + c.substring(1);
                tempDistrict = null; // não pegamos distrito aqui
                break;
            }
        }
        city = tempCity;
        district = "Boavista"; // exemplo fixo, você pode extrair do query

        // Monta filtros Weaviate
        List<String> operands = new ArrayList<>();
        if (propertyType != null)
            operands.add("{ path: [\"propertyType\"], operator: Equal, valueString: \"" + propertyType + "\" }");
        if (bedrooms != null)
            operands.add("{ path: [\"bedrooms\"], operator: Equal, valueInt: " + bedrooms + " }");
        if (city != null)
            operands.add("{ path: [\"city\"], operator: Equal, valueString: \"" + city + "\" }");
        if (district != null)
            operands.add("{ path: [\"district\"], operator: Equal, valueString: \"" + district + "\" }");

        String whereClause = "";
        if (!operands.isEmpty()) {
            whereClause = "where: { operator: And, operands: [" + String.join(",", operands) + "] }";
        }

        // Texto semântico
        String semanticText = query;
        if (propertyType != null) semanticText = semanticText.replaceAll("(?i)" + propertyType, "");
        if (bedrooms != null) semanticText = semanticText.replaceAll("(?i)T\\d", "");
        if (city != null) semanticText = semanticText.replaceAll("(?i)" + city, "");
        if (district != null) semanticText = semanticText.replaceAll("(?i)" + district, "");

        String graphqlQuery = "{ Get { Property(" + whereClause + ", nearText: {concepts:[\"" + semanticText.trim() + "\"]}) { title description price city district propertyType bedrooms _additional { id certainty } } } }";

        final Double finalMinAccuracy = minAccuracy; // torna final para usar no lambda

        return webClient.post()
                .uri("/graphql")
                .bodyValue(Map.of("query", graphqlQuery))
                .retrieve()
                .bodyToMono(new ParameterizedTypeReference<Map<String, Object>>() {})
                .map(response -> {
                    Map<String, Object> data = (Map<String, Object>) response.get("data");
                    Map<String, Object> get = (Map<String, Object>) data.get("Get");
                    List<Map<String, Object>> properties = (List<Map<String, Object>>) get.get("Property");

                    List<Map<String, Object>> filtered = new ArrayList<>();
                    for (Map<String, Object> prop : properties) {
                        Map<String, Object> additional = (Map<String, Object>) prop.get("_additional");
                        double certainty = ((Number) additional.get("certainty")).doubleValue();

                        // Boost manual
                        if (city != null && city.equalsIgnoreCase((String) prop.get("city"))) certainty += 0.15;
                        if (district != null && district.equalsIgnoreCase((String) prop.get("district"))) certainty += 0.15;
                        if (bedrooms != null && bedrooms.equals(prop.get("bedrooms"))) certainty += 0.1;

                        if (certainty > 1.0) certainty = 1.0;
                        additional.put("certainty", certainty);

                        if (finalMinAccuracy == null || certainty >= finalMinAccuracy) {
                            filtered.add(prop);
                        }
                    }

                    try {
                        ObjectMapper mapper = new ObjectMapper();
                        return mapper.writeValueAsString(
                                Map.of("data", Map.of("Get", Map.of("Property", filtered)))
                        );
                    } catch (JsonProcessingException e) {
                        throw new RuntimeException(e);
                    }
                });
    }

}
