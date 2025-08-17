package com.findit.ia;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.core.publisher.Mono;

import java.util.Map;


@Component
public class PropertyEventListener {

    private final WeaviateService weaviateService;
    private final ObjectMapper objectMapper;

    public PropertyEventListener(WeaviateService weaviateService, ObjectMapper objectMapper) {
        this.weaviateService = weaviateService;
        this.objectMapper = objectMapper;
    }

    // O RabbitMQ entrega a mensagem como String (JSON)
    @RabbitListener(queues = "property-queue")
    public void onMessage(String message) {
        try {
            Map<String, Object> property = objectMapper.readValue(message, new TypeReference<Map<String, Object>>() {});
            System.out.println("o que recebeu do rabbit" + property);
            String id = (String) property.get("id");
            System.out.println("O id é: " + id);
            property.remove("id");
            String response = weaviateService.createProperty(property, id).block();
            System.out.println(response);
        } catch (WebClientResponseException e) {
            System.out.println("Erro no POST: " + e.getStatusCode() + " - " + e.getResponseBodyAsString());
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
