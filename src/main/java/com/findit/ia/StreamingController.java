package com.findit.ia;

import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import org.springframework.web.reactive.function.client.WebClient;
import java.time.Duration;

@RestController
@CrossOrigin("*")
public class StreamingController {

    private final WebClient webClient = WebClient.builder()
            .baseUrl("http://localhost:11434")
            .build();

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<String> streamData(@RequestParam String message) {
        String systemPrompt = """
        Você é um agente imobiliário.
        Extraia as palavras-chave da frase do usuário.
        Responda SOMENTE com um JSON no formato:
        ["keyword1", "keyword2", "keyword3"]
        Não adicione nenhum texto antes ou depois.
        Frase: %s
        """.formatted(message);

        return webClient.post()
                .uri("/api/generate")
                .bodyValue(new GenerateRequest(systemPrompt))
                .retrieve()
                .bodyToFlux(OllamaChunk.class)
                .map(OllamaChunk::getResponse)
                .filter(resp -> resp != null && !resp.isBlank())
                .reduce("", (acc, chunk) -> acc + chunk) // Junta todos os pedaços
                .flatMapMany(full -> Flux.just(full.trim())); // Retorna como um único JSON
    }

    // Classe para mapear o JSON retornado pelo Ollama
    static class OllamaChunk {
        private String model;
        private String created_at;
        private String response;
        private Boolean done;

        public String getResponse() { return response; }
        public void setResponse(String response) { this.response = response; }
        // getters/setters para os outros campos se precisar
    }

    // Classe auxiliar para a requisição ao Ollama
    static class GenerateRequest {
        private String model = "llama3"; // Modelo selecionado
        private String prompt;

        public GenerateRequest(String prompt) {
            this.prompt = prompt;
        }

        // Getters e setters (necessários para serialização JSON)
        public String getModel() { return model; }
        public String getPrompt() { return prompt; }
        public void setModel(String model) { this.model = model; }
        public void setPrompt(String prompt) { this.prompt = prompt; }
    }
}
