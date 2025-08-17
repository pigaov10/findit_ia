package com.findit.ia;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.socket.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class ChatWebSocketHandler implements WebSocketHandler {

    private final SecretKey key = Keys.hmacShaKeyFor(
            "my-secret-key-jwt12345678901234567890".getBytes(StandardCharsets.UTF_8)
    );

    private final Map<String, Sinks.Many<String>> rooms = new ConcurrentHashMap<>();
    private final Map<String, Deque<String>> history = new ConcurrentHashMap<>();
    private final int maxHistory = 100;

    @Override
    public Mono<Void> handle(WebSocketSession session) {
        // 1) JWT do cookie
        List<String> cookies = session.getHandshakeInfo().getCookies().get("jwt").stream()
                .map(c -> c.getValue()).toList();

        if (cookies.isEmpty()) {
            return session.close(CloseStatus.NOT_ACCEPTABLE.withReason("JWT ausente"));
        }

        String jwt = cookies.get(0);
        Claims claims;
        try {
            claims = Jwts.parserBuilder().setSigningKey(key).build().parseClaimsJws(jwt).getBody();
        } catch (Exception e) {
            return session.close(CloseStatus.NOT_ACCEPTABLE.withReason("JWT inválido"));
        }

        String tokenUserId = claims.getSubject();
        String role = Optional.ofNullable(claims.get("role", String.class)).orElse("CLIENT");

        // 2) Query params
        var uri = session.getHandshakeInfo().getUri();
        var qp = Optional.ofNullable(uri.getQuery()).orElse("");
        Map<String, String> params = parseQueryParams(qp);

        String propertyId = params.get("propertyId");
        if (propertyId == null || propertyId.isBlank()) {
            return session.close(CloseStatus.NOT_ACCEPTABLE.withReason("propertyId obrigatório"));
        }

        // Se for AGENT, pode conversar com usuário específico
        String targetUserId = tokenUserId;
        if ("AGENT".equalsIgnoreCase(role)) {
            String userIdParam = params.get("userId");
            if (userIdParam != null && !userIdParam.isBlank()) {
                targetUserId = userIdParam;
            }
        }

        String roomKey = propertyId + ":" + targetUserId;

        // 3) Recupera/cria sala
        Sinks.Many<String> sink = rooms.computeIfAbsent(roomKey,
                k -> Sinks.many().multicast().onBackpressureBuffer());

        history.computeIfAbsent(roomKey, k -> new ArrayDeque<>());

        // 4) Fluxo de entrada (mensagens do cliente)
        Flux<String> inbound = session.receive()
                .map(WebSocketMessage::getPayloadAsText)
                .doOnNext(msg -> {
                    String who = "AGENT".equalsIgnoreCase(role) ? "Agente" : "Você";
                    String payload = who + ": " + msg;

                    // salva histórico
                    Deque<String> h = history.get(roomKey);
                    synchronized (h) {
                        if (h.size() >= maxHistory) h.removeFirst();
                        h.addLast(payload);
                    }

                    sink.tryEmitNext(payload);
                })
                .doOnError(err -> sink.tryEmitNext("Sistema: erro ao receber mensagem"))
                .doOnComplete(() -> sink.tryEmitNext("Sistema: usuário saiu do chat"));

        // 5) Fluxo de saída (histórico + sala)
        Flux<WebSocketMessage> outbound = Flux.defer(() -> {
                    Deque<String> h = history.get(roomKey);
                    synchronized (h) {
                        return Flux.fromIterable(new ArrayList<>(h));
                    }
                })
                .concatWith(sink.asFlux())
                .map(session::textMessage);

        System.out.println("JWT: " + jwt);
        System.out.println("propertyId: " + propertyId);
        System.out.println("targetUserId: " + targetUserId);

        return session.send(outbound).and(inbound.then());
    }

    private Map<String, String> parseQueryParams(String query) {
        Map<String, String> map = new HashMap<>();
        if (query == null || query.isBlank()) return map;
        for (String p : query.split("&")) {
            String[] kv = p.split("=", 2);
            if (kv.length == 2) {
                map.put(kv[0], decode(kv[1]));
            }
        }
        return map;
    }

    private String decode(String s) {
        try {
            return java.net.URLDecoder.decode(s, StandardCharsets.UTF_8);
        } catch (Exception e) {
            return s;
        }
    }
}
