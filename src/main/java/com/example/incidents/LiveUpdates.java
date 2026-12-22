package com.example.incidents;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.socket.*;
import org.springframework.web.socket.config.annotation.*;
import org.springframework.web.socket.handler.*;
import tools.jackson.databind.json.JsonMapper;

@Configuration
@EnableWebSocket
@RestController
public class LiveUpdates extends TextWebSocketHandler implements WebSocketConfigurer {
    private final Set<WebSocketSession> sessions = ConcurrentHashMap.newKeySet();
    private final IncidentRepository incidents;
    private final JsonMapper mapper;

    public LiveUpdates(IncidentRepository incidents, JsonMapper mapper) {
        this.incidents = incidents;
        this.mapper = mapper;
    }

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(this, "/live");
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        sessions.add(new ConcurrentWebSocketSessionDecorator(session, 5000, 65536));
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        sessions.removeIf(s -> s.getId().equals(session.getId()));
    }

    @GetMapping("/incidents")
    public List<Incident> all() {
        return incidents.findAll();
    }

    public void send(Incident incident) {
        TextMessage message = new TextMessage(mapper.writeValueAsString(incident));
        for (WebSocketSession s : sessions) {
            try {
                s.sendMessage(message);
            } catch (IOException e) {
                sessions.remove(s);
            }
        }
    }
}
