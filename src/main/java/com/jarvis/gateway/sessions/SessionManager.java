package com.jarvis.gateway.sessions;

import org.springframework.stereotype.Component;
import org.springframework.web.socket.WebSocketSession;

import java.util.Collection;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Component
public class SessionManager {

    private final ConcurrentMap<String, GatewaySession> sessions = new ConcurrentHashMap<>();

    public GatewaySession connect(WebSocketSession webSocketSession) {
        GatewaySession gatewaySession = new GatewaySession(webSocketSession.getId());
        sessions.put(webSocketSession.getId(), gatewaySession);
        return gatewaySession;
    }

    public Optional<GatewaySession> find(String sessionId) {
        return Optional.ofNullable(sessions.get(sessionId));
    }

    public GatewaySession require(String sessionId) {
        GatewaySession session = sessions.get(sessionId);
        if (session == null) {
            throw new IllegalStateException("Unknown gateway session: " + sessionId);
        }
        return session;
    }

    public void disconnect(String sessionId) {
        GatewaySession session = sessions.remove(sessionId);
        if (session != null) {
            session.disconnect();
        }
    }

    public Collection<GatewaySession> activeSessions() {
        return sessions.values();
    }
}
