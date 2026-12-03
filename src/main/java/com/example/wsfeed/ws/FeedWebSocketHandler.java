package com.example.wsfeed.ws;

import com.example.wsfeed.service.FeedPushService;
import com.example.wsfeed.service.PostService;
import com.example.wsfeed.service.StateService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 原生 WebSocket 端点 /ws/feed
 *
 * <pre>
 * 客户端 -> 服务端：
 *   {"type":"SUB",   "postId": 1}
 *   {"type":"SUB",   "postIds": [1,2,3]}
 *   {"type":"SUB",   "postIds": "*"}          // 订阅全部
 *   {"type":"UNSUB", "postIds": [2]}
 *   {"type":"PING"}
 *
 * 服务端 -> 客户端：
 *   WELCOME  连接建立后的初始快照（帖子列表、当前模式、模拟开关）
 *   ACK      订阅 / 退订确认，subscribed 为当前全部订阅
 *   LIKE     实时直推模式下的单次点赞变动
 *   AGG      1 秒聚合模式下的合并变动（updates 数组）
 *   STATE    模式 / 模拟开关变化广播
 *   PONG / ERROR
 * </pre>
 */
@Component
public class FeedWebSocketHandler extends TextWebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(FeedWebSocketHandler.class);

    private final ObjectMapper mapper;
    private final FeedPushService pushService;
    private final PostService postService;
    private final StateService stateService;

    public FeedWebSocketHandler(ObjectMapper mapper, FeedPushService pushService,
                                PostService postService, StateService stateService) {
        this.mapper = mapper;
        this.pushService = pushService;
        this.postService = postService;
        this.stateService = stateService;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        pushService.register(session);
        Map<String, Object> welcome = FeedPushService.message("WELCOME");
        welcome.put("sessionId", session.getId());
        welcome.putAll(without(stateService.stateMessage(), "type"));
        welcome.put("posts", postService.all());
        welcome.put("hint", "发送 {\"type\":\"SUB\",\"postIds\":[1,2]} 订阅帖子，UNSUB 退订");
        pushService.sendTo(session.getId(), welcome);
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) {
        String sid = session.getId();
        JsonNode node;
        try {
            node = mapper.readTree(message.getPayload());
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            sendError(sid, "非法 JSON: " + e.getOriginalMessage());
            return;
        }
        if (node == null || !node.isObject()) {
            sendError(sid, "消息必须是 JSON 对象");
            return;
        }

        String type = node.path("type").asText("").trim().toUpperCase();
        switch (type) {
            case "SUB", "UNSUB" -> handleSubscription(sid, type, node);
            case "PING" -> {
                Map<String, Object> pong = FeedPushService.message("PONG");
                pong.put("ts", System.currentTimeMillis());
                pushService.sendTo(sid, pong);
            }
            default -> sendError(sid, "未知指令 type=" + type + "，支持 SUB / UNSUB / PING");
        }
    }

    private void handleSubscription(String sid, String type, JsonNode node) {
        Set<Long> requested = parseIds(node);
        if (requested.isEmpty()) {
            sendError(sid, type + " 缺少 postId / postIds");
            return;
        }
        List<Long> valid = new ArrayList<>();
        List<Long> invalid = new ArrayList<>();
        for (Long id : requested) {
            (postService.exists(id) ? valid : invalid).add(id);
        }

        Set<Long> current = "SUB".equals(type)
                ? pushService.subscribe(sid, valid)
                : pushService.unsubscribe(sid, valid);

        Map<String, Object> ack = FeedPushService.message("ACK");
        ack.put("action", type);
        ack.put("postIds", valid);
        if (!invalid.isEmpty()) ack.put("invalid", invalid);
        ack.put("subscribed", current);
        pushService.sendTo(sid, ack);
        log.debug("会话 {} {} {} -> 当前订阅 {}", sid, type, valid, current);
    }

    private Set<Long> parseIds(JsonNode node) {
        Set<Long> ids = new LinkedHashSet<>();
        for (String field : new String[]{"postIds", "postId"}) {
            JsonNode v = node.get(field);
            if (v == null || v.isNull()) continue;
            if (v.isTextual() && ("*".equals(v.asText()) || "ALL".equalsIgnoreCase(v.asText()))) {
                ids.addAll(postService.ids());
            } else if (v.isArray()) {
                v.forEach(e -> {
                    if (e.canConvertToLong() || e.isTextual()) addId(ids, e.asText());
                });
            } else {
                addId(ids, v.asText());
            }
        }
        return ids;
    }

    private static void addId(Set<Long> ids, String raw) {
        try {
            ids.add(Long.parseLong(raw.trim()));
        } catch (NumberFormatException ignore) {
            // 忽略非法 id
        }
    }

    private void sendError(String sid, String msg) {
        Map<String, Object> err = FeedPushService.message("ERROR");
        err.put("message", msg);
        pushService.sendTo(sid, err);
    }

    private static Map<String, Object> without(Map<String, Object> m, String key) {
        m.remove(key);
        return m;
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        log.warn("WS 传输错误 id={}: {}", session.getId(), exception.getMessage());
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        pushService.unregister(session.getId());
    }
}
