package com.example.wsfeed.service;

import com.example.wsfeed.model.Post;
import com.example.wsfeed.model.PushMode;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 推送核心：
 * <ul>
 *     <li>管理 WebSocket 会话与每个会话的帖子订阅集合</li>
 *     <li>REALTIME：每次点赞立即向订阅者推送一帧 LIKE</li>
 *     <li>AGGREGATED：点赞增量先累积在 pending 里，由单线程定时器每 1 秒 flush 一次，
 *         每个会话只收到一帧 AGG（包含其订阅帖子在该窗口内的合并增量与最新总数）</li>
 * </ul>
 */
@Service
public class FeedPushService {

    private static final Logger log = LoggerFactory.getLogger(FeedPushService.class);

    /** 聚合窗口 */
    public static final long WINDOW_MS = 1000;
    /** 单个会话发送超时 & 缓冲上限（慢客户端保护） */
    private static final int SEND_TIME_LIMIT_MS = 5_000;
    private static final int BUFFER_SIZE_LIMIT = 1024 * 1024;

    private final ObjectMapper mapper;
    private final Map<String, ClientSession> clients = new ConcurrentHashMap<>();
    private final Map<Long, Pending> pending = new ConcurrentHashMap<>();
    private final AtomicLong framesSent = new AtomicLong();
    private final ScheduledExecutorService flusher = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "agg-flusher");
        t.setDaemon(true);
        return t;
    });

    private volatile PushMode mode = PushMode.REALTIME;

    public FeedPushService(ObjectMapper mapper) {
        this.mapper = mapper;
    }

    // ------------------------------------------------------------------ lifecycle

    @PostConstruct
    void start() {
        flusher.scheduleAtFixedRate(() -> {
            try {
                flush();
            } catch (Throwable t) {
                log.error("聚合 flush 失败", t);
            }
        }, WINDOW_MS, WINDOW_MS, TimeUnit.MILLISECONDS);
    }

    @PreDestroy
    void stop() {
        flusher.shutdownNow();
    }

    // ------------------------------------------------------------------ session & subscription

    public void register(WebSocketSession raw) {
        // WebSocketSession 并非线程安全，多线程并发 sendMessage 需用装饰器串行化
        WebSocketSession safe = new ConcurrentWebSocketSessionDecorator(raw, SEND_TIME_LIMIT_MS, BUFFER_SIZE_LIMIT);
        clients.put(raw.getId(), new ClientSession(safe));
        log.info("WS 连接建立 id={} remote={} 当前连接数={}", raw.getId(), raw.getRemoteAddress(), clients.size());
    }

    public void unregister(String sessionId) {
        if (clients.remove(sessionId) != null) {
            log.info("WS 连接关闭 id={} 当前连接数={}", sessionId, clients.size());
        }
    }

    public Set<Long> subscribe(String sessionId, Collection<Long> postIds) {
        ClientSession c = clients.get(sessionId);
        if (c == null) return Set.of();
        c.subs.addAll(postIds);
        return new TreeSet<>(c.subs);
    }

    public Set<Long> unsubscribe(String sessionId, Collection<Long> postIds) {
        ClientSession c = clients.get(sessionId);
        if (c == null) return Set.of();
        c.subs.removeAll(postIds);
        return new TreeSet<>(c.subs);
    }

    public int connectionCount() {
        return clients.size();
    }

    public long framesSent() {
        return framesSent.get();
    }

    // ------------------------------------------------------------------ mode

    public PushMode getMode() {
        return mode;
    }

    public synchronized PushMode setMode(PushMode newMode) {
        PushMode old = this.mode;
        this.mode = newMode;
        if (old == PushMode.AGGREGATED && newMode == PushMode.REALTIME) {
            // 切回实时模式时，把聚合窗口里残留的变动立即推出去
            flush();
        }
        log.info("推送模式切换: {} -> {}", old, newMode);
        return newMode;
    }

    // ------------------------------------------------------------------ like events

    /** 由 PostService 在每次点赞后调用（可能来自多个线程并发） */
    public void onLike(Post post, long delta, long total) {
        if (mode == PushMode.REALTIME) {
            pushRealtime(post, delta, total);
        } else {
            pending.computeIfAbsent(post.getId(), k -> new Pending(post)).delta.addAndGet(delta);
        }
    }

    private void pushRealtime(Post post, long delta, long total) {
        String json = null;
        for (ClientSession c : clients.values()) {
            if (!c.subs.contains(post.getId())) continue;
            if (json == null) {
                Map<String, Object> m = message("LIKE");
                m.put("mode", PushMode.REALTIME);
                m.put("postId", post.getId());
                m.put("likes", total);
                m.put("delta", delta);
                m.put("ts", System.currentTimeMillis());
                json = toJson(m);
            }
            send(c, json);
        }
    }

    /**
     * 聚合 flush：取出每个帖子窗口内的累计增量（getAndSet(0) 原子清零，不丢计数），
     * 读取最新总数，然后为每个会话按其订阅过滤后合并成一帧发送。
     */
    public synchronized void flush() {
        if (pending.isEmpty()) return;

        List<Map<String, Object>> updates = new ArrayList<>();
        for (Pending p : pending.values()) {
            long d = p.delta.getAndSet(0);
            if (d <= 0) continue;
            Map<String, Object> u = new LinkedHashMap<>();
            u.put("postId", p.post.getId());
            u.put("likes", p.post.getLikes());
            u.put("delta", d);
            updates.add(u);
        }
        if (updates.isEmpty()) return;
        updates.sort(Comparator.comparingLong(u -> (Long) u.get("postId")));

        long ts = System.currentTimeMillis();
        for (ClientSession c : clients.values()) {
            List<Map<String, Object>> mine = new ArrayList<>();
            long sum = 0;
            for (Map<String, Object> u : updates) {
                if (c.subs.contains((Long) u.get("postId"))) {
                    mine.add(u);
                    sum += (Long) u.get("delta");
                }
            }
            if (mine.isEmpty()) continue;
            Map<String, Object> m = message("AGG");
            m.put("mode", PushMode.AGGREGATED);
            m.put("windowMs", WINDOW_MS);
            m.put("mergedLikes", sum);
            m.put("updates", mine);
            m.put("ts", ts);
            send(c, toJson(m));
        }
    }

    // ------------------------------------------------------------------ send helpers

    public void sendTo(String sessionId, Object payload) {
        ClientSession c = clients.get(sessionId);
        if (c != null) send(c, toJson(payload));
    }

    public void broadcast(Object payload) {
        String json = toJson(payload);
        for (ClientSession c : clients.values()) {
            send(c, json);
        }
    }

    private void send(ClientSession c, String json) {
        WebSocketSession s = c.session;
        if (!s.isOpen()) {
            clients.remove(s.getId());
            return;
        }
        try {
            s.sendMessage(new TextMessage(json));
            framesSent.incrementAndGet();
        } catch (IOException | RuntimeException e) {
            // 包括 SessionLimitExceededException（慢客户端缓冲溢出）
            log.warn("发送失败，关闭会话 id={}: {}", s.getId(), e.getMessage());
            clients.remove(s.getId());
            try {
                s.close(CloseStatus.SESSION_NOT_RELIABLE);
            } catch (IOException ignore) {
                // ignore
            }
        }
    }

    public static Map<String, Object> message(String type) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("type", type);
        return m;
    }

    private String toJson(Object o) {
        try {
            return mapper.writeValueAsString(o);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    // ------------------------------------------------------------------ inner types

    private static final class ClientSession {
        final WebSocketSession session;
        final Set<Long> subs = ConcurrentHashMap.newKeySet();

        ClientSession(WebSocketSession session) {
            this.session = session;
        }
    }

    private static final class Pending {
        final Post post;
        final AtomicLong delta = new AtomicLong();

        Pending(Post post) {
            this.post = post;
        }
    }
}
