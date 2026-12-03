package com.example.wsfeed.service;

import com.example.wsfeed.model.Post;
import org.springframework.stereotype.Service;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 帖子数据（内存模拟）。点赞后把变动交给 {@link FeedPushService} 决定如何推送。
 */
@Service
public class PostService {

    private final Map<Long, Post> posts;
    private final FeedPushService pushService;
    private final AtomicLong totalLikeEvents = new AtomicLong();

    public PostService(FeedPushService pushService) {
        this.pushService = pushService;
        Map<Long, Post> seed = new LinkedHashMap<>();
        add(seed, new Post(1, "Spring Boot 3 虚拟线程实战", "alice", "把 Tomcat 线程池换成虚拟线程后，吞吐量提升了多少？", 1280));
        add(seed, new Post(2, "WebSocket 聚合节流的正确姿势", "bob", "高频计数场景下，逐条推送会把浏览器和网络打爆。", 864));
        add(seed, new Post(3, "Tailwind CSS 让我爱上写样式", "carol", "原子化 CSS 到底是退步还是进步？聊聊我的体会。", 512));
        add(seed, new Post(4, "一次线上 Full GC 排查记录", "dave", "从告警到定位，只用了 15 分钟。", 233));
        add(seed, new Post(5, "周末徒步：城市边缘的秘境", "eve", "附 20 张高清照片，记得带好水和防晒。", 97));
        this.posts = Collections.unmodifiableMap(seed);
    }

    private static void add(Map<Long, Post> map, Post p) {
        map.put(p.getId(), p);
    }

    public Collection<Post> all() {
        return posts.values();
    }

    public List<Long> ids() {
        return List.copyOf(posts.keySet());
    }

    public Optional<Post> find(long id) {
        return Optional.ofNullable(posts.get(id));
    }

    public boolean exists(long id) {
        return posts.containsKey(id);
    }

    public long totalLikeEvents() {
        return totalLikeEvents.get();
    }

    /**
     * 点赞：原子累加计数，然后交给推送服务（实时直推 / 聚合）。
     *
     * @return 最新点赞总数
     */
    public long like(long postId, long delta) {
        Post post = posts.get(postId);
        if (post == null) {
            throw new IllegalArgumentException("帖子不存在: " + postId);
        }
        long total = post.addLikes(delta);
        totalLikeEvents.addAndGet(delta);
        pushService.onLike(post, delta, total);
        return total;
    }
}
