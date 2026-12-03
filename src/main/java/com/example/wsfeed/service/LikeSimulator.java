package com.example.wsfeed.service;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 模拟流量：开启后每秒随机产生 50~100 次点赞。
 * <p>
 * 每个 1 秒 tick 先决定本秒点赞数 N，再把 N 次点赞以随机延迟（0~999ms）
 * 投递到定时线程池中，使流量在一秒内分散到达，更接近真实场景。
 * 帖子按权重随机选择（热门帖子获得更多点赞）。
 */
@Service
public class LikeSimulator {

    private static final Logger log = LoggerFactory.getLogger(LikeSimulator.class);
    private static final int MIN_PER_SECOND = 50;
    private static final int MAX_PER_SECOND = 100;
    /** 帖子权重（与 PostService 中帖子顺序对应） */
    private static final int[] WEIGHTS = {35, 25, 20, 12, 8};

    private final PostService postService;
    private final AtomicInteger threadSeq = new AtomicInteger();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(4, r -> {
        Thread t = new Thread(r, "like-sim-" + threadSeq.incrementAndGet());
        t.setDaemon(true);
        return t;
    });
    private final AtomicLong generated = new AtomicLong();

    private volatile boolean running;
    private volatile int lastPlanned;
    private ScheduledFuture<?> ticker;

    public LikeSimulator(PostService postService) {
        this.postService = postService;
    }

    public boolean isRunning() {
        return running;
    }

    public long generated() {
        return generated.get();
    }

    public int lastPlanned() {
        return running ? lastPlanned : 0;
    }

    public synchronized boolean toggle() {
        return setRunning(!running);
    }

    public synchronized boolean setRunning(boolean on) {
        if (on == running) return running;
        if (on) {
            running = true;
            ticker = scheduler.scheduleAtFixedRate(this::tick, 0, 1, TimeUnit.SECONDS);
            log.info("模拟流量已开启：每秒 {}~{} 次点赞", MIN_PER_SECOND, MAX_PER_SECOND);
        } else {
            running = false;
            if (ticker != null) ticker.cancel(false);
            ticker = null;
            log.info("模拟流量已关闭");
        }
        return running;
    }

    private void tick() {
        try {
            ThreadLocalRandom rnd = ThreadLocalRandom.current();
            int n = rnd.nextInt(MIN_PER_SECOND, MAX_PER_SECOND + 1);
            lastPlanned = n;
            List<Long> ids = postService.ids();
            for (int i = 0; i < n; i++) {
                long postId = pick(ids, rnd);
                long delay = rnd.nextLong(1000);
                scheduler.schedule(() -> fire(postId), delay, TimeUnit.MILLISECONDS);
            }
        } catch (Throwable t) {
            // scheduleAtFixedRate 中抛出异常会导致后续不再执行，这里兜底
            log.error("模拟 tick 异常", t);
        }
    }

    private void fire(long postId) {
        if (!running) return; // 关闭后丢弃尚未执行的延迟点赞
        try {
            postService.like(postId, 1);
            generated.incrementAndGet();
        } catch (Throwable t) {
            log.error("模拟点赞异常", t);
        }
    }

    private static long pick(List<Long> ids, ThreadLocalRandom rnd) {
        int total = 0;
        for (int i = 0; i < ids.size(); i++) total += weight(i);
        int r = rnd.nextInt(total);
        for (int i = 0; i < ids.size(); i++) {
            r -= weight(i);
            if (r < 0) return ids.get(i);
        }
        return ids.get(ids.size() - 1);
    }

    private static int weight(int idx) {
        return idx < WEIGHTS.length ? WEIGHTS[idx] : 5;
    }

    @PreDestroy
    void shutdown() {
        running = false;
        scheduler.shutdownNow();
    }
}
