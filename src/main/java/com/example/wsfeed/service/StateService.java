package com.example.wsfeed.service;

import org.springframework.stereotype.Service;

import java.util.Map;

/**
 * 汇总全局状态（推送模式、模拟开关、统计），供 REST 与 WebSocket 共用。
 */
@Service
public class StateService {

    private final FeedPushService pushService;
    private final LikeSimulator simulator;
    private final PostService postService;

    public StateService(FeedPushService pushService, LikeSimulator simulator, PostService postService) {
        this.pushService = pushService;
        this.simulator = simulator;
        this.postService = postService;
    }

    /** REST 返回的完整状态 */
    public Map<String, Object> snapshot() {
        Map<String, Object> m = FeedPushService.message("STATE");
        m.put("mode", pushService.getMode());
        m.put("simRunning", simulator.isRunning());
        m.put("simLikesLastSecond", simulator.lastPlanned());
        m.put("simLikesGenerated", simulator.generated());
        m.put("totalLikeEvents", postService.totalLikeEvents());
        m.put("connections", pushService.connectionCount());
        m.put("framesSent", pushService.framesSent());
        m.put("ts", System.currentTimeMillis());
        return m;
    }

    /** 通过 WebSocket 广播给所有客户端的轻量状态帧 */
    public Map<String, Object> stateMessage() {
        Map<String, Object> m = FeedPushService.message("STATE");
        m.put("mode", pushService.getMode());
        m.put("simRunning", simulator.isRunning());
        m.put("ts", System.currentTimeMillis());
        return m;
    }

    public void broadcastState() {
        pushService.broadcast(stateMessage());
    }
}
