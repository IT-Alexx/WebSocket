package com.example.wsfeed.web;

import com.example.wsfeed.model.Post;
import com.example.wsfeed.model.PushMode;
import com.example.wsfeed.service.FeedPushService;
import com.example.wsfeed.service.LikeSimulator;
import com.example.wsfeed.service.PostService;
import com.example.wsfeed.service.StateService;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Collection;
import java.util.Map;

@RestController
@RequestMapping("/api")
public class ApiController {

    private final PostService postService;
    private final FeedPushService pushService;
    private final LikeSimulator simulator;
    private final StateService stateService;

    public ApiController(PostService postService, FeedPushService pushService,
                         LikeSimulator simulator, StateService stateService) {
        this.postService = postService;
        this.pushService = pushService;
        this.simulator = simulator;
        this.stateService = stateService;
    }

    @GetMapping("/posts")
    public Collection<Post> posts() {
        return postService.all();
    }

    @GetMapping("/state")
    public Map<String, Object> state() {
        return stateService.snapshot();
    }

    /**
     * 切换模拟流量。不带参数时取反；也可传 ?on=true / ?on=false 显式设置。
     * 同时支持 GET（方便浏览器直接访问）和 POST。
     */
    @RequestMapping(value = "/sim/toggle", method = {RequestMethod.GET, RequestMethod.POST})
    public Map<String, Object> toggleSim(@RequestParam(required = false) Boolean on) {
        if (on == null) simulator.toggle();
        else simulator.setRunning(on);
        stateService.broadcastState();
        return stateService.snapshot();
    }

    /** 在 REALTIME 与 AGGREGATED 之间切换 */
    @RequestMapping(value = "/mode/toggle", method = {RequestMethod.GET, RequestMethod.POST})
    public Map<String, Object> toggleMode() {
        PushMode next = pushService.getMode() == PushMode.REALTIME ? PushMode.AGGREGATED : PushMode.REALTIME;
        return applyMode(next);
    }

    /** 显式设置推送模式：?value=REALTIME | AGGREGATED */
    @PostMapping("/mode")
    public Map<String, Object> setMode(@RequestParam String value) {
        PushMode mode;
        try {
            mode = PushMode.valueOf(value.trim().toUpperCase());
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "value 只能是 REALTIME 或 AGGREGATED");
        }
        return applyMode(mode);
    }

    /** 手动点赞（便于不开模拟时单步观察） */
    @PostMapping("/posts/{id}/like")
    public Map<String, Object> like(@PathVariable long id) {
        if (!postService.exists(id)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "帖子不存在: " + id);
        }
        long total = postService.like(id, 1);
        return Map.of("postId", id, "likes", total);
    }

    private Map<String, Object> applyMode(PushMode mode) {
        if (pushService.getMode() != mode) {
            pushService.setMode(mode);
            stateService.broadcastState();
        }
        return stateService.snapshot();
    }
}
