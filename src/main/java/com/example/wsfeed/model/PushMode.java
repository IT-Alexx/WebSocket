package com.example.wsfeed.model;

/**
 * 推送模式
 */
public enum PushMode {
    /** 实时直推：每一次点赞变动立即推送一帧 */
    REALTIME,
    /** 1 秒聚合推送：1 秒窗口内的变动合并，窗口结束时推送一次最新总数 */
    AGGREGATED
}
