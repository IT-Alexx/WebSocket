package com.example.wsfeed.model;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 模拟帖子。likes 使用 AtomicLong 保证多线程并发点赞下的计数安全。
 */
public class Post {

    private final long id;
    private final String title;
    private final String author;
    private final String content;
    private final AtomicLong likes;

    public Post(long id, String title, String author, String content, long initialLikes) {
        this.id = id;
        this.title = title;
        this.author = author;
        this.content = content;
        this.likes = new AtomicLong(initialLikes);
    }

    /** 原子增加点赞并返回最新总数 */
    public long addLikes(long delta) {
        return likes.addAndGet(delta);
    }

    public long getId() {
        return id;
    }

    public String getTitle() {
        return title;
    }

    public String getAuthor() {
        return author;
    }

    public String getContent() {
        return content;
    }

    public long getLikes() {
        return likes.get();
    }
}
