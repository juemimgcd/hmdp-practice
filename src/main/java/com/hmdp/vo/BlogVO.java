package com.hmdp.vo;

import lombok.Data;

import java.time.LocalDateTime;

/** 笔记查询结果，按接口附带作者和当前用户的点赞状态。 */
@Data
public class BlogVO {
    private Long id;
    private Long shopId;
    private Long userId;
    private String icon;
    private String name;
    private Boolean isLike;
    private String title;
    private String images;
    private String content;
    private Integer liked;
    private Integer comments;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
}