package com.hmdp.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.LocalDateTime;

/** 笔记评论。 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@TableName("tb_blog_comments")
public class BlogComments implements Serializable {
    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Long id;

    private Long userId;

    private Long blogId;

    // 一级评论为 0，回复记录所属一级评论的 ID。
    private Long parentId;

    // 被回复的评论 ID，一级评论为 0。
    private Long answerId;

    private String content;

    private Integer liked;

    // 0 正常，1 被举报，2 禁止查看。
    private Integer status;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;
}