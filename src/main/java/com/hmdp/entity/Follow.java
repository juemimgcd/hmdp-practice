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

/** 关注关系。 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@TableName("tb_follow")
public class Follow implements Serializable {
    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.AUTO)
    private Long id;

    // 发起关注的用户。
    private Long userId;

    // 被关注的用户。
    private Long followUserId;

    private LocalDateTime createTime;
}