package com.hmdp.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.LocalDate;
import java.time.LocalDateTime;

/** 用户资料。 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@TableName("tb_user_info")
public class UserInfo implements Serializable {
    private static final long serialVersionUID = 1L;

    // 与用户表共用主键。
    @TableId(value = "user_id", type = IdType.INPUT)
    private Long userId;

    private String city;

    private String introduce;

    private Integer fans;

    private Integer followee;

    // 0 表示男，1 表示女。
    private Boolean gender;

    private LocalDate birthday;

    private Integer credits;

    // 会员等级为 0 至 9，0 表示未开通。
    private Integer level;

    private LocalDateTime createTime;

    private LocalDateTime updateTime;
}