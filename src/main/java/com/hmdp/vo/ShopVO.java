package com.hmdp.vo;

import lombok.Data;

import java.time.LocalDateTime;

/** 分类商铺列表，附近查询附带距离（米）。 */
@Data
public class ShopVO {
    private Long id;
    private String name;
    private Long typeId;
    private String images;
    private String area;
    private String address;
    private Double x;
    private Double y;
    private Long avgPrice;
    private Integer sold;
    private Integer comments;
    private Integer score;
    private String openHours;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;
    private Double distance;
}