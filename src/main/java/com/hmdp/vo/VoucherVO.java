package com.hmdp.vo;

import lombok.Data;

import java.time.LocalDateTime;

/** 商铺优惠券列表，秒杀券附带活动库存和起止时间。 */
@Data
public class VoucherVO {
    private Long id;
    private Long shopId;
    private String title;
    private String subTitle;
    private String rules;
    private Long payValue;
    private Long actualValue;
    private Integer type;
    private Integer stock;
    private LocalDateTime beginTime;
    private LocalDateTime endTime;
}