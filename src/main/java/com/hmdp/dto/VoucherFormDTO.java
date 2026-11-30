package com.hmdp.dto;

import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
public class VoucherFormDTO {
    private Long shopId;
    private String title;
    private String subTitle;
    private String rules;
    private Long payValue;
    private Long actualValue;
    private Integer status;
    private BigDecimal stock;
    private LocalDateTime beginTime;
    private LocalDateTime endTime;
}