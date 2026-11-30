package com.hmdp.service;

import com.hmdp.entity.SeckillVoucher;

public interface SeckillVoucherService {
    void addActivity(SeckillVoucher activity);

    boolean deductStock(Long voucherId);

}