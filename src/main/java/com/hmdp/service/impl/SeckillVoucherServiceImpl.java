package com.hmdp.service.impl;

import com.hmdp.entity.SeckillVoucher;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.service.SeckillVoucherService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class SeckillVoucherServiceImpl implements SeckillVoucherService {
    private final SeckillVoucherMapper seckillVoucherMapper;

    @Override
    public void addActivity(SeckillVoucher activity) {
        seckillVoucherMapper.insert(activity);
    }

    @Override
    public boolean deductStock(Long voucherId) {
        return seckillVoucherMapper.deductStock(voucherId) > 0;
    }
}