package com.hmdp.service.impl;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.SeckillVoucherService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class VoucherOrderWriter {
    private final VoucherOrderMapper orderMapper;
    private final SeckillVoucherService seckillVoucherService;

    @Transactional(rollbackFor = Exception.class)
    public boolean createVoucherOrder(VoucherOrder voucherOrder){
        if (orderMapper.selectById(voucherOrder.getId()) != null){
            return true;
        }

        boolean isSuccessful = seckillVoucherService.deductStock(voucherOrder.getVoucherId());
        if (!isSuccessful){
            return false;
        }
        orderMapper.insert(voucherOrder);
        return true;

    }


}
