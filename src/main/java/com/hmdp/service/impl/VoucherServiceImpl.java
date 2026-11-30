package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.hmdp.dto.VoucherFormDTO;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.Voucher;
import com.hmdp.vo.VoucherVO;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.service.SeckillVoucherService;
import com.hmdp.service.VoucherService;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

import static com.hmdp.utils.RedisConstants.SECKILL_STOCK_KEY;

@Service
@RequiredArgsConstructor
public class VoucherServiceImpl implements VoucherService {
    private final VoucherMapper voucherMapper;

    private final SeckillVoucherService seckillVoucherService;
    private final StringRedisTemplate stringRedisTemplate;

    @Override
    public Long addVoucher(VoucherFormDTO request) {
        Voucher voucher = BeanUtil.copyProperties(request, Voucher.class);
        voucher.setType(0);
        voucherMapper.insert(voucher);
        return voucher.getId();
    }

    @Override
    public List<VoucherVO> queryVoucherOfShop(Long shopId) {
        return voucherMapper.queryVoucherOfShop(shopId);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Long addSeckillVoucher(VoucherFormDTO request) {
        Voucher voucher = BeanUtil.copyProperties(request, Voucher.class);
        voucher.setType(1);
        voucherMapper.insert(voucher);

        int stock = request.getStock().intValue();
        SeckillVoucher seckillVoucher = SeckillVoucher.builder()
                .voucherId(voucher.getId())
                .stock(stock)
                .beginTime(request.getBeginTime())
                .endTime(request.getEndTime())
                .build();
        seckillVoucherService.addActivity(seckillVoucher);
        stringRedisTemplate.opsForValue().set(SECKILL_STOCK_KEY + voucher.getId(),Integer.toString(stock));

        return voucher.getId();

    }
}