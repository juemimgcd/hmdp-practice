package com.hmdp.service;

import com.hmdp.dto.VoucherFormDTO;
import com.hmdp.vo.VoucherVO;

import java.util.List;

public interface VoucherService {
    Long addVoucher(VoucherFormDTO request);

    List<VoucherVO> queryVoucherOfShop(Long shopId);

    Long addSeckillVoucher(VoucherFormDTO request);
}