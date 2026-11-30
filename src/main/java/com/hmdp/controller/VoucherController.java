package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.dto.VoucherFormDTO;
import com.hmdp.vo.VoucherVO;
import com.hmdp.service.VoucherService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.List;

/**
 * <p>
 *  前端控制器
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@RestController
@RequestMapping("/voucher")
@RequiredArgsConstructor
public class VoucherController {

    private final VoucherService voucherService;

    /**
     * 新增普通券
     * @param request 优惠券信息
     * @return 优惠券id
     */
    @PostMapping
    public Result<Long> addVoucher(@RequestBody VoucherFormDTO request) {
        return Result.ok(voucherService.addVoucher(request));
    }

    /**
     * 新增秒杀券
     * @param request 优惠券信息，包含秒杀信息
     * @return 优惠券id
     */
    @PostMapping("seckill")
    public Result<Long> addSeckillVoucher(@RequestBody VoucherFormDTO request) {
        BigDecimal stock = request.getStock();
        if (stock == null || stock.signum() < 0 || stock.stripTrailingZeros().scale() > 0
                || stock.compareTo(BigDecimal.valueOf(Integer.MAX_VALUE)) > 0) {
            return Result.fail("库存须为 0 至 2147483647 的整数");
        }
        if (request.getBeginTime() == null || request.getEndTime() == null) {
            return Result.fail("请填写活动开始和结束时间");
        }
        // 活动表和 Redis 窗口都按整秒保存。
        request.setBeginTime(request.getBeginTime().withNano(0));
        request.setEndTime(request.getEndTime().withNano(0));
        if (!request.getEndTime().isAfter(request.getBeginTime())) {
            return Result.fail("活动结束时间须晚于开始时间");
        }
        return Result.ok(voucherService.addSeckillVoucher(request));
    }

    /**
     * 查询店铺的优惠券列表
     * @param shopId 店铺id
     * @return 优惠券列表
     */
    @GetMapping("/list/{shopId}")
    public Result<List<VoucherVO>> queryVoucherOfShop(@PathVariable("shopId") Long shopId) {
        return Result.ok(voucherService.queryVoucherOfShop(shopId));
    }
}