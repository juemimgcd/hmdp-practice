package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.dto.ShopFormDTO;
import com.hmdp.entity.Shop;
import com.hmdp.vo.ShopVO;
import com.hmdp.service.ShopService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * <p>
 * 前端控制器
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@RestController
@RequestMapping("/shop")
@RequiredArgsConstructor
public class ShopController {

    private final ShopService shopService;

    /**
     * 根据id查询商铺信息
     * @param id 商铺id
     * @return 商铺详情数据
     */
    @GetMapping("/{id}")
    public Result<Shop> queryShopById(@PathVariable("id") Long id) {
        return Result.ok(shopService.queryById(id));
    }

    /**
     * 新增商铺信息
     * @param request 商铺数据
     * @return 操作结果
     */
    @PostMapping
    public Result<Void> saveShop(@RequestBody ShopFormDTO request) {
        shopService.createShop(request);
        return Result.ok();
    }

    /**
     * 更新商铺信息
     * @param request 商铺数据
     * @return 无
     */
    @PutMapping
    public Result<Void> updateShop(@RequestBody ShopFormDTO request) {
        // 写入数据库
        shopService.update(request);
        return Result.ok();
    }

    /**
     * 根据商铺类型分页查询商铺信息
     * @param typeId 商铺类型
     * @param current 页码
     * @return 商铺列表
     */
    @GetMapping("/of/type")
    public Result<List<ShopVO>> queryShopByType(
            @RequestParam("typeId") Integer typeId,
            @RequestParam(value = "current", defaultValue = "1") Integer current,
            @RequestParam(value = "x", required = false) Double x,
            @RequestParam(value = "y", required = false) Double y
    ) {
        if (current < 1) {
            return Result.fail("页码须大于 0");
        }
        return Result.ok(shopService.queryShopByType(typeId, current, x, y));
    }

    /**
     * 根据商铺名称关键字分页查询商铺信息
     * @param name 商铺名称关键字
     * @param current 页码
     * @return 商铺列表
     */
    @GetMapping("/of/name")
    public Result<List<Shop>> queryShopByName(
            @RequestParam(value = "name", required = false) String name,
            @RequestParam(value = "current", defaultValue = "1") Integer current
    ) {
        if (current < 1) {
            return Result.fail("页码须大于 0");
        }
        return Result.ok(shopService.queryByName(name, current));
    }
}