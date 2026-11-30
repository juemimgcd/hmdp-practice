package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.util.StrUtil;
import com.baomidou.mybatisplus.core.toolkit.StringUtils;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.hmdp.dto.ShopFormDTO;
import com.hmdp.entity.Shop;
import com.hmdp.vo.ShopVO;
import com.hmdp.exception.BusinessException;
import com.hmdp.mapper.ShopMapper;
import com.hmdp.service.ShopService;
import com.hmdp.utils.CacheClient;
import com.hmdp.utils.SystemConstants;
import lombok.RequiredArgsConstructor;
import org.springframework.data.geo.Distance;
import org.springframework.data.redis.connection.RedisGeoCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.domain.geo.GeoReference;
import org.springframework.stereotype.Service;

import java.util.*;

import static com.hmdp.utils.RedisConstants.*;

@Service
@RequiredArgsConstructor
public class ShopServiceImpl implements ShopService {
    private final ShopMapper shopMapper;
    private final StringRedisTemplate stringRedisTemplate;
    private final CacheClient cacheClient;

    @Override
    public Shop queryById(Long id) {
        Shop shop = cacheClient.queryWithLogicalExpire(
                CACHE_SHOP_KEY,
                id,
                Shop.class,
                shopMapper::selectById,
                CACHE_SHOP_TTL
                );
        if (shop == null){
            throw  new BusinessException("shop not found");
        }
        return shop;
    }

    @Override
    public void update(ShopFormDTO request) {
        Shop shop = BeanUtil.copyProperties(request,Shop.class);
        Long id = shop.getId();

        if (id == null){
            throw new BusinessException("worng id");
        }
        if (shopMapper.updateById(shop) == 0){
            throw new BusinessException("");
        }
        cacheClient.invalidate(CACHE_SHOP_KEY + id);
    }

    @Override
    public void createShop(ShopFormDTO request) {
        Shop shop = BeanUtil.copyProperties(request,Shop.class);
        shopMapper.insert(shop);
        cacheClient.invalidate(CACHE_SHOP_KEY + shop.getId());
    }

    @Override
    public List<ShopVO> queryShopByType(Integer typeId, Integer current, Double x, Double y) {
        if (x == null || y == null){
            Page<Shop> page = shopMapper.selectPage(new Page<>(current, SystemConstants.MAX_PAGE_SIZE, false),
                    Wrappers.<Shop>lambdaQuery()
                            .eq(Shop::getId, typeId)
                            .orderByDesc(Shop::getId));
            return BeanUtil.copyToList(page.getRecords(), ShopVO.class);
        }
        long from = (current.longValue() - 1)*SystemConstants.MAX_PAGE_SIZE;
        long end = from + SystemConstants.MAX_PAGE_SIZE;
        var results = stringRedisTemplate.opsForGeo().search(SHOP_GEO_KEY + typeId,
                GeoReference.fromCoordinate(x, y), new Distance(5000),
                RedisGeoCommands.GeoSearchCommandArgs.newGeoSearchArgs().sortAscending().includeDistance().limit(end));
        if (results == null || results.getContent().size() <= from) {
            return List.of();
        }

        var nearby = results.getContent().subList(Math.toIntExact(from), results.getContent().size());
        List<Long> ids = nearby.stream().map(hit -> Long.valueOf(hit.getContent().getName())).toList();
        Map<Long, Shop> shopsById = new HashMap<>();
        for (Shop shop : shopMapper.selectByIds(ids)) {
            shopsById.put(shop.getId(), shop);
        }
        List<ShopVO> shops = new ArrayList<>();
        for (var hit : nearby) {
            Shop shop = shopsById.get(Long.valueOf(hit.getContent().getName()));
            if (shop != null) {
                ShopVO item = BeanUtil.copyProperties(shop, ShopVO.class);
                item.setDistance(hit.getDistance().getValue());
                shops.add(item);
            }
        }
        return shops;
    }

    @Override
    public List<Shop> queryByName(String name, Integer current) {
        return shopMapper.selectPage(new Page<>(current,SystemConstants.MAX_PAGE_SIZE,false),
                Wrappers.<Shop>lambdaQuery()
                        .like(StringUtils.isNotBlank(name),Shop::getName,name)
                        .orderByDesc(Shop::getId)
                        ).getRecords();
    }
}