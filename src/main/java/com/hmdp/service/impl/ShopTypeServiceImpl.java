package com.hmdp.service.impl;

import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.hmdp.entity.ShopType;
import com.hmdp.mapper.ShopTypeMapper;
import com.hmdp.service.ShopTypeService;
import com.hmdp.utils.RedisConstants;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
@RequiredArgsConstructor
public class ShopTypeServiceImpl implements ShopTypeService{
    private final ShopTypeMapper shopTypeMapper;
    private final StringRedisTemplate stringRedisTemplate;


    @Override
    public List<ShopType> getTypeList() {
        String key = RedisConstants.CACHE_SHOP_KEY;
        String json = stringRedisTemplate.opsForValue().get(key);

        if (json != null){
            return JSONUtil.toList(json,ShopType.class);
        }
        List<ShopType> typeList = shopTypeMapper.selectList(Wrappers.<ShopType>lambdaQuery()
                .orderByAsc(ShopType::getId));
        stringRedisTemplate.opsForValue().set(key,JSONUtil.toJsonStr(typeList));
        return typeList;
    }
}
