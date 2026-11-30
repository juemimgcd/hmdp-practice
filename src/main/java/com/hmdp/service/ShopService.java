package com.hmdp.service;

import com.hmdp.dto.ShopFormDTO;
import com.hmdp.entity.Shop;
import com.hmdp.vo.ShopVO;

import java.util.List;

public interface ShopService {

    Shop queryById(Long id);

    void update(ShopFormDTO request);

    void createShop(ShopFormDTO request);

    List<ShopVO> queryShopByType(Integer typeId, Integer current, Double x, Double y);
    List<Shop> queryByName(String name, Integer current);
}