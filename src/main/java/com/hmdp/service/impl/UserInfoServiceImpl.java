package com.hmdp.service.impl;

import com.hmdp.entity.UserInfo;
import com.hmdp.mapper.UserInfoMapper;
import com.hmdp.service.UserInfoService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class UserInfoServiceImpl implements UserInfoService{
    private final UserInfoMapper userInfoMapper;

    @Override
    public UserInfo findByUserId(Long userId) {
        UserInfo userInfo = userInfoMapper.selectById(userId);

        if (userInfo != null){
            userInfo.setCreateTime(null);
            userInfo.setUpdateTime(null);
        }
        return userInfo;
    }
}
