package com.hmdp.service;

import com.hmdp.dto.UserDTO;

import java.util.List;

public interface FollowService {

    void follow(Long followUserId, Boolean isFollow);

    boolean isFollow(Long followUserId);

    List<UserDTO> followCommons(Long id);
}