package com.hmdp.service;

import com.hmdp.dto.LoginFormDTO;
import com.hmdp.dto.UserDTO;

public interface UserService {
    UserDTO findById(Long userId);

    void sendCode(String phone);

    String login(LoginFormDTO loginForm);

    void logout(String token);

    void sign();

    int signCount();
}