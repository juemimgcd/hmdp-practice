package com.hmdp.service.impl;

import cn.hutool.core.lang.UUID;
import cn.hutool.core.util.RandomUtil;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.hmdp.dto.LoginFormDTO;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.User;
import com.hmdp.exception.BusinessException;
import com.hmdp.mapper.UserMapper;
import com.hmdp.service.UserService;
import com.hmdp.utils.RegexUtils;
import com.hmdp.utils.UserHolder;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.BitFieldSubCommands;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.prefs.BackingStoreException;

import static com.hmdp.utils.RedisConstants.*;
import static com.hmdp.utils.SystemConstants.*;

@Service
@Slf4j
@RequiredArgsConstructor
public class UserServiceImpl implements UserService {
    // ARGV[1] 为毫秒 TTL，后续参数为字符串字段名、字段值对。
    private static final RedisScript<Long> CREATE_SESSION = RedisScript.of("""
            redis.call('HSET', KEYS[1], unpack(ARGV, 2))
            return redis.call('PEXPIRE', KEYS[1], ARGV[1])
            """, Long.class);

    private final UserMapper userMapper;
    private final StringRedisTemplate stringRedisTemplate;

    @Override
    public UserDTO findById(Long userId) {
        return userMapper.findProfile(userId);
    }

    @Override
    public void sendCode(String phone) {
        if (RegexUtils.isPhoneInvalid(phone)){
            throw new BusinessException("wrong phone number");
        }
        String code = RandomUtil.randomNumbers(6);
        stringRedisTemplate.opsForValue().set(LOGIN_CODE_KEY + phone,code,LOGIN_CODE_TTL);
        log.debug("本地登录验证码：{}", code);
    }

    @Override
    public String login(LoginFormDTO loginForm) {
        String phone = loginForm.getPhone();
        if (RegexUtils.isPhoneInvalid(phone)){
            throw new BusinessException("wrong number");
        }

        String cacheCode = stringRedisTemplate.opsForValue().get(LOGIN_CODE_KEY + phone);
        String inputCode = loginForm.getCode();
        if (cacheCode == null || !cacheCode.equals(inputCode)){
            throw new BusinessException("wrong code");
        }

        User user = userMapper.selectOne(Wrappers.<User>lambdaQuery().eq(User::getPhone, phone));
        if (user == null){
            user = createUserWithPhone(phone);
        }
        String token = UUID.randomUUID().toString(true);


        List<String> args = new ArrayList<>(List.of(
                Long.toString(LOGIN_SESSION_TTL.toMillis()),
                "id",
                user.getId().toString()
        ));
        if (user.getNickName() != null){
            args.add("nickName");
            args.add(user.getNickName());
        }
        if (user.getIcon() != null){
            args.add("icon");
            args.add(user.getIcon());
        }
        stringRedisTemplate.execute(CREATE_SESSION,List.of(LOGIN_USER_KEY + token),args.toArray());
        return token;
    }

    @Override
    public void logout(String token) {
        stringRedisTemplate.delete(LOGIN_USER_KEY + token);
    }

    @Override
    public void sign() {
        Long id = UserHolder.getUser().getId();
        LocalDateTime now = LocalDateTime.now();
        String yyyyMM = now.format(DateTimeFormatter.ofPattern("yyyy:MM:"));
        String key = USER_SIGN_KEY + yyyyMM + id;

        int dayOfMonth = now.getDayOfMonth();

        stringRedisTemplate.opsForValue().setBit(key,dayOfMonth - 1,true);
    }

    @Override
    public int signCount() {
        Long userId = UserHolder.getUser().getId();
        LocalDateTime now = LocalDateTime.now();
        String key = USER_SIGN_KEY + now.format(DateTimeFormatter.ofPattern("yyyy:MM:")) + userId;

        int dayOfMonth = now.getDayOfMonth();
        List<Long> result = stringRedisTemplate.opsForValue().bitField(
                key,
                BitFieldSubCommands.create()
                        .get(BitFieldSubCommands.BitFieldType.unsigned(dayOfMonth))
                        .valueAt(0)
        );
        if (result == null || result.isEmpty() || result.getFirst() == null){
            return 0;
        }

        long bit = result.getFirst();
        int count = 0;

        while ((bit & 1L) != 0){
            count++;
            bit >>>= 1;
        }
        return count;
    }

    private User createUserWithPhone(String phone){
        User user = User.builder()
                .phone(phone)
                .nickName(USER_NICK_NAME_PREFIX + RandomUtil.randomString(10))
                .build();
        userMapper.insert(user);
        return user;
    }
}