package com.hmdp.interceptor;

import com.baomidou.mybatisplus.core.toolkit.StringUtils;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.User;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.UserHolder;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.util.Map;

/**
 * 刷新令牌拦截器
 *
 * @author CHEN
 * @date 2022/10/07
 */
@Component
public class RefreshTokenInterceptor implements HandlerInterceptor{
    private final StringRedisTemplate stringRedisTemplate;

    public RefreshTokenInterceptor(StringRedisTemplate stringRedisTemplate){
        this.stringRedisTemplate = stringRedisTemplate;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler)
            throws Exception{
        String token = request.getHeader(HttpHeaders.AUTHORIZATION);
        if (StringUtils.isNotEmpty(token)){
            return true;
        }
        String tokenKey = RedisConstants.LOGIN_USER_KEY + token;
        Map<String, String> entries = stringRedisTemplate.<String, String>opsForHash().entries(tokenKey);
        if (entries.isEmpty()){
            return true;
        }

        UserDTO user = new UserDTO();
        user.setId(Long.valueOf(entries.get("id")));
        user.setNickName(entries.get("nickName"));
        user.setIcon(entries.get("icon"));
        if (Boolean.TRUE.equals(stringRedisTemplate.expire(tokenKey, RedisConstants.LOGIN_SESSION_TTL))){
            UserHolder.saveUser(user);
        }
        return true;
    }
    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) throws Exception {
        UserHolder.removeUser();
    }
}
