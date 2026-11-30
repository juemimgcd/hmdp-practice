package com.hmdp.utils;

import cn.hutool.core.bean.BeanUtil;
import lombok.RequiredArgsConstructor;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.baomidou.mybatisplus.core.toolkit.StringUtils;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.concurrent.ExecutorService;
import java.util.Objects;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static com.hmdp.utils.RedisConstants.*;

/**
 * redis工具
 *
 * @author CHEN
 * @date 2022/10/08
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class CacheClient {
    private final StringRedisTemplate stringRedisTemplate;

    private final RedissonClient redisson;

    public void set(String key, Object value,Duration ttl){
        stringRedisTemplate.opsForValue().set(key,JSONUtil.toJsonStr(value),ttl);
    }

    public void setWithLogicalExpire(String key, Object value, Duration ttl){
        RedisData redisData = new RedisData();
        redisData.setData(value);
        redisData.setExpireTime(LocalDateTime.now().plus(ttl));
        stringRedisTemplate.opsForValue().set(key,JSONUtil.toJsonStr(redisData));
    }
    @Deprecated
    public void setWithLogicalExpire(String key, Object value, Long time, TimeUnit unit) {
        setWithLogicalExpire(key, value, Duration.of(time, unit.toChronoUnit()));
    }

    public <R, ID> R queryWithPassThrough(
            String keyPrefix, ID id, Class<R> type, Function<ID, R> dbFallback, Duration ttl) {

        String key = keyPrefix + id;
        String json = stringRedisTemplate.opsForValue().get(key);
        if (StringUtils.isNotEmpty(json)){
            return JSONUtil.toBean(json,type);
        }
        if ("".equals(json)){
            return null;
        }

        R r = dbFallback.apply(id);
        if (r == null){
            stringRedisTemplate.opsForValue().set(key,null);
            return null;
        }
        this.set(key,r,ttl);
        return r;
    }

    private static final ExecutorService CACHE_REBUILD_EXECUTOR = new ThreadPoolExecutor(
            0, 10, 60, TimeUnit.SECONDS,new SynchronousQueue<>(),
            new ThreadPoolExecutor.DiscardPolicy()
    );

    public <R, ID> R queryWithLogicalExpire(String keyPrefix, ID id, Class<R> type,
                                            Function<ID, R> dbFallback, Duration ttl) {
        String key = keyPrefix + id;
        String json = stringRedisTemplate.opsForValue().get(key);

        if (json == null){
            return rebuild(key,null,id,type,dbFallback,ttl);
        }
        if (json.isEmpty()){
            return null;
        }

        RedisData redisData = JSONUtil.toBean(json,RedisData.class);
        if (!redisData.getExpireTime().isAfter(LocalDateTime.now())){
            CACHE_REBUILD_EXECUTOR.execute(() -> {
                try{
                    rebuild(key,json,id,type,dbFallback,ttl);
                }catch (RuntimeException e){
                    log.error("刷新缓存失败，key={}", key, e);
                }
            });
        }
        return BeanUtil.toBean((JSONObject) redisData.getData(),type);
    }

    private <R, ID> R rebuild(String key, String observed, ID id, Class<R> type,
                              Function<ID, R> dbFallback, Duration ttl) {
        RLock lock = redisson.getLock(key + ":rebuild-lock");
        lock.lock();
        try{
            String current = stringRedisTemplate.opsForValue().get(key);
            if (!Objects.equals(current,observed)){
                if (current == null || current.isEmpty()){
                    return null;
                }
                RedisData redisData = JSONUtil.toBean(current,RedisData.class);
                return BeanUtil.toBean(redisData.getData(),type);
            }
            R value = dbFallback.apply(id);
            if (value != null){
                setWithLogicalExpire(key,value,ttl);
            }else{
                stringRedisTemplate.opsForValue().set(key,"",SHOP_MISS_TTL);
            }
            return value;
        }finally {
            lock.unlock();
        }
    }
    public void invalidate(String key) {
        RLock lock = redisson.getLock(key + ":rebuild-lock");
        lock.lock();
        try {
            stringRedisTemplate.delete(key);
        } finally {
            lock.unlock();
        }
    }
}