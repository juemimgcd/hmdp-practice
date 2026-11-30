package com.hmdp.service.impl;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.Follow;
import com.hmdp.mapper.FollowMapper;
import com.hmdp.mapper.UserMapper;
import com.hmdp.service.FollowService;
import com.hmdp.utils.UserHolder;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;

@Service
@RequiredArgsConstructor
public class FollowServiceImpl implements FollowService {
    private final FollowMapper followMapper;
    private static final RedisScript<List> CACHED_INTERSECTION = RedisScript.of("""
            if redis.call('EXISTS', KEYS[1], KEYS[2]) == 2 then
                return redis.call('SINTER', KEYS[1], KEYS[2])
            end
            return {'CACHE_MISS'}
            """, List.class);

    private final TransactionTemplate transactions;
    private final StringRedisTemplate stringRedisTemplate;
    private final UserMapper userMapper;

    @Override
    @Transactional
    public void follow(Long followUserId, Boolean isFollow) {
        long userId = UserHolder.getUser().getId();
        followMapper.lockOwners(userId,userId);
        if (isFollow){
            followMapper.ensureFollow(userId,followUserId);
        }else{
            followMapper.delete(Wrappers.<Follow>lambdaQuery()
                    .eq(Follow::getFollowUserId,followUserId));
        }
        stringRedisTemplate.delete("follows:v2:" + userId);
    }

    @Override
    public boolean isFollow(Long followUserId) {
        Long id = UserHolder.getUser().getId();
        Long count = followMapper.selectCount(Wrappers.<Follow>lambdaQuery()
                .eq(Follow::getId,id)
                .eq(Follow::getFollowUserId,followUserId));
        return count > 0;
    }

    @Override
    public List<UserDTO> followCommons(Long id) {
        long userId = UserHolder.getUser().getId();
        List<String> keys = List.of("follows:v2:" + userId, "follows:v2:" + id);
        Collection<?> members = stringRedisTemplate.execute(CACHED_INTERSECTION, keys);
        if (List.of("CACHE_MISS").equals(members)){
            members = transactions.execute(status -> rebuildIntersection(userId, id, keys));
        }
        if (members.isEmpty()){
            return Collections.emptyList();
        }
        List<Long> ids = members.stream().map(String.class::cast).map(Long::valueOf).toList();
        return userMapper.findProfiles(ids);
    }
    private Set<String> rebuildIntersection(long userId, long otherId, List<String> keys) {
        for (Long lockOwner : followMapper.lockOwners(userId, otherId)) {
            String key = "follows:v2:" + lockOwner;
            if (!stringRedisTemplate.hasKey(key)){
                List<String> targets = followMapper.targets(userId);
                if (!targets.isEmpty()){
                    stringRedisTemplate.opsForSet().add(key,targets.toArray(String[]::new));
                }
            }
        }
        return stringRedisTemplate.opsForSet().intersect(keys);
    }

}
