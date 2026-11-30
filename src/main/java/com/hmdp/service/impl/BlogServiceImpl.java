package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.hmdp.dto.BlogCreateDTO;
import com.hmdp.dto.ScrollResult;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.Blog;
import com.hmdp.vo.BlogVO;
import com.hmdp.entity.Follow;
import com.hmdp.exception.BusinessException;
import com.hmdp.mapper.BlogMapper;
import com.hmdp.mapper.FollowMapper;
import com.hmdp.mapper.UserMapper;
import com.hmdp.service.BlogService;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.SystemConstants;
import com.hmdp.utils.UserHolder;
import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.*;

@Service
@RequiredArgsConstructor
public class BlogServiceImpl implements BlogService {
    private final BlogMapper blogMapper;
    private final UserMapper userMapper;
    private final FollowMapper followMapper;
    private final StringRedisTemplate stringRedisTemplate;

    @Override
    public List<BlogVO> queryHotBlog(Integer current) {
        UserDTO user = UserHolder.getUser();
        Page<BlogVO> page = new Page<>(current, SystemConstants.MAX_PAGE_SIZE, false);
        return blogMapper.hotPage(page,user == null ? null:user.getId());
    }

    @Override
    public BlogVO queryBlogById(Long id) {
        UserDTO user = UserHolder.getUser();
        BlogVO blog = blogMapper.findDetail(id, user == null ? null:user.getId());
        if (blog == null){
            throw new BusinessException("blog not found");
        }
        return blog;
    }

    @Override
    @Transactional
    public void likeBlog(Long id) {
        Long userId = UserHolder.getUser().getId();
        if (blogMapper.lockBlog(id) == null){
            throw new BusinessException("blog not found");
        }
        boolean removed = blogMapper.removeLike(id, userId) > 0;
        if (!removed){
            blogMapper.addLike(id,userId,System.currentTimeMillis());
        }
        blogMapper.changeLikeCount(id,removed ? -1:1);
        stringRedisTemplate.delete(RedisConstants.BLOG_LIKED_KEY + "top5:" +id);
    }

    @Override
    @Transactional
    public List<UserDTO> queryBlogLikesById(Long id) {
        String key = RedisConstants.BLOG_LIKED_KEY + "top5:" + id;
        Set<String> top5 = stringRedisTemplate.opsForZSet().range(key, 0, 4);
        if (top5.isEmpty()){
            if (blogMapper.lockBlog(id) != null){
                return Collections.emptyList();
            }
            List<BlogMapper.RankedLike> ranking = blogMapper.firstLikes(id);
            if (ranking.isEmpty()){
                return Collections.emptyList();
            }
            Set<ZSetOperations.TypedTuple<String>> entries = new HashSet<>();
            top5 = new LinkedHashSet<>();
            for (BlogMapper.RankedLike like : ranking) {
                entries.add(ZSetOperations.TypedTuple.of(like.member(),(double) like.score()));
                top5.add(like.member());
            }
            stringRedisTemplate.opsForZSet().add(key,entries);
        }
        List<Long> ids = top5.stream().map(Long::valueOf).toList();
        Map<Long, UserDTO> usersById = new HashMap<>();
        for (UserDTO profile : userMapper.findProfiles(ids)) {
            usersById.put(profile.getId(),profile);
        }
        return ids.stream().map(usersById::get).filter(Objects::nonNull).toList();
    }

    @Override
    public Long saveBlog(BlogCreateDTO request) {
        Blog blog = BeanUtil.copyProperties(request, Blog.class);
        UserDTO user = UserHolder.getUser();
        blog.setUserId(user.getId());
        blogMapper.insert(blog);

        List<Follow> follows = followMapper.selectList(Wrappers.<Follow>lambdaQuery()
                .eq(Follow::getFollowUserId, user.getId()));

        for (Follow follow : follows) {
            Long userId = follow.getUserId();
            String key = RedisConstants.FEED_KEY + userId;
            stringRedisTemplate.opsForZSet().add(key,blog.getId().toString(),System.currentTimeMillis());
        }
        return blog.getId();
    }

    @Override
    public ScrollResult<BlogVO> queryBlogOfFollow(Long max, Integer offset) {
        Long userId = UserHolder.getUser().getId();
        String key = RedisConstants.FEED_KEY + userId;

        Set<ZSetOperations.TypedTuple<String>> entries = stringRedisTemplate.opsForZSet().
                reverseRangeByScoreWithScores(key, 0, max, offset, 2);
        
        if (entries == null || entries.isEmpty()){
            return null;
        }
        List<Long> ids = new ArrayList<>(entries.size());
        long minTime = max;
        int nextOffset = offset;
        for (var entry : entries) {
            ids.add(Long.valueOf(entry.getValue()));
            long time = entry.getScore().longValue();
            if (time != minTime){
                minTime = time;
                nextOffset = 0;
            }
            nextOffset++;
        }
        Map<Long, BlogVO> blogsById = new HashMap<>();
        for (BlogVO blog : blogMapper.feedBlogs(ids, userId)) {
            blogsById.put(blog.getId(), blog);
        }
        // 按收件箱顺序返回仍然存在的笔记，游标计入本页所有收件箱记录。
        List<BlogVO> blogs = new ArrayList<>(ids.size());
        for (Long id : ids) {
            BlogVO blog = blogsById.get(id);
            if (blog != null) {
                blogs.add(blog);
            }
        }

        ScrollResult<BlogVO> scrollResult = new ScrollResult<>();
        scrollResult.setList(blogs);
        scrollResult.setOffset(nextOffset);
        scrollResult.setMinTime(minTime);
        return scrollResult;
    }

    @Override
    public List<Blog> queryByUser(Long userId, Integer current) {
        return blogMapper.selectPage(new Page<>(current,SystemConstants.MAX_PAGE_SIZE,false),
                Wrappers.<Blog>lambdaQuery()
                        .eq(Blog::getUserId,userId)
                        .orderByDesc(Blog::getId)).getRecords();
    }
}