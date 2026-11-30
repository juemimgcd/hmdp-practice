package com.hmdp.service;

import com.hmdp.dto.BlogCreateDTO;
import com.hmdp.dto.ScrollResult;
import com.hmdp.dto.UserDTO;
import com.hmdp.entity.Blog;
import com.hmdp.vo.BlogVO;

import java.util.List;

public interface BlogService {

    List<BlogVO> queryHotBlog(Integer current);

    BlogVO queryBlogById(Long id);

    void likeBlog(Long id);

    List<UserDTO> queryBlogLikesById(Long id);

    Long saveBlog(BlogCreateDTO request);

    ScrollResult<BlogVO> queryBlogOfFollow(Long max, Integer offset);
    List<Blog> queryByUser(Long userId, Integer current);
}