package com.hmdp.service.impl;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.hmdp.entity.BlogComments;
import com.hmdp.exception.BusinessException;
import com.hmdp.mapper.BlogCommentsMapper;
import com.hmdp.mapper.BlogMapper;
import com.hmdp.service.BlogCommentsService;
import com.hmdp.utils.SystemConstants;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
@RequiredArgsConstructor
public class BlogCommentsServiceImpl implements BlogCommentsService {
    private final BlogCommentsMapper blogCommentsMapper;
    private final BlogMapper blogMapper;

    @Override
    public Long addComment(Long blogId, Long userId, String content) {
        int updated = blogMapper.incrementComments(blogId);
        if (updated == 0){
            throw new BusinessException("");
        }
        BlogComments comment = BlogComments.builder()
                .blogId(blogId)
                .userId(userId)
                .parentId(0L)
                .answerId(0L)
                .content(content)
                .liked(0)
                .status(0)
                .build();
        blogCommentsMapper.insert(comment);
        return comment.getId();
    }

    @Override
    public List<BlogComments> listComments(Long blogId, int current) {
        return blogCommentsMapper.selectPage(new Page<>(current, SystemConstants.MAX_PAGE_SIZE, false),
                Wrappers.<BlogComments>lambdaQuery().eq(BlogComments::getBlogId, blogId)
                        .eq(BlogComments::getStatus, 0).orderByDesc(BlogComments::getId)).getRecords();
    }
}