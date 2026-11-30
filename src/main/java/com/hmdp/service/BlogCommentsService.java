package com.hmdp.service;

import com.hmdp.entity.BlogComments;

import java.util.List;

public interface BlogCommentsService {
    Long addComment(Long blogId, Long userId, String content);

    List<BlogComments> listComments(Long blogId, int current);

}