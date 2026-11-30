package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.entity.BlogComments;
import com.hmdp.service.BlogCommentsService;
import com.hmdp.utils.UserHolder;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequiredArgsConstructor
@RequestMapping("/blog-comments")
public class BlogCommentsController {
    private final BlogCommentsService commentsService;

    public record CreateComment(Long blogId, String content) {}

    @PostMapping
    public Result<Long> create(@RequestBody CreateComment request) {
        if (request.blogId() == null || request.blogId() <= 0) {
            return Result.fail("请选择笔记");
        }
        String content = request.content();
        if (content == null || content.isBlank() || content.codePointCount(0, content.length()) > 255) {
            return Result.fail("评论须为 1 至 255 个字符");
        }
        return Result.ok(commentsService.addComment(request.blogId(), UserHolder.getUser().getId(), content.strip()));
    }

    @GetMapping("/of/blog/{blogId}")
    public Result<List<BlogComments>> list(@PathVariable Long blogId, @RequestParam(defaultValue = "1") int current) {
        if (current < 1) {
            return Result.fail("页码须大于 0");
        }
        return Result.ok(commentsService.listComments(blogId, current));
    }
}