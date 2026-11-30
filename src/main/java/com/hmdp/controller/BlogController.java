package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.dto.ScrollResult;
import com.hmdp.dto.UserDTO;
import com.hmdp.dto.BlogCreateDTO;
import com.hmdp.entity.Blog;
import com.hmdp.vo.BlogVO;
import com.hmdp.service.BlogService;
import com.hmdp.utils.UserHolder;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/**
 * <p>
 * 前端控制器
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@RestController
@RequestMapping("/blog")
@RequiredArgsConstructor
public class BlogController {

    private final BlogService blogService;

    @PostMapping
    public Result<Long> saveBlog(@RequestBody BlogCreateDTO request) {
        return Result.ok(blogService.saveBlog(request));
    }

    @PutMapping("/like/{id}")
    public Result<Void> likeBlog(@PathVariable("id") Long id) {
        // 修改点赞数量
        blogService.likeBlog(id);
        return Result.ok();
    }

    @GetMapping("/of/me")
    public Result<List<Blog>> queryMyBlog(@RequestParam(value = "current", defaultValue = "1") Integer current) {
        return Result.ok(blogService.queryByUser(UserHolder.getUser().getId(), current));
    }

    @GetMapping("/hot")
    public Result<List<BlogVO>> queryHotBlog(@RequestParam(value = "current", defaultValue = "1") Integer current) {
        return Result.ok(blogService.queryHotBlog(current));
    }

    @GetMapping("/{id}")
    public Result<BlogVO> queryBlogById(@PathVariable("id") Long id) {
        return Result.ok(blogService.queryBlogById(id));
    }

    @GetMapping("/likes/{id}")
    public Result<List<UserDTO>> queryBlogLikesById(@PathVariable("id") Long id) {
        return Result.ok(blogService.queryBlogLikesById(id));
    }

    @GetMapping("/of/user")
    public Result<List<Blog>> queryBlogByUserId(@RequestParam(value = "current", defaultValue = "1") Integer current,
                                                @RequestParam("id") Long id) {
        return Result.ok(blogService.queryByUser(id, current));
    }

    @GetMapping("/of/follow")
    public Result<ScrollResult<BlogVO>> queryBlogOfFollow(@RequestParam("lastId") Long max, @RequestParam(value = "offset", defaultValue = "0") Integer offset) {
        return Result.ok(blogService.queryBlogOfFollow(max, offset));
    }
}