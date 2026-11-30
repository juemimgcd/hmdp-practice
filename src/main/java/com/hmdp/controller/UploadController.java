package com.hmdp.controller;

import com.hmdp.dto.Result;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.regex.Pattern;

@RestController
@RequestMapping("upload")
public class UploadController {
    private static final Pattern BLOG_IMAGE = Pattern.compile("/blogs/(?:[0-9]|1[0-5])/(?:[0-9]|1[0-5])/[0-9a-f-]{36}\\.[a-zA-Z0-9]{1,10}");
    private final Path uploadDir;

    public UploadController(@Value("${hmdp.upload-dir}") Path uploadDir) {
        this.uploadDir = uploadDir.toAbsolutePath();
    }

    @PostMapping("blog")
    public Result<String> uploadImage(@RequestParam("file") MultipartFile image) throws IOException {
        String filename = image.getOriginalFilename();
        int dot = filename == null ? -1 : filename.lastIndexOf('.');
        if (dot < 0 || !filename.substring(dot + 1).matches("[a-zA-Z0-9]{1,10}")) {
            return Result.fail("无效的文件扩展名");
        }
        String id = UUID.randomUUID().toString();
        int hash = id.hashCode();
        String relative = "blogs/%d/%d/%s%s".formatted(hash & 15, (hash >> 4) & 15, id, filename.substring(dot));
        Path target = uploadDir.resolve(relative);
        Files.createDirectories(target.getParent());
        image.transferTo(target);
        return Result.ok("/" + relative);
    }

    @GetMapping("/blog/delete")
    public Result<Void> deleteBlogImg(@RequestParam("name") String name) throws IOException {
        if (name.startsWith("/imgs/")) {
            name = name.substring("/imgs".length());
        }
        if (!BLOG_IMAGE.matcher(name).matches()) {
            return Result.fail("错误的文件名称");
        }
        Files.deleteIfExists(uploadDir.resolve(name.substring(1)));
        return Result.ok();
    }
}