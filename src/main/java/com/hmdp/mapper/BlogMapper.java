package com.hmdp.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.hmdp.entity.Blog;
import com.hmdp.vo.BlogVO;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

/**
 * <p>
 *  Mapper 接口
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Mapper
public interface BlogMapper extends BaseMapper<Blog> {

    @Select("""
            SELECT b.*, u.nick_name AS name, u.icon,
                   CASE WHEN #{viewerId} IS NOT NULL THEN l.user_id IS NOT NULL END AS is_like
            FROM tb_blog b
            LEFT JOIN tb_user u ON u.id = b.user_id
            LEFT JOIN tb_blog_like l ON l.blog_id = b.id AND l.user_id = #{viewerId}
            ORDER BY b.liked DESC, b.id DESC
            """)
    List<BlogVO> hotPage(Page<BlogVO> page, @Param("viewerId") Long viewerId);

    @Select("""
            SELECT b.*, u.nick_name AS name, u.icon,
                   CASE WHEN #{viewerId} IS NOT NULL THEN l.user_id IS NOT NULL END AS is_like
            FROM tb_blog b
            LEFT JOIN tb_user u ON u.id = b.user_id
            LEFT JOIN tb_blog_like l ON l.blog_id = b.id AND l.user_id = #{viewerId}
            WHERE b.id = #{id}
            """)
    BlogVO findDetail(@Param("id") long id, @Param("viewerId") Long viewerId);

    @Select("""
            <script>
            SELECT b.*, l.user_id IS NOT NULL AS is_like
            FROM tb_blog b
            LEFT JOIN tb_blog_like l ON l.blog_id = b.id AND l.user_id = #{viewerId}
            WHERE b.id IN
            <foreach item="id" collection="ids" open="(" separator="," close=")">#{id}</foreach>
            </script>
            """)
    List<BlogVO> feedBlogs(@Param("ids") List<Long> ids, @Param("viewerId") long viewerId);

    @Update("UPDATE tb_blog SET comments = COALESCE(comments, 0) + 1 WHERE id = #{id}")
    int incrementComments(long id);

    @Select("SELECT id FROM tb_blog WHERE id = #{id} FOR UPDATE")
    Long lockBlog(long id);

    @Insert("INSERT INTO tb_blog_like(blog_id, user_id, liked_at) VALUES(#{blogId}, #{userId}, #{time})")
    void addLike(@Param("blogId") long blogId, @Param("userId") long userId, @Param("time") long time);

    @Delete("DELETE FROM tb_blog_like WHERE blog_id = #{blogId} AND user_id = #{userId}")
    int removeLike(@Param("blogId") long blogId, @Param("userId") long userId);

    @Update("UPDATE tb_blog SET liked = COALESCE(liked, 0) + #{delta} WHERE id = #{id}")
    void changeLikeCount(@Param("id") long id, @Param("delta") int delta);

    record RankedLike(String member, long score) {}

    @Select("""
            SELECT CAST(user_id AS CHAR) AS member, liked_at AS score FROM tb_blog_like
            WHERE blog_id = #{blogId} ORDER BY liked_at, CAST(user_id AS BINARY) LIMIT 5
            """)
    List<RankedLike> firstLikes(long blogId);
}