package com.hmdp.utils;

import java.time.Duration;

public class RedisConstants {
    public static final String LOGIN_CODE_KEY = "login:code:";
    public static final Duration LOGIN_CODE_TTL = Duration.ofMinutes(2);
    public static final String LOGIN_USER_KEY = "login:token:";
    public static final Duration LOGIN_SESSION_TTL = Duration.ofMinutes(30);

    /** 供旧版课程的批量登录工具按分钟调用 expire 使用。 */
    @Deprecated
    public static final Long LOGIN_USER_TTL = LOGIN_SESSION_TTL.toMinutes();

    public static final Duration PASS_THROUGH_MISS_TTL = Duration.ofSeconds(2);
    public static final Duration SHOP_MISS_TTL = Duration.ofMinutes(2);

    public static final Duration CACHE_SHOP_TTL = Duration.ofMinutes(30);
    public static final String CACHE_SHOP_KEY = "cache:shop:";

    public static final String LOCK_SHOP_KEY = "lock:shop:";
    public static final Duration LOCK_SHOP_TTL = Duration.ofSeconds(10);

    public static final String CACHE_TYPE_KEY = "cache:type:v2";

    public static final String SECKILL_STOCK_KEY = "seckill:stock:";
    public static final String SECKILL_WINDOW_KEY = "seckill:window:v2:";
    public static final String BLOG_LIKED_KEY = "blog:liked:";
    public static final String FEED_KEY = "feed:";
    public static final String SHOP_GEO_KEY = "shop:geo:";
    public static final String USER_SIGN_KEY = "sign:";
}