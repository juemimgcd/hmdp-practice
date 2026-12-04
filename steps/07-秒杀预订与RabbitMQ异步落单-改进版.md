# 第 7 步｜秒杀预订与 RabbitMQ 异步落单（改进版）

继续使用[第 6 步](06-优惠券与活动库存.md)完成的 `hmdp-practice`。本章完整替换 Redis Stream，不再使用 `XADD`、`XREADGROUP`、`XPENDING`、`XACK` 和手写消费线程池。保留 Java 21、Spring Boot 3.5.x、MyBatis-Plus、MySQL、单实例 Redis、Redisson；新增 RabbitMQ 4.2。所有新增/替换的 Java、Lua 文件均给出完整内容，配置与迁移 SQL 按指定位置合并。先使用独立练习库与新券，旧券迁移见第 9 节。

本版在原 RabbitMQ 草案基础上补齐：请求重试找回订单、数据库权威状态查询、超时预订恢复、活动安全初始化、投递租约与批量 Confirm、积压限制、监控和可执行 Lua 回归测试。仍是教学项目，不声称跨三种存储 Exactly Once 或单节点高可用。延迟重试队列、完整商家 RBAC、跨节点容灾及全自动归档留作生产扩展。

## 0. 先理解本章的架构

```mermaid
flowchart TD
    V[创建活动: MySQL 活动和初始化任务同事务] --> A[初始化任务: PREPARED 后 READY]
    A --> B[Redis 库存和活动窗口]
    U[用户 POST 秒杀] --> C[Lua: 查既有订单 / 校验 / 原子预订]
    B --> C
    C --> D[库存 / 买家 / 预订 / Outbox / Pending]
    C --> E[HTTP 返回订单号字符串]
    D --> F[Publisher: 租约 + 有界批量发送]
    F --> G[RabbitMQ Quorum Queue]
    G -->|Confirm 且无 Return| H[按 token 清除 Outbox]
    G --> I[Listener: 校验身份 + 用户券锁]
    I --> J[MySQL 事务: 决策 / 扣库 / 插单]
    J --> K[Lua 同步终态并清除 Pending 和 Outbox]
    K --> L[Consumer ACK]
    I -->|暂时失败| M[有限重试]
    M --> G
    M -->|超限 / 非法消息| N[DLQ]
    D --> R[RecoveryJob: 扫描超时 Pending]
    R -->|已有数据库决策| K
    R -->|无决策且满足恢复条件| F
    R -->|异常或超限| N2[告警 / 人工核对]
    E --> Q[GET status: 超时查 MySQL 权威终态]
    Q --> J
```

**为什么需要 Outbox 与 Pending？** Redis Lua 能在一次执行中预扣库存、记录买家、写入待投递标记；不能原子调用 RabbitMQ。如果预订成功后直接 `send()`，两者之间的宕机会丢失落单任务。Outbox 只负责等待可靠投递，Pending 则追踪业务是否完成。Broker Confirm 不等于 MySQL 已提交，所以不能用 Outbox 代替 Pending。

| Redis Key（花括号仅表示变量，不是 Cluster hash tag） | 类型 | 职责 |
| --- | --- | --- |
| `icr:order:v2:yyyyMMdd` | String | UTC 当日自增序列，使用新版 ID 范围 |
| `seckill:ready:v1:{voucherId}` | String | PREPARED / READY，只有 READY 可接受新预订 |
| `seckill:stock:{voucherId}` | String | Redis 可预订库存 |
| `seckill:window:v2:{voucherId}` | Hash | 活动开始、结束 Unix 秒 |
| `seckill:buyers:{voucherId}` | Hash | userId -> 有效预订/真实订单 ID |
| `seckill:requests:{voucherId}:{userId}` | Hash | 可选 Idempotency-Key -> 已接受的订单 ID |
| `seckill:reservation:{orderId}` | Hash | 身份、状态、创建时间、重放计数、投递 token |
| `seckill:outbox` | ZSet | member=订单 ID，score=下次投递/租约到期秒 |
| `seckill:pending` | ZSet | member=订单 ID，score=下次恢复检查秒 |
| `lock:order:{userId}:{voucherId}` | Redisson | 用户+券粒度消费互斥 |

| 业务状态 | 含义 |
| --- | --- |
| RESERVED | Redis 已预订，但数据库终态可能尚未产生或尚未同步 |
| CREATED | MySQL 订单已提交 |
| REJECTED | MySQL 已持久化确定的拒单决策 |

消息进入 DLQ 不是拒单，绝不据此直接回补库存。MySQL `tb_seckill_order_decision` 是最终业务结果的权威；Redis 是预订入口和终态投影。允许重复传递消息，禁止重复产生业务副作用。

## 本步完成后的项目文件树（仅列本章新增/修改的文件）

```text
hmdp-practice/
├── pom.xml
├── compose.rabbitmq.yaml
├── scripts/test-seckill-lua.sh                   # Lua 可执行回归测试
└── src/main/
    ├── java/com/hmdp/
    │   ├── config/
    │   │   ├── RabbitMQConfig.java
    │   │   └── MvcConfig.java                    # 缩小免登录范围
    │   ├── controller/
    │   │   ├── VoucherOrderController.java
    │   │   └── VoucherController.java            # 保护创建接口
    │   ├── dto/
    │   │   ├── SeckillOrderMessage.java
    │   │   └── SeckillOrderStatus.java
    │   ├── entity/VoucherOrder.java
    │   ├── mapper/
    │   │   ├── VoucherOrderMapper.java
    │   │   ├── SeckillOrderDecisionMapper.java
    │   │   └── SeckillActivityInitMapper.java
    │   ├── mq/
    │   │   ├── OrderMessagePublisher.java
    │   │   └── VoucherOrderListener.java
    │   ├── service/
    │   │   ├── VoucherOrderService.java
    │   │   └── impl/
    │   │       ├── VoucherServiceImpl.java       # 修复第 6 步
    │   │       ├── SeckillActivityInitializer.java
    │   │       ├── SeckillActivityInitJob.java
    │   │       ├── VoucherOrderServiceImpl.java
    │   │       ├── VoucherOrderWriter.java
    │   │       ├── ReservationStore.java
    │   │       ├── ReservationRecoveryJob.java
    │   │       └── SeckillMetrics.java
    │   └── utils/
    │       ├── RedisConstants.java               # 沿用第 6 步，不修改
    │       ├── RedisIdWorker.java
    │       ├── VoucherAdminGuard.java
    │       ├── ILock.java                        # 独立锁练习
    │       └── SimpleRedisLock.java
    └── resources/
        ├── application.yaml
        ├── init-activity.lua
        ├── activate-activity.lua
        ├── seckill.lua
        ├── finalize-order.lua
        ├── claim-outbox.lua
        ├── settle-outbox.lua
        ├── defer-index.lua
        ├── recover-pending.lua
        └── unlock.lua
```

删除原 Stream 版本的 `reject-order.lua` 和消费组初始化命令；替换原 `VoucherOrderServiceImpl`，不要保留旧消费者线程。若曾采用上一版 RabbitMQ 草案，还需删除不再使用的 `defer-outbox.lua`，暂停请求和消费后按第 9 节迁移。

## 今天写哪些文件

| 顺序 | 学习任务 |
| --- | --- |
| 1 | RabbitMQ、配置、数据库唯一约束和决策/初始化表 |
| 2 | 订单模型、ID、活动初始化和创建接口权限 |
| 3 | Lua 预订、状态迁移、Outbox 租约、Pending 恢复、Redis Store |
| 4 | HTTP 请求幂等与状态查询 |
| 5 | Publisher 有界批量 Confirm |
| 6 | MySQL 事务、消费 ACK、有限重试、恢复任务与指标 |
| 7 | 独立 Redis 分布式锁练习 |
| 8 | 正常流程、并发与故障注入测试 |
| 9 | 死信恢复、对账、归档和旧版本迁移 |

## 1. 接入 RabbitMQ 并准备数据库

### 1.01 新增 `compose.rabbitmq.yaml`

```yaml
services:
  rabbitmq:
    image: rabbitmq:4.2-management
    hostname: hmdp-rabbitmq
    ports:
      - "127.0.0.1:5672:5672"
      - "127.0.0.1:15672:15672"
    environment:
      RABBITMQ_DEFAULT_USER: ${HMDP_MQ_USER:-hmdp}
      RABBITMQ_DEFAULT_PASS: ${HMDP_MQ_PASSWORD:-hmdp-local-dev}
    volumes:
      - rabbitmq-data:/var/lib/rabbitmq

volumes:
  rabbitmq-data:
```

```bash
docker compose -f compose.rabbitmq.yaml up -d
docker compose -f compose.rabbitmq.yaml exec rabbitmq rabbitmq-diagnostics -q ping
```

浏览器访问 <http://localhost:15672>，默认练习账号 `hmdp` / `hmdp-local-dev`。仅用于本机，部署时必须更换账号密码。数据卷保留 RabbitMQ 数据；不要用 `down -v` 做宕机恢复测试，否则数据卷也会被删除。更改已有数据卷的默认用户环境变量不会自动修改原账号。

RabbitMQ 4.2 的主队列使用 Quorum Queue，配置投递次数限制以及 at-least-once 死信转移。单节点只能演示这些功能，没有多副本容灾能力。新创建的 4.2 节点应已启用所需 feature flags，可用 `rabbitmqctl list_feature_flags` 核对。

### 1.02 修改 `pom.xml` 和 `src/main/resources/application.yaml`

在现有 `<dependencies>` 中追加 AMQP 与 Actuator，版本由 Spring Boot 管理。保留原来全部依赖。

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-amqp</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
```

在现有 `application.yaml` 的 `spring:` 下增加 `task:` 和 `rabbitmq:`，不要重复定义根节点 `spring`。

```yaml
  task:
    scheduling:
      pool:
        size: 4
      thread-name-prefix: hmdp-job-
  rabbitmq:
    host: ${HMDP_MQ_HOST:127.0.0.1}
    port: ${HMDP_MQ_PORT:5672}
    username: ${HMDP_MQ_USER:hmdp}
    password: ${HMDP_MQ_PASSWORD:hmdp-local-dev}
    connection-timeout: 3s
    publisher-confirm-type: correlated
    publisher-returns: true
    cache:
      channel:
        size: 64
    template:
      mandatory: true
    listener:
      simple:
        acknowledge-mode: manual
        concurrency: 2
        max-concurrency: 4
        prefetch: 1
        default-requeue-rejected: true
```

在原有 `hmdp:` 节点下追加（保留 `upload-dir`）：

```yaml
  seckill:
    publish-delay-ms: 200
    recovery-delay-ms: 5000
    init-delay-ms: 2000
    max-pending: 100000
    status-db-after-seconds: 5
  voucher:
    admin-user-ids: ${HMDP_VOUCHER_ADMIN_IDS:}
```

在 YAML 根节点追加（不要放在 `spring` 或 `hmdp` 下）：

```yaml
management:
  server:
    address: 127.0.0.1
    port: 8082
  endpoints:
    web:
      exposure:
        include: health,metrics
```

调度线程池设为 4，避免投递等待 Confirm 时阻塞初始化、恢复与指标采样。管理端口仅绑定本机，部署时不要把 metrics 无鉴权暴露到公网。`HMDP_VOUCHER_ADMIN_IDS` 是教学用创建券账号 ID 白名单（逗号分隔，默认空即拒绝创建）；启动前设置为你第 2 步登录账号的实际数据库 ID。

| 配置 | 含义 |
| --- | --- |
| `publisher-confirm-type: correlated` | Publisher 用 CorrelationData 获得 Broker 确认 |
| `publisher-returns` + `mandatory` | 发现消息无法路由到任何队列的情况 |
| `acknowledge-mode: manual` | 由业务代码在处理完成后确认消息 |
| `concurrency` / `max-concurrency` | 由 Spring 管理消费者线程池 |
| `prefetch: 1` | 每个消费者同时持有尽量少的未确认消息，便于故障恢复 |

### 1.03 执行 MySQL 建表与唯一索引检查

如果数据库里已经有 `tb_voucher_order`，保留历史数据，不要删除重建。新练习库可执行：

```sql
CREATE TABLE IF NOT EXISTS tb_voucher_order (
    id BIGINT NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    voucher_id BIGINT UNSIGNED NOT NULL,
    pay_type TINYINT UNSIGNED NOT NULL DEFAULT 1,
    status TINYINT UNSIGNED NOT NULL DEFAULT 1,
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    pay_time DATETIME NULL,
    use_time DATETIME NULL,
    refund_time DATETIME NULL,
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
        ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY uk_user_voucher (user_id, voucher_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

检查已有表（`CREATE TABLE IF NOT EXISTS` 不会自动改变已有表）：

```sql
SHOW CREATE TABLE tb_voucher_order;
SHOW INDEX FROM tb_voucher_order;
SELECT user_id, voucher_id, COUNT(*) AS n
FROM tb_voucher_order
GROUP BY user_id, voucher_id
HAVING COUNT(*) > 1;
```

确认没有历史重复且没有等价联合唯一约束时，才执行：

```sql
ALTER TABLE tb_voucher_order
    ADD UNIQUE KEY uk_user_voucher (user_id, voucher_id);
```

如果存在历史重复，先核实订单和库存后修复，不要直接删除数据。还要确认已有订单表的列及默认值和本章一致。

新增决策表，记录每个预订订单的最终数据库结果：

```sql
CREATE TABLE IF NOT EXISTS tb_seckill_order_decision (
    order_id BIGINT NOT NULL,
    user_id BIGINT UNSIGNED NOT NULL,
    voucher_id BIGINT UNSIGNED NOT NULL,
    outcome VARCHAR(32) NOT NULL,
    existing_order_id BIGINT NULL,
    redis_archived_at DATETIME NULL,
    create_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
        ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (order_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

`PROCESSING` 只在事务内部暂存，正常提交的结果必须是 `CREATED`、`DB_STOCK_UNAVAILABLE`、`DB_ALREADY_PURCHASED` 之一。`redis_archived_at` 仅在受控归档时记录已核实终态的证据，不改变落单决策。临时异常回滚整个事务，所以不会把暂时失败误记为终态。

如果已创建上一版草案的决策表，先检查列，缺少 `redis_archived_at` 才执行：

```sql
SHOW COLUMNS FROM tb_seckill_order_decision;
-- 仅在缺列时运行：
ALTER TABLE tb_seckill_order_decision ADD COLUMN redis_archived_at DATETIME NULL;
```

新增活动初始化任务表。活动和任务在同一个 MySQL 事务内创建，任务中持久保存创建时的库存和窗口快照。

```sql
CREATE TABLE IF NOT EXISTS tb_seckill_activity_init (
    voucher_id BIGINT UNSIGNED NOT NULL,
    initial_stock INT NOT NULL,
    begin_second BIGINT NOT NULL,
    end_second BIGINT NOT NULL,
    state VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    next_attempt_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    update_time DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (voucher_id),
    KEY idx_state_due (state, next_attempt_at, voucher_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

`PENDING` 表示未完成 Redis 准备；`PREPARED` 表示准备已确认并持久提交，可以开放；`ACTIVE` 表示已开放。ACTIVE 任务永不参与自动库存初始化，防止 Redis 丢失后重新放出已消耗库存。

> 当前仓库 `hmdp.sql` 为空，本节三张表及索引检查不替代第 1–6 步的数据库初始化。请先准备已完成第 6 步的练习库。

### 1.04 新增 `src/main/java/com/hmdp/config/RabbitMQConfig.java`

```java
package com.hmdp.config;

import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
public class RabbitMQConfig {
    public static final String ORDER_EXCHANGE = "seckill.exchange";
    public static final String ORDER_ROUTING_KEY = "seckill.order";
    public static final String ORDER_QUEUE = "seckill.order.queue";

    public static final String DEAD_EXCHANGE = "seckill.dead.exchange";
    public static final String DEAD_ROUTING_KEY = "seckill.order.dead";
    public static final String DEAD_QUEUE = "seckill.order.dlq";

    @Bean
    public Declarables seckillTopology() {
        DirectExchange exchange = new DirectExchange(ORDER_EXCHANGE, true, false);
        DirectExchange deadExchange = new DirectExchange(DEAD_EXCHANGE, true, false);

        Queue deadQueue = QueueBuilder.durable(DEAD_QUEUE)
                .quorum()
                .withArgument("x-delivery-limit", -1)
                .build();

        Queue orderQueue = QueueBuilder.durable(ORDER_QUEUE)
                .quorum()
                .deadLetterExchange(DEAD_EXCHANGE)
                .deadLetterRoutingKey(DEAD_ROUTING_KEY)
                .withArgument("x-dead-letter-strategy", "at-least-once")
                .withArgument("x-overflow", "reject-publish")
                .withArgument("x-max-length", 100_000L)
                .withArgument("x-delivery-limit", 5)
                .build();

        return new Declarables(
                exchange,
                deadExchange,
                deadQueue,
                orderQueue,
                BindingBuilder.bind(deadQueue).to(deadExchange).with(DEAD_ROUTING_KEY),
                BindingBuilder.bind(orderQueue).to(exchange).with(ORDER_ROUTING_KEY)
        );
    }
}
```

`@EnableScheduling` 让后面的 `@Scheduled` 生效。`Declarables` 将交换机、队列、绑定一次交给 Spring AMQP 声明。

```mermaid
flowchart LR
    P[Publisher] --> E[seckill.exchange]
    E -->|seckill.order| Q[seckill.order.queue]
    Q --> C[Listener]
    Q -->|拒绝且不重新入队 / 超过投递限制| D[seckill.dead.exchange]
    D -->|seckill.order.dead| L[seckill.order.dlq]
```

主队列选 Quorum Queue 而非普通 Classic Queue，是为了利用 RabbitMQ 的投递次数限制和更可靠的死信转移。`at-least-once` 死信转移必须同时配置 `reject-publish` 及 DLX。主队列容量限制让 Broker 有机会通过 NACK 将压力传给 Outbox。队列参数在已有同名队列上不能随便改变；出现 `PRECONDITION_FAILED` 时先核对已有队列配置。不要在有未处理订单时删除队列。

死信队列本章不自动消费，因为它的含义是“需要核实/恢复”，而不是“可以立即回补库存”。

## 2. 订单模型、数据库 Mapper 和 ID 生成

### 2.01 新增 `src/main/java/com/hmdp/entity/VoucherOrder.java`

```java
package com.hmdp.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@TableName("tb_voucher_order")
public class VoucherOrder implements Serializable {
    private static final long serialVersionUID = 1L;

    @TableId(value = "id", type = IdType.INPUT)
    private Long id;
    private Long userId;
    private Long voucherId;
    // 1 余额支付，2 支付宝，3 微信。
    private Integer payType;
    // 1 未支付，2 已支付，3 已核销，4 已取消，5 退款中，6 已退款。
    private Integer status;
    private LocalDateTime createTime;
    private LocalDateTime payTime;
    private LocalDateTime useTime;
    private LocalDateTime refundTime;
    private LocalDateTime updateTime;
}
```

这里的订单表 `status` 是支付/核销状态，和 Redis 的 `RESERVED / CREATED / REJECTED` 是两回事。

### 2.02 新增 `src/main/java/com/hmdp/mapper/VoucherOrderMapper.java`

```java
package com.hmdp.mapper;

import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.hmdp.entity.VoucherOrder;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

@Mapper
public interface VoucherOrderMapper extends BaseMapper<VoucherOrder> {
    @Select("""
            SELECT id FROM tb_voucher_order
            WHERE user_id = #{userId} AND voucher_id = #{voucherId}
            """)
    Long findExistingOrderId(@Param("userId") Long userId,
                             @Param("voucherId") Long voucherId);
}
```

### 2.03 新增 `src/main/java/com/hmdp/mapper/SeckillOrderDecisionMapper.java`

```java
package com.hmdp.mapper;

import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

@Mapper
public interface SeckillOrderDecisionMapper {
    record Decision(Long orderId, Long userId, Long voucherId,
                    String outcome, Long existingOrderId, Boolean redisArchived) {}

    @Insert("""
            INSERT INTO tb_seckill_order_decision
                (order_id, user_id, voucher_id, outcome)
            VALUES (#{orderId}, #{userId}, #{voucherId}, 'PROCESSING')
            ON DUPLICATE KEY UPDATE order_id = tb_seckill_order_decision.order_id
            """)
    int ensureDecision(@Param("orderId") Long orderId,
                       @Param("userId") Long userId,
                       @Param("voucherId") Long voucherId);

    @Select("""
            SELECT order_id AS orderId, user_id AS userId, voucher_id AS voucherId,
                   outcome, existing_order_id AS existingOrderId,
                   (redis_archived_at IS NOT NULL) AS redisArchived
            FROM tb_seckill_order_decision WHERE order_id = #{orderId}
            FOR UPDATE
            """)
    Decision lockDecision(@Param("orderId") Long orderId);

    @Select("""
            SELECT order_id AS orderId, user_id AS userId, voucher_id AS voucherId,
                   outcome, existing_order_id AS existingOrderId,
                   (redis_archived_at IS NOT NULL) AS redisArchived
            FROM tb_seckill_order_decision WHERE order_id = #{orderId}
            """)
    Decision findDecision(@Param("orderId") Long orderId);

    @Update("""
            UPDATE tb_seckill_order_decision
            SET outcome = #{outcome}, existing_order_id = #{existingOrderId,jdbcType=BIGINT}
            WHERE order_id = #{orderId} AND outcome = 'PROCESSING'
            """)
    int finishDecision(@Param("orderId") Long orderId,
                       @Param("outcome") String outcome,
                       @Param("existingOrderId") Long existingOrderId);
}
```

MySQL 主键保证同一个 orderId 只有一行决策记录。`ensureDecision` 不覆盖已经完成的决策，`FOR UPDATE` 则锁住这行记录直至事务提交。它解决的是同一订单重复投递时的数据库决策一致性，并不是替代 RabbitMQ 的 ACK。

### 2.04 新增 `src/main/java/com/hmdp/utils/RedisIdWorker.java`

```java
package com.hmdp.utils;

import lombok.RequiredArgsConstructor;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

@Component
@RequiredArgsConstructor
public class RedisIdWorker {
    // 新版使用独立正数 ID 区间，迁移前必须检查历史订单不占用此区间。
    private static final long VERSION_BIT = 1L << 62;
    private static final long BEGIN_TIMESTAMP = 1767225600L; // 2026-01-01 UTC
    private static final int COUNT_BITS = 32;
    private static final long MAX_TIMESTAMP = (1L << 29) - 1;
    private static final long MAX_COUNT = 0xFFFF_FFFFL;
    private static final DateTimeFormatter DAY =
            DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);
    private final StringRedisTemplate redis;

    public Long nextId(String keyPrefix) {
        Instant now = Instant.now();
        long timestamp = now.getEpochSecond() - BEGIN_TIMESTAMP;
        if (timestamp < 0 || timestamp > MAX_TIMESTAMP) {
            throw new IllegalStateException("订单时间戳超出 v2 范围");
        }
        String key = "icr:" + keyPrefix + ":v2:" + DAY.format(now);
        Long count = redis.opsForValue().increment(key);
        if (count == null || count <= 0 || count > MAX_COUNT) {
            throw new IllegalStateException("订单序列号超出范围");
        }
        return VERSION_BIT | (timestamp << COUNT_BITS) | count;
    }
}
```

新版 ID 使用位 62 作为版本标记，位 61 固定为 0，位 60–32 为相对 2026-01-01 UTC 的 29 位秒数（约 17 年），低 32 位是当日自增计数。符号位为 0。ID 区间为 `[4611686018427387904, 6917529027641081855]`，**迁移前必须验证历史 ID 不在该区间**（见 9.03）；若已使用 v2，不能重复初始化计数器。这个设计专门避免仓库实际旧实现 `long timestamp = nowSecond = BEGIN_TIMESTAMP` 和原教学版时间算法的迁移冲突，不要求修改历史订单 ID。UTC 时钟与持久计数器仍是前提；Redis 数据丢失时须停流量、核对已生成 ID 并恢复序列，不声称只靠 Redis 能实现任意故障下的全局唯一。

### 2.05 新增 `src/main/java/com/hmdp/dto/SeckillOrderMessage.java`

```java
package com.hmdp.dto;

public record SeckillOrderMessage(Long id, Long userId, Long voucherId) {
    public boolean valid() {
        return id != null && id > 0
                && userId != null && userId > 0
                && voucherId != null && voucherId > 0;
    }
}
```

### 2.06 新增 `src/main/java/com/hmdp/dto/SeckillOrderStatus.java`

```java
package com.hmdp.dto;

public record SeckillOrderStatus(String orderId, String status, String reason) {}
```

RabbitMQ 消息是 Java 后端之间的 JSON，使用 Long 无精度损失；HTTP 返回给浏览器的订单号使用字符串，避免 JavaScript Number 无法精确表示大于 `2^53 - 1` 的 Long 值。保留原来的秒杀 POST 路径，但前端必须适配订单号字符串。


### 2.07 修复第 6 步：活动初始化的事务边界

原 `VoucherServiceImpl.addSeckillVoucher()` 在 MySQL 事务尚未提交时执行 Redis SET。MySQL 回滚不会回滚 Redis；如果 Redis 库存丢失，也不能直接从 DB 余额重建，因为可能存在已经预订但尚未落单的订单。

本版使用一个持久初始化任务，两次独立事务锁定同一任务行：

```text
事务 A：新增券 + 活动 + PENDING 任务，提交
任务事务 B：锁 PENDING → Redis 原子写库存、窗口、PREPARED → DB PREPARED，提交
任务事务 C：锁 PREPARED → Redis READY（不写库存）→ DB ACTIVE，提交
```

关键点：B 提交前 Redis 不开放预订；C 若 Redis READY 成功但 MySQL 提交失败，下次只会重试 C，绝不会重新初始化库存。即使 READY 后数据库状态暂时还是 PREPARED，也允许请求，因为 B 已持久提交。ACTIVE 后 Redis 记录缺失应拒绝新预订并人工对账，而不是自动重建。

### 2.08 新增 `src/main/java/com/hmdp/mapper/SeckillActivityInitMapper.java`

```java
package com.hmdp.mapper;

import org.apache.ibatis.annotations.*;
import java.util.List;

@Mapper
public interface SeckillActivityInitMapper {
    record Task(Long voucherId, Integer initialStock, Long beginSecond,
                Long endSecond, String state) {}

    @Insert("""
            INSERT INTO tb_seckill_activity_init
              (voucher_id, initial_stock, begin_second, end_second, state)
            VALUES (#{id}, #{stock}, #{begin}, #{end}, 'PENDING')
            """)
    int register(@Param("id") Long id, @Param("stock") int stock,
                 @Param("begin") long begin, @Param("end") long end);

    @Select("""
            SELECT voucher_id FROM tb_seckill_activity_init
            WHERE state IN ('PENDING', 'PREPARED') AND next_attempt_at <= NOW()
            ORDER BY next_attempt_at, voucher_id LIMIT #{limit}
            """)
    List<Long> due(@Param("limit") int limit);

    @Select("""
            SELECT voucher_id AS voucherId, initial_stock AS initialStock,
                   begin_second AS beginSecond, end_second AS endSecond, state
            FROM tb_seckill_activity_init WHERE voucher_id = #{id} FOR UPDATE
            """)
    Task lockTask(@Param("id") Long id);

    @Update("""
            UPDATE tb_seckill_activity_init SET state = #{target}, next_attempt_at = NOW()
            WHERE voucher_id = #{id} AND state = #{expected}
            """)
    int transition(@Param("id") Long id, @Param("expected") String expected,
                   @Param("target") String target);

    @Update("""
            UPDATE tb_seckill_activity_init SET next_attempt_at = NOW() + INTERVAL 15 SECOND
            WHERE voucher_id = #{id} AND state IN ('PENDING', 'PREPARED')
            """)
    int defer(@Param("id") Long id);
}
```



### 2.09 新增 `src/main/resources/init-activity.lua`

```lua
-- KEYS: stock, window, ready; ARGV: initial stock, begin, end
local function typeIs(key, expected)
    local t = redis.call('TYPE', key).ok
    return t == 'none' or t == expected
end
if not typeIs(KEYS[1], 'string') or not typeIs(KEYS[2], 'hash')
    or not typeIs(KEYS[3], 'string') then return -1 end
local stock = tonumber(ARGV[1])
local beginTime = tonumber(ARGV[2])
local endTime = tonumber(ARGV[3])
if not stock or stock < 0 or stock > 2147483647 or stock ~= math.floor(stock)
    or not beginTime or not endTime or beginTime >= endTime then return -1 end
local state = redis.call('GET', KEYS[3])
if state == 'PREPARED' then
    local w = redis.call('HMGET', KEYS[2], 'begin', 'end')
    if redis.call('GET', KEYS[1]) == ARGV[1]
        and w[1] == ARGV[2] and w[2] == ARGV[3] then return 2 end
    return -1
end
-- READY 或无标记但已有数据：不能当作新活动重建。
if state or redis.call('EXISTS', KEYS[1], KEYS[2]) ~= 0 then return -1 end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('HSET', KEYS[2], 'begin', ARGV[2], 'end', ARGV[3])
redis.call('SET', KEYS[3], 'PREPARED')
return 1
```

初始化重试仅允许匹配原始快照的 PREPARED 数据。Lua 不会自动回滚部分写入；遇到数据不完整时保留现场，等待核对，不直接覆盖。

### 2.10 新增 `src/main/resources/activate-activity.lua`

```lua
-- KEYS: stock, window, ready; ARGV: begin, end
if redis.call('TYPE', KEYS[1]).ok ~= 'string'
    or redis.call('TYPE', KEYS[2]).ok ~= 'hash'
    or redis.call('TYPE', KEYS[3]).ok ~= 'string' then return -1 end
local stock = redis.call('GET', KEYS[1])
local w = redis.call('HMGET', KEYS[2], 'begin', 'end')
if not stock or (stock ~= '0' and not string.match(stock, '^[1-9]%d*$'))
    or tonumber(stock) > 2147483647 or w[1] ~= ARGV[1] or w[2] ~= ARGV[2] then return -1 end
local state = redis.call('GET', KEYS[3])
if state == 'READY' then return 2 end
if state ~= 'PREPARED' then return -1 end
redis.call('SET', KEYS[3], 'READY')
return 1
```

开放阶段不会 SET 库存，因此可以安全重复执行。

### 2.11 新增 `src/main/java/com/hmdp/service/impl/SeckillActivityInitializer.java`

```java
package com.hmdp.service.impl;

import com.hmdp.mapper.SeckillActivityInitMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import java.util.List;
import static com.hmdp.utils.RedisConstants.SECKILL_STOCK_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_WINDOW_KEY;

@Service
@RequiredArgsConstructor
public class SeckillActivityInitializer {
    private static final RedisScript<Long> INIT = RedisScript.of(
            new ClassPathResource("init-activity.lua"), Long.class);
    private static final RedisScript<Long> ACTIVATE = RedisScript.of(
            new ClassPathResource("activate-activity.lua"), Long.class);
    private final SeckillActivityInitMapper mapper;
    private final StringRedisTemplate redis;

    public static String readyKey(Long id) { return "seckill:ready:v1:" + id; }

    private List<String> keys(Long id) {
        return List.of(SECKILL_STOCK_KEY + id, SECKILL_WINDOW_KEY + id, readyKey(id));
    }

    @Transactional(rollbackFor = Exception.class)
    public void prepare(Long id) {
        var task = mapper.lockTask(id);
        if (task == null || !"PENDING".equals(task.state())) return;
        Long result = redis.execute(INIT, keys(id), task.initialStock().toString(),
                task.beginSecond().toString(), task.endSecond().toString());
        check(result, id);
        if (mapper.transition(id, "PENDING", "PREPARED") != 1) {
            throw new IllegalStateException("初始化任务状态冲突: " + id);
        }
    }

    @Transactional(rollbackFor = Exception.class)
    public void activate(Long id) {
        var task = mapper.lockTask(id);
        if (task == null || !"PREPARED".equals(task.state())) return;
        Long result = redis.execute(ACTIVATE, keys(id), task.beginSecond().toString(),
                task.endSecond().toString());
        check(result, id);
        if (mapper.transition(id, "PREPARED", "ACTIVE") != 1) {
            throw new IllegalStateException("活动开放状态冲突: " + id);
        }
    }

    private void check(Long code, Long id) {
        if (code == null || (code != 1L && code != 2L)) {
            throw new IllegalStateException("活动 Redis 初始化/开放异常，需要核对 id=" + id + ", code=" + code);
        }
    }
}
```



### 2.12 新增 `src/main/java/com/hmdp/service/impl/SeckillActivityInitJob.java`

```java
package com.hmdp.service.impl;

import com.hmdp.mapper.SeckillActivityInitMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class SeckillActivityInitJob {
    private final SeckillActivityInitMapper mapper;
    private final SeckillActivityInitializer initializer;

    @Scheduled(fixedDelayString = "${hmdp.seckill.init-delay-ms:2000}")
    public void run() {
        for (Long id : mapper.due(16)) {
            try {
                // 两次跨 Bean 调用，必须各自提交；本方法不能加外层事务。
                initializer.prepare(id);
                initializer.activate(id);
            } catch (RuntimeException e) {
                log.error("活动初始化待恢复 voucherId={}", id, e);
                mapper.defer(id);
            }
        }
    }
}
```



### 2.13 替换第 6 步 `src/main/java/com/hmdp/service/impl/VoucherServiceImpl.java`

```java
package com.hmdp.service.impl;

import cn.hutool.core.bean.BeanUtil;
import com.hmdp.dto.VoucherFormDTO;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.Voucher;
import com.hmdp.mapper.SeckillActivityInitMapper;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.service.SeckillVoucherService;
import com.hmdp.service.VoucherService;
import com.hmdp.vo.VoucherVO;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import java.util.List;

@Service
@RequiredArgsConstructor
public class VoucherServiceImpl implements VoucherService {
    private final VoucherMapper voucherMapper;
    private final SeckillVoucherService seckillVoucherService;
    private final SeckillVoucherMapper seckillVoucherMapper;
    private final SeckillActivityInitMapper initMapper;

    @Override
    public Long addVoucher(VoucherFormDTO request) {
        Voucher voucher = BeanUtil.copyProperties(request, Voucher.class);
        voucher.setType(0);
        voucherMapper.insert(voucher);
        return voucher.getId();
    }

    @Override
    public List<VoucherVO> queryVoucherOfShop(Long shopId) {
        return voucherMapper.queryVoucherOfShop(shopId);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public Long addSeckillVoucher(VoucherFormDTO request) {
        Voucher voucher = BeanUtil.copyProperties(request, Voucher.class);
        voucher.setType(1);
        if (voucherMapper.insert(voucher) != 1) throw new IllegalStateException("新增券失败");
        int stock = request.getStock().intValueExact();
        var activity = SeckillVoucher.builder().voucherId(voucher.getId()).stock(stock)
                .beginTime(request.getBeginTime()).endTime(request.getEndTime()).build();
        seckillVoucherService.addActivity(activity);
        // 使用第 6 步的 UNIX_TIMESTAMP 和 MySQL 会话时区，不自行猜测时区。
        var window = seckillVoucherMapper.findWindow(voucher.getId());
        if (window == null || window.beginSecond() >= window.endSecond()
                || initMapper.register(voucher.getId(), stock, window.beginSecond(), window.endSecond()) != 1) {
            throw new IllegalStateException("创建活动初始化任务失败");
        }
        // 不直接写 Redis。事务提交后，初始化任务异步准备并开放活动。
        return voucher.getId();
    }
}
```

创建券成功返回券 ID，不保证 Redis 已就绪。测试前先检查初始化表状态 ACTIVE 和 Redis READY。第 6 步的条件扣库 Mapper/Service 原样保留。

### 2.14 新增 `src/main/java/com/hmdp/utils/VoucherAdminGuard.java`

```java
package com.hmdp.utils;

import com.hmdp.exception.BusinessException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

@Component
public class VoucherAdminGuard {
    private final Set<Long> adminIds;

    public VoucherAdminGuard(@Value("${hmdp.voucher.admin-user-ids:}") String ids) {
        adminIds = Arrays.stream(ids.split(","))
                .map(String::trim).filter(v -> !v.isEmpty()).map(Long::valueOf)
                .collect(Collectors.toUnmodifiableSet());
    }

    public void requireAdmin() {
        var user = UserHolder.getUser();
        if (user == null || !adminIds.contains(user.getId())) {
            throw new BusinessException("无权创建优惠券");
        }
    }
}
```

白名单只是本章的最小权限保护，不是完整商家角色或商铺归属授权。上线必须以真实角色、商铺所有权和审计替代。

### 2.15 替换 `src/main/java/com/hmdp/config/MvcConfig.java`

```java
package com.hmdp.config;

import com.hmdp.interceptor.LoginInterceptor;
import com.hmdp.interceptor.RefreshTokenInterceptor;
import lombok.RequiredArgsConstructor;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
@RequiredArgsConstructor
public class MvcConfig implements WebMvcConfigurer {
    private final StringRedisTemplate stringRedisTemplate;

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new LoginInterceptor())
                .excludePathPatterns("/user/code", "/user/login", "/blog/hot", "/shop/**",
                        "/shop-type/**", "/upload/**", "/voucher/list/**")
                .order(1);
        registry.addInterceptor(new RefreshTokenInterceptor(stringRedisTemplate))
                .addPathPatterns("/**").order(0);
    }
}
```



### 2.16 替换 `src/main/java/com/hmdp/controller/VoucherController.java`

```java
package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.dto.VoucherFormDTO;
import com.hmdp.service.VoucherService;
import com.hmdp.utils.VoucherAdminGuard;
import com.hmdp.vo.VoucherVO;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;
import java.math.BigDecimal;
import java.util.List;

@RestController
@RequestMapping("/voucher")
@RequiredArgsConstructor
public class VoucherController {
    private final VoucherService voucherService;
    private final VoucherAdminGuard adminGuard;

    @PostMapping
    public Result<Long> addVoucher(@RequestBody VoucherFormDTO request) {
        adminGuard.requireAdmin();
        return Result.ok(voucherService.addVoucher(request));
    }

    @PostMapping("/seckill")
    public Result<Long> addSeckillVoucher(@RequestBody VoucherFormDTO request) {
        adminGuard.requireAdmin();
        BigDecimal stock = request.getStock();
        if (stock == null || stock.signum() < 0 || stock.stripTrailingZeros().scale() > 0
                || stock.compareTo(BigDecimal.valueOf(Integer.MAX_VALUE)) > 0) {
            return Result.fail("库存须为 0 至 2147483647 的整数");
        }
        if (request.getBeginTime() == null || request.getEndTime() == null) {
            return Result.fail("请填写活动开始和结束时间");
        }
        request.setBeginTime(request.getBeginTime().withNano(0));
        request.setEndTime(request.getEndTime().withNano(0));
        if (!request.getEndTime().isAfter(request.getBeginTime())) {
            return Result.fail("活动结束时间须晚于开始时间");
        }
        return Result.ok(voucherService.addSeckillVoucher(request));
    }

    @GetMapping("/list/{shopId}")
    public Result<List<VoucherVO>> queryVoucherOfShop(@PathVariable("shopId") Long shopId) {
        return Result.ok(voucherService.queryVoucherOfShop(shopId));
    }
}
```



## 3. Redis 原子预订与预订状态管理

### 3.01 新增/替换 `src/main/resources/seckill.lua`

返回两个字符串（结果码、订单号），不能用 Lua `tonumber` 转换 64 位订单 ID。网络超时重试应带同一个 `Idempotency-Key`；不传 header 时仍可通过用户+券找回有效订单，但被确认拒单释放资格后不保证找回原请求。键空间统一由 Java 构造。

```lua
-- KEYS: stock, buyers, reservation, window, outbox, pending, ready, requests
-- ARGV: voucherId, userId, newOrderId, requestKey(可为空), maxPending
local function validType(key, expected)
    local t = redis.call('TYPE', key).ok
    return t == 'none' or t == expected
end
local expected = {'string','hash','hash','hash','zset','zset','string','hash'}
for i = 1, #expected do
    if not validType(KEYS[i], expected[i]) then
        return redis.error_reply('invalid seckill key type')
    end
end
local function result(code, id) return {code, id or ''} end
local requestKey = ARGV[4]
local maxPending = tonumber(ARGV[5])
if not maxPending or maxPending <= 0 or maxPending ~= math.floor(maxPending) then
    return redis.error_reply('invalid pending limit')
end

-- 先查已接受的请求，再查一人一券映射；售罄/结束后也能找回订单。
if requestKey ~= '' then
    local previous = redis.call('HGET', KEYS[8], requestKey)
    if previous then return result('2', previous) end
end
local owner = redis.call('HGET', KEYS[2], ARGV[2])
if owner then
    if requestKey ~= '' then
        -- 有界保存幂等键，防止同一用户反复构造新 token 占用内存。
        if redis.call('HLEN', KEYS[8]) >= 32 then return result('9') end
        redis.call('HSET', KEYS[8], requestKey, owner)
    end
    return result('2', owner)
end
if redis.call('GET', KEYS[7]) ~= 'READY' then return result('3') end
local window = redis.call('HMGET', KEYS[4], 'begin', 'end')
local beginTime, endTime = tonumber(window[1]), tonumber(window[2])
if not beginTime or not endTime or beginTime >= endTime then return result('3') end
local now = tonumber(redis.call('TIME')[1])
if now < beginTime then return result('4') end
if now >= endTime then return result('5') end
local stock = redis.call('GET', KEYS[1])
if not stock then return result('3') end
-- Redis DECR 只接受规范整数编码；预先检查避免脚本半途失败。
if stock ~= '0' and not string.match(stock, '^[1-9]%d*$') then
    return redis.error_reply('invalid stock')
end
local amount = tonumber(stock)
if not amount or amount > 2147483647 then return redis.error_reply('invalid stock') end
if amount == 0 then return result('1') end
if redis.call('EXISTS', KEYS[3]) == 1
    or redis.call('ZSCORE', KEYS[5], ARGV[3])
    or redis.call('ZSCORE', KEYS[6], ARGV[3]) then return result('6') end
if redis.call('ZCARD', KEYS[6]) >= maxPending then return result('8') end
if requestKey ~= '' and redis.call('HLEN', KEYS[8]) >= 32 then return result('9') end

redis.call('DECR', KEYS[1])
redis.call('HSET', KEYS[2], ARGV[2], ARGV[3])
redis.call('HSET', KEYS[3], 'id', ARGV[3], 'userId', ARGV[2], 'voucherId', ARGV[1],
    'status', 'RESERVED', 'createdAt', tostring(now), 'recoveryAttempts', '0')
redis.call('ZADD', KEYS[5], now, ARGV[3])
redis.call('ZADD', KEYS[6], now + 60, ARGV[3])
if requestKey ~= '' then redis.call('HSET', KEYS[8], requestKey, ARGV[3]) end
return result('0', ARGV[3])
```

| 返回码 | 含义 |
| --- | --- |
| 0 | 新预订成功，返回新 ID |
| 2 | 幂等命中，返回既有 ID，不扣库存、不重复投递 |
| 1 | 库存为 0 |
| 3 | 尚未开放/Redis 活动数据缺失，需要检查初始化任务或对账 |
| 4 / 5 | 尚未开始 / 已结束 |
| 6 | 新 ID 冲突，报警且拒绝 |
| 8 | Pending 全局上限，暂时停止接收新预订 |
| 9 | 单用户单券已接受请求键达到 32 个，使用原请求键查询 |

一个 Lua 运行期间不会有其他 Redis 命令插入，但运行错误不自动回滚已执行写入。类型、库存和容量预检减少常见错误；Redis 仍需要 noeviction、足够内存与持久化。数据损坏、存储丢失或错误中断后必须停流量对账。Lua 中的多 Key 适用于单实例，不能直接部署到 Redis Cluster。

### 3.02 新增/替换 `src/main/resources/finalize-order.lua`

```lua
-- KEYS: reservation, buyers, outbox, pending
-- ARGV: orderId, userId, voucherId, outcome, existingOrderId(可为空)
local expected = {'hash','hash','zset','zset'}
for i = 1, #expected do
    local t = redis.call('TYPE', KEYS[i]).ok
    if t ~= 'none' and t ~= expected[i] then return -2 end
end
local r = redis.call('HMGET', KEYS[1], 'id', 'userId', 'voucherId', 'status', 'reason', 'existingOrderId')
if not r[1] then return 0 end
if r[1] ~= ARGV[1] or r[2] ~= ARGV[2] or r[3] ~= ARGV[3] then return -1 end
local outcome = ARGV[4]
local target, reason = nil, ''
if outcome == 'CREATED' then
    target = 'CREATED'
elseif outcome == 'DB_STOCK_UNAVAILABLE' then
    target, reason = 'REJECTED', outcome
elseif outcome == 'DB_ALREADY_PURCHASED' and ARGV[5] ~= '' then
    target, reason = 'REJECTED', outcome
else return -2 end
local function cleanup()
    redis.call('HDEL', KEYS[1], 'publishToken')
    redis.call('ZREM', KEYS[3], ARGV[1])
    redis.call('ZREM', KEYS[4], ARGV[1])
end
if r[4] == target and (target == 'CREATED' or r[5] == reason)
    and (r[6] or '') == ARGV[5] then
    cleanup()
    return 2
end
if r[4] ~= 'RESERVED' then return -2 end
local owner = redis.call('HGET', KEYS[2], ARGV[2])
if target == 'CREATED' then
    if not owner or owner == ARGV[1] then
        redis.call('HSET', KEYS[2], ARGV[2], ARGV[1])
    else return -2 end
elseif owner == ARGV[1] then
    if outcome == 'DB_ALREADY_PURCHASED' then
        redis.call('HSET', KEYS[2], ARGV[2], ARGV[5])
    else
        redis.call('HDEL', KEYS[2], ARGV[2])
    end
elseif outcome == 'DB_ALREADY_PURCHASED' and not owner then
    redis.call('HSET', KEYS[2], ARGV[2], ARGV[5])
end
redis.call('HSET', KEYS[1], 'status', target, 'reason', reason,
    'existingOrderId', ARGV[5], 'finishedAt', tostring(redis.call('TIME')[1]))
cleanup()
return 1
```

| 数据库终态 | 买家映射 | Redis 库存 | Pending |
| --- | --- | --- | --- |
| CREATED | 保留/恢复当前订单 | 不再扣减 | 清除 |
| DB_STOCK_UNAVAILABLE | 仅释放属于本次的资格 | 不回加 | 清除 |
| DB_ALREADY_PURCHASED | 映射到真实订单（不覆盖后来资格） | 不盲目回加 | 清除 |
| 未知异常、死信 | 不变 | 不变 | 保留 |

明确拒单也不等于可以盲目增加库存：库存不足意味着数据库与 Redis 可能已偏离。此处采取保守策略，牺牲少量可用库存以避免错误超卖，后续在停流量对账后恢复。旧幂等键仍指向原拒单，用户若业务允许再次尝试，应使用新键。真正的订单取消/支付超时释放不在本章范围。

### 3.03 新增 `src/main/resources/claim-outbox.lua`

```lua
-- KEYS: reservation, outbox; ARGV: orderId, token, leaseSeconds
local due = redis.call('ZSCORE', KEYS[2], ARGV[1])
local now = tonumber(redis.call('TIME')[1])
if not due or tonumber(due) > now then return 0 end
local r = redis.call('HMGET', KEYS[1], 'id', 'status')
if r[1] ~= ARGV[1] or r[2] ~= 'RESERVED' then return -1 end
redis.call('HSET', KEYS[1], 'publishToken', ARGV[2])
redis.call('ZADD', KEYS[2], 'XX', now + tonumber(ARGV[3]), ARGV[1])
return 1
```

先领取租约再投递。定时任务或多实例不能重复领取尚未到期的同一记录。应用宕机后租约自然到期，允许再次投递。

### 3.04 新增 `src/main/resources/settle-outbox.lua`

```lua
-- KEYS: reservation, outbox; ARGV: orderId, token, ack(1/0), retryDelaySeconds
local r = redis.call('HMGET', KEYS[1], 'id', 'status', 'publishToken')
if r[1] ~= ARGV[1] or r[2] ~= 'RESERVED' or r[3] ~= ARGV[2] then return 0 end
if not redis.call('ZSCORE', KEYS[2], ARGV[1]) then return 0 end
if ARGV[3] == '1' then
    redis.call('ZREM', KEYS[2], ARGV[1])
else
    local now = tonumber(redis.call('TIME')[1])
    redis.call('ZADD', KEYS[2], 'XX', now + tonumber(ARGV[4]), ARGV[1])
end
redis.call('HDEL', KEYS[1], 'publishToken')
return 1
```

Confirm 按 token CAS 结算；旧尝试超时后迟到的 ACK/NACK 不会删除或复活新尝试的标记。只有 Broker ACK 且无 Return 才传 1。

### 3.05 新增 `src/main/resources/defer-index.lua`

```lua
-- KEYS: one zset; ARGV: orderId, delaySeconds
-- 只推迟仍存在且已到期的记录，不覆盖别的任务已经领取的租约。
local due = redis.call('ZSCORE', KEYS[1], ARGV[1])
local now = tonumber(redis.call('TIME')[1])
if not due or tonumber(due) > now then return 0 end
redis.call('ZADD', KEYS[1], 'XX', now + tonumber(ARGV[2]), ARGV[1])
return 1
```



### 3.06 新增 `src/main/resources/recover-pending.lua`

```lua
-- KEYS: reservation, pending, outbox; ARGV: orderId, userId, voucherId
local due = redis.call('ZSCORE', KEYS[2], ARGV[1])
local now = tonumber(redis.call('TIME')[1])
if not due or tonumber(due) > now then return 0 end
local r = redis.call('HMGET', KEYS[1], 'id','userId','voucherId','status','recoveryAttempts')
if r[1] ~= ARGV[1] or r[2] ~= ARGV[2] or r[3] ~= ARGV[3] or r[4] ~= 'RESERVED' then return -1 end
if redis.call('ZSCORE', KEYS[3], ARGV[1]) then
    redis.call('ZADD', KEYS[2], 'XX', now + 30, ARGV[1])
    return 2 -- 还在 Outbox，交给 Publisher，不消耗重放额度
end
local attempts = tonumber(r[5])
if not attempts or attempts < 0 or attempts ~= math.floor(attempts) then return -1 end
if attempts >= 3 then
    redis.call('ZADD', KEYS[2], 'XX', now + 300, ARGV[1])
    return -2 -- 不再自动重放，但仍定期查 DB，允许修复晚到的终态
end
-- 此时不知道原消息仍在 MQ、已死信还是已丢失。允许受控重复投递。
redis.call('HINCRBY', KEYS[1], 'recoveryAttempts', 1)
redis.call('ZADD', KEYS[3], 'NX', now, ARGV[1])
redis.call('ZADD', KEYS[2], 'XX', now + 180, ARGV[1])
return 1
```

自动重放是额外恢复策略，不是无限延长 Broker 重试；总计最多 3 次业务重放（不含正常 Publisher 未确认重试）。并发扫描由 Pending score 的原子判断约束。

### 3.07 新增/替换 `src/main/java/com/hmdp/service/impl/ReservationStore.java`

```java
package com.hmdp.service.impl;

import com.hmdp.dto.SeckillOrderMessage;
import com.hmdp.mapper.SeckillOrderDecisionMapper.Decision;
import lombok.RequiredArgsConstructor;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class ReservationStore {
    public static final String OUTBOX = "seckill:outbox";
    public static final String PENDING = "seckill:pending";
    private static final RedisScript<Long> FINALIZE = script("finalize-order.lua");
    private static final RedisScript<Long> CLAIM = script("claim-outbox.lua");
    private static final RedisScript<Long> SETTLE = script("settle-outbox.lua");
    private static final RedisScript<Long> DEFER = script("defer-index.lua");
    private static final RedisScript<Long> RECOVER = script("recover-pending.lua");
    private final StringRedisTemplate redis;

    private static RedisScript<Long> script(String path) {
        return RedisScript.of(new ClassPathResource(path), Long.class);
    }
    public static String buyersKey(Long id) { return "seckill:buyers:" + id; }
    public static String reservationKey(Long id) { return "seckill:reservation:" + id; }
    public static String requestsKey(Long voucherId, Long userId) {
        return "seckill:requests:" + voucherId + ":" + userId;
    }
    public record Reservation(SeckillOrderMessage message, String status, String reason, long createdAt) {
        public boolean terminal() { return "CREATED".equals(status) || "REJECTED".equals(status); }
    }

    public Reservation find(Long id) {
        Map<Object, Object> f = redis.opsForHash().entries(reservationKey(id));
        if (f.isEmpty()) return null;
        var message = new SeckillOrderMessage(Long.parseLong((String) f.get("id")),
                Long.parseLong((String) f.get("userId")), Long.parseLong((String) f.get("voucherId")));
        String status = (String) f.get("status");
        long createdAt = Long.parseLong((String) f.get("createdAt"));
        if (!message.valid() || !id.equals(message.id()) || createdAt <= 0
                || !("RESERVED".equals(status) || "CREATED".equals(status) || "REJECTED".equals(status))) {
            throw new IllegalStateException("预订记录损坏: " + id);
        }
        return new Reservation(message, status, (String) f.get("reason"), createdAt);
    }

    public Set<String> due(String index, int limit) {
        var result = redis.opsForZSet().rangeByScore(index, 0, Instant.now().getEpochSecond(), 0, limit);
        return result == null ? Set.of() : result;
    }

    private long execute(RedisScript<Long> script, List<String> keys, String... args) {
        Long code = redis.execute(script, keys, (Object[]) args);
        if (code == null) throw new IllegalStateException("Redis 脚本未返回结果");
        return code;
    }
    public long claim(Long id, String token) {
        return execute(CLAIM, List.of(reservationKey(id), OUTBOX), id.toString(), token, "60");
    }
    public void settle(Long id, String token, boolean confirmed) {
        execute(SETTLE, List.of(reservationKey(id), OUTBOX), id.toString(), token,
                confirmed ? "1" : "0", "5");
    }
    public void defer(String index, String id, long seconds) {
        execute(DEFER, List.of(index), id, Long.toString(seconds));
    }
    public long recover(SeckillOrderMessage m) {
        return execute(RECOVER, List.of(reservationKey(m.id()), PENDING, OUTBOX),
                m.id().toString(), m.userId().toString(), m.voucherId().toString());
    }
    public static boolean sameIdentity(SeckillOrderMessage m, Decision d) {
        return d != null && m.id().equals(d.orderId()) && m.userId().equals(d.userId())
                && m.voucherId().equals(d.voucherId());
    }
    public static boolean terminalDecision(Decision d) {
        return d != null && ("CREATED".equals(d.outcome()) || "DB_STOCK_UNAVAILABLE".equals(d.outcome())
                || ("DB_ALREADY_PURCHASED".equals(d.outcome()) && d.existingOrderId() != null));
    }
    public void finish(SeckillOrderMessage m, Decision d) {
        if (!sameIdentity(m, d) || !terminalDecision(d)) {
            throw new IllegalStateException("数据库决策与预订身份/状态不一致");
        }
        long code = execute(FINALIZE, List.of(reservationKey(m.id()), buyersKey(m.voucherId()), OUTBOX, PENDING),
                m.id().toString(), m.userId().toString(), m.voucherId().toString(), d.outcome(),
                d.existingOrderId() == null ? "" : d.existingOrderId().toString());
        if (code != 1 && code != 2) throw new IllegalStateException("终态同步失败 id=" + m.id() + ", code=" + code);
    }
}
```

Java 统一管理 Key 和 Redis 状态转换。`due()` 使用应用时间筛选，脚本以 Redis TIME 复核，部署时应确保时钟同步；时钟偏差可能延迟扫描，但不能让过早领取通过。

## 4. 秒杀入口与状态查询

### 4.01 新增/替换 `src/main/java/com/hmdp/service/VoucherOrderService.java`

```java
package com.hmdp.service;

import com.hmdp.dto.SeckillOrderStatus;

public interface VoucherOrderService {
    Long seckillVoucher(Long voucherId, String requestKey);
    SeckillOrderStatus queryStatus(Long orderId);
}
```

### 4.02 新增/替换 `src/main/java/com/hmdp/service/impl/VoucherOrderServiceImpl.java`

```java
package com.hmdp.service.impl;

import com.hmdp.dto.SeckillOrderStatus;
import com.hmdp.exception.BusinessException;
import com.hmdp.mapper.SeckillOrderDecisionMapper;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.VoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Service;
import java.time.Instant;
import java.util.List;
import static com.hmdp.utils.RedisConstants.SECKILL_STOCK_KEY;
import static com.hmdp.utils.RedisConstants.SECKILL_WINDOW_KEY;

@Service
@RequiredArgsConstructor
@Slf4j
public class VoucherOrderServiceImpl implements VoucherOrderService {
    // Spring Data Redis MULTI 返回 List，脚本内部全部返回字符串以保留 long 精度。
    private static final RedisScript<List> SECKILL_SCRIPT = RedisScript.of(
            new ClassPathResource("seckill.lua"), List.class);
    private final RedisIdWorker redisIdWorker;
    private final StringRedisTemplate redis;
    private final ReservationStore reservations;
    private final SeckillOrderDecisionMapper decisionMapper;
    private final VoucherOrderMapper orderMapper;
    @Value("${hmdp.seckill.max-pending:100000}")
    private long maxPending;
    @Value("${hmdp.seckill.status-db-after-seconds:5}")
    private long statusDbAfterSeconds;

    @Override
    public Long seckillVoucher(Long voucherId, String requestKey) {
        if (voucherId == null || voucherId <= 0) throw new BusinessException("优惠券 ID 无效");
        if (requestKey == null) requestKey = "";
        if (!requestKey.isEmpty() && !requestKey.matches("[A-Za-z0-9._:-]{1,80}")) {
            throw new BusinessException("Idempotency-Key 格式无效");
        }
        if (maxPending <= 0 || statusDbAfterSeconds < 0) throw new IllegalStateException("秒杀配置无效");
        Long userId = UserHolder.getUser().getId();
        Long proposedId = redisIdWorker.nextId("order");
        List<String> keys = List.of(SECKILL_STOCK_KEY + voucherId,
                ReservationStore.buyersKey(voucherId), ReservationStore.reservationKey(proposedId),
                SECKILL_WINDOW_KEY + voucherId, ReservationStore.OUTBOX, ReservationStore.PENDING,
                SeckillActivityInitializer.readyKey(voucherId), ReservationStore.requestsKey(voucherId, userId));
        List<?> reply = redis.execute(SECKILL_SCRIPT, keys, voucherId.toString(), userId.toString(),
                proposedId.toString(), requestKey, Long.toString(maxPending));
        if (reply == null || reply.size() != 2) throw new IllegalStateException("秒杀脚本结果无效");
        String code = String.valueOf(reply.get(0));
        return switch (code) {
            case "0", "2" -> Long.parseLong(String.valueOf(reply.get(1)));
            case "1" -> throw new BusinessException("库存不足");
            case "3" -> throw new BusinessException("活动尚未就绪或库存待核对，请稍后再试");
            case "4" -> throw new BusinessException("秒杀尚未开始");
            case "5" -> throw new BusinessException("秒杀已结束");
            case "6" -> throw new IllegalStateException("订单 ID 冲突: " + proposedId);
            case "8" -> throw new BusinessException("订单处理中，请稍后重试");
            case "9" -> throw new BusinessException("请求键过多，请使用原请求键或查询已有订单");
            default -> throw new IllegalStateException("未知秒杀结果: " + code);
        };
    }

    @Override
    public SeckillOrderStatus queryStatus(Long orderId) {
        if (orderId == null || orderId <= 0) throw new BusinessException("订单不存在");
        Long userId = UserHolder.getUser().getId();
        ReservationStore.Reservation r = null;
        RuntimeException redisFailure = null;
        try {
            r = reservations.find(orderId);
        } catch (RuntimeException e) {
            // Redis 异常/记录损坏时，数据库已有终态仍可对其所属用户返回。
            redisFailure = e;
            log.warn("读取预订失败 id={}", orderId, e);
        }
        if (r != null) {
            if (!userId.equals(r.message().userId())) throw new BusinessException("订单不存在");
            if (r.terminal() || Instant.now().getEpochSecond() - r.createdAt() < statusDbAfterSeconds) {
                return new SeckillOrderStatus(orderId.toString(), r.status(),
                        r.reason() == null || r.reason().isBlank() ? null : r.reason());
            }
        }
        // RESERVED 超过阈值或 Redis 不可用/记录缺失：查询 MySQL 权威决策。
        var decision = decisionMapper.findDecision(orderId);
        if (decision != null) {
            if (!userId.equals(decision.userId())) throw new BusinessException("订单不存在");
            if (r != null && !ReservationStore.sameIdentity(r.message(), decision)) {
                throw new IllegalStateException("预订与数据库身份冲突: " + orderId);
            }
            if (!ReservationStore.terminalDecision(decision)) {
                throw new IllegalStateException("数据库决策异常: " + orderId);
            }
            if (r != null) {
                try {
                    // 已有持久终态才允许修复；不重复扣库、不自动增加库存。
                    reservations.finish(r.message(), decision);
                } catch (RuntimeException e) {
                    // DB 的终态仍然有效；Pending 恢复任务会继续尝试同步 Redis。
                    log.warn("查询触发终态修复失败 id={}", orderId, e);
                }
            }
            return "CREATED".equals(decision.outcome())
                    ? new SeckillOrderStatus(orderId.toString(), "CREATED", null)
                    : new SeckillOrderStatus(orderId.toString(), "REJECTED", decision.outcome());
        }
        if (r != null) return new SeckillOrderStatus(orderId.toString(), "RESERVED", null);
        // 兼容旧 Stream 版本的已落单记录；新版订单与决策应当同时提交。
        var order = orderMapper.selectById(orderId);
        if (order != null && userId.equals(order.getUserId())) {
            return new SeckillOrderStatus(orderId.toString(), "CREATED", null);
        }
        // Redis 异常时不能确定是否曾预订。不要把依赖故障伪装成不存在。
        if (redisFailure != null) throw new IllegalStateException("订单状态暂不可用", redisFailure);
        throw new BusinessException("订单不存在");
    }
}
```

`seckillVoucher()` 不再在窗口缺失时临时查库重建。第 2.07–2.13 节已经准备活动库存与窗口；没有 READY 或关键数据缺失时拒绝新预订。这样不会在活动运行中重新放出库存。

**请求幂等与业务幂等不同。** 客户端为一次点击生成随机 `Idempotency-Key`，网络超时重试使用相同的键。Lua 先查该键，再查用户+券的有效买家映射。新键最多记录 32 个成功接受的请求；同一个已有键始终可查询。无 header 时只能找回仍有效的订单。库存不足等未接受请求不保存键，允许之后重试。每次 HTTP 请求仍会消耗一个候选 ID，命中幂等时有 ID 间隙是正常的。订单号一律用字符串传给浏览器。

**状态查询**：可信 Redis 终态直接返回；RESERVED 刚产生时避免每次轮询都查库；超过阈值后读 MySQL 决策。若数据库已提交但 Redis 没同步，返回 DB 结果并尽力修复 Redis。Redis 不可用而 DB 也没有终态时，明确返回暂不可用。数据库不可用时超过阈值的查询会失败，不能伪造终态。前端建议 1–2 秒轮询，逐步退避并限制总次数。

### 4.03 新增/替换 `src/main/java/com/hmdp/controller/VoucherOrderController.java`

```java
package com.hmdp.controller;

import com.hmdp.dto.Result;
import com.hmdp.dto.SeckillOrderStatus;
import com.hmdp.service.VoucherOrderService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/voucher-order")
@RequiredArgsConstructor
public class VoucherOrderController {
    private final VoucherOrderService voucherOrderService;

    @PostMapping("/seckill/{id}")
    public Result<String> seckillVoucher(@PathVariable("id") Long voucherId,
            @RequestHeader(value = "Idempotency-Key", required = false) String requestKey) {
        return Result.ok(voucherOrderService.seckillVoucher(voucherId, requestKey).toString());
    }

    @GetMapping("/status/{id}")
    public Result<SeckillOrderStatus> queryStatus(@PathVariable("id") Long orderId) {
        return Result.ok(voucherOrderService.queryStatus(orderId));
    }
}
```

第 2 步登录拦截器继续保护 `/voucher-order/**`。第 2.15 节另行保护优惠券创建入口。

## 5. Publisher：从 Redis Outbox 可靠投递 RabbitMQ

### 5.01 新增/替换 `src/main/java/com/hmdp/mq/OrderMessagePublisher.java`

上一版逐条发送后阻塞 3 秒等待 Confirm，吞吐受限。本版先领取最多 32 个投递租约并发送，再在一批共享的确认等待窗口内处理各条 Confirm，仍保留每条的独立 CorrelationData。Redis 操作在调度线程完成，不在 AMQP I/O 或确认回调线程中阻塞。

```java
package com.hmdp.mq;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.config.RabbitMQConfig;
import com.hmdp.dto.SeckillOrderMessage;
import com.hmdp.service.impl.ReservationStore;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
@Slf4j
@RequiredArgsConstructor
public class OrderMessagePublisher {
    private static final int BATCH_SIZE = 32;
    private final ReservationStore reservations;
    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;
    private final MeterRegistry metrics;
    private record Attempt(Long id, String token, CorrelationData correlation) {}

    @Scheduled(fixedDelayString = "${hmdp.seckill.publish-delay-ms:200}")
    public void publishPendingOrders() {
        List<Attempt> batch = new ArrayList<>(BATCH_SIZE);
        try {
            for (String value : reservations.due(ReservationStore.OUTBOX, BATCH_SIZE)) {
                if (Thread.currentThread().isInterrupted()) break;
                Long id;
                ReservationStore.Reservation r;
                try {
                    id = Long.parseLong(value);
                    r = reservations.find(id);
                    if (r == null || r.terminal()) {
                        // 不盲目删除异常 Outbox；终态需要由持久决策核实。
                        log.error("Outbox 与预订状态不一致 id={}", value);
                        reservations.defer(ReservationStore.OUTBOX, value, 60);
                        continue;
                    }
                } catch (RuntimeException e) {
                    log.error("读取待投递记录失败 id={}", value, e);
                    reservations.defer(ReservationStore.OUTBOX, value, 60);
                    continue;
                }
                String token = UUID.randomUUID().toString();
                long claimed = reservations.claim(id, token);
                if (claimed != 1L) {
                    if (claimed < 0) reservations.defer(ReservationStore.OUTBOX, value, 60);
                    continue;
                }
                var attempt = new Attempt(id, token, new CorrelationData(token));
                try {
                    send(r.message(), attempt.correlation());
                    batch.add(attempt);
                } catch (JsonProcessingException | RuntimeException e) {
                    log.warn("发送异常 id={}", id, e);
                    settle(attempt, false);
                    // MQ 可能整体不可用；不连续发满整批，已发送的仍在 finally 中结算。
                    break;
                }
            }
        } finally {
            awaitBatch(batch);
        }
    }

    private void send(SeckillOrderMessage order, CorrelationData correlation)
            throws JsonProcessingException {
        MessageProperties properties = new MessageProperties();
        properties.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        properties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        properties.setMessageId(order.id().toString());
        var message = new Message(objectMapper.writeValueAsBytes(order), properties);
        rabbitTemplate.send(RabbitMQConfig.ORDER_EXCHANGE, RabbitMQConfig.ORDER_ROUTING_KEY,
                message, correlation);
    }

    private void awaitBatch(List<Attempt> batch) {
        // 整批共用 3 秒等待，而不是 32 * 3 秒；send 本身仍可能耗时。
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        for (Attempt a : batch) {
            if (Thread.currentThread().isInterrupted()) return; // 剩余租约到期后恢复
            boolean confirmed = false;
            try {
                var confirm = a.correlation().getFuture().get(
                        Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                confirmed = confirm.isAck() && a.correlation().getReturned() == null;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException | TimeoutException | RuntimeException e) {
                log.warn("投递结果未知 id={}", a.id(), e);
            }
            settle(a, confirmed);
        }
    }

    private void settle(Attempt a, boolean confirmed) {
        metrics.counter("hmdp.seckill.publish.confirm", "result", confirmed ? "ok" : "failed").increment();
        try {
            reservations.settle(a.id(), a.token(), confirmed);
        } catch (RuntimeException e) {
            // Redis 不可用时保留租约，稍后到期恢复。不能假装已结算。
            log.error("Outbox 结算失败 id={}", a.id(), e);
        }
    }
}
```

**学习重点：** `messageId` 是稳定的业务订单 ID；`correlationId`/token 是本次投递尝试的 ID。Spring AMQP 3.2 的 `CorrelationData#getFuture()` 和 `getReturned()` 用于区分 NACK、Return 和超时。Return 说明没有路由成功，即使 Confirm 是 ACK 也不能删除 Outbox。Broker 接收并不代表消费成功。

| 情况 | 处理 |
| --- | --- |
| Broker ACK 且无 Return | 仅匹配当前 token 的租约可以清除 Outbox |
| NACK / Return / 超时 / 发送异常 | token 匹配时安排 5 秒后重试 |
| 应用在租约领取后宕机 | 60 秒后其他任务可领取 |
| 已成功投递但删除标记前宕机 | 允许重复投递，数据库幂等处理 |
| 旧 Confirm 迟到 | token 不一致，不影响新租约 |
| 消费者先完成终态 | Lua 清理两个索引及 token，迟到结算无效 |
| MQ 拒绝新消息 | Outbox 保留，Pending 上限阻止无限接收新预订 |

单次调度最多发 32 条，确认等待共享期限。由于网络阻塞、Broker 流控或租约超时后的旧尝试，不能保证 Broker 中绝对只有 32 条在途消息，也不保证 `send()` 自身在 3 秒内结束。配置 channel cache 为 64，减少并行确认引起的通道频繁创建；生产需要连接超时、专用发布连接、严格 in-flight 限额与压测。此处不追求最大吞吐，而是确保机制完整且可读。

## 6. Consumer：事务写单、幂等性与 ACK

### 6.01 新增/替换 `src/main/java/com/hmdp/service/impl/VoucherOrderWriter.java`

```java
package com.hmdp.service.impl;

import com.hmdp.dto.SeckillOrderMessage;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.SeckillOrderDecisionMapper;
import com.hmdp.mapper.SeckillOrderDecisionMapper.Decision;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.SeckillVoucherService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.annotation.Isolation;

@Service
@RequiredArgsConstructor
public class VoucherOrderWriter {
    private final VoucherOrderMapper orderMapper;
    private final SeckillOrderDecisionMapper decisionMapper;
    private final SeckillVoucherService seckillVoucherService;

    @Transactional(rollbackFor = Exception.class, isolation = Isolation.READ_COMMITTED)
    public Decision createVoucherOrder(SeckillOrderMessage message) {
        decisionMapper.ensureDecision(message.id(), message.userId(), message.voucherId());
        Decision decision = decisionMapper.lockDecision(message.id());
        if (decision == null || !message.userId().equals(decision.userId())
                || !message.voucherId().equals(decision.voucherId())) {
            throw new IllegalStateException("订单决策身份冲突: " + message.id());
        }
        if (!"PROCESSING".equals(decision.outcome())) {
            // 重投同一订单：直接返回持久化终态，不重复修改库存。
            return decision;
        }

        // 兼容此前已经创建但没有决策记录的订单，并检查订单 ID 碰撞。
        VoucherOrder existing = orderMapper.selectById(message.id());
        if (existing != null) {
            if (!message.userId().equals(existing.getUserId())
                    || !message.voucherId().equals(existing.getVoucherId())) {
                throw new IllegalStateException("订单主键冲突: " + message.id());
            }
            return finish(message, "CREATED", null);
        }

        Long existingOrderId = orderMapper.findExistingOrderId(message.userId(), message.voucherId());
        if (existingOrderId != null) {
            return finish(message, "DB_ALREADY_PURCHASED", existingOrderId);
        }

        // 第 6 步：UPDATE ... SET stock = stock - 1 WHERE voucher_id = ? AND stock > 0
        boolean deducted = seckillVoucherService.deductStock(message.voucherId());
        if (!deducted) {
            // 等待库存行锁期间，另一笔同用户同券订单可能已提交。
            // READ_COMMITTED 下重新查询，避免沿用早先的快照误分类。
            Long purchased = orderMapper.findExistingOrderId(message.userId(), message.voucherId());
            if (purchased != null) return finish(message, "DB_ALREADY_PURCHASED", purchased);
            return finish(message, "DB_STOCK_UNAVAILABLE", null);
        }

        VoucherOrder order = VoucherOrder.builder()
                .id(message.id())
                .userId(message.userId())
                .voucherId(message.voucherId())
                .payType(1)
                .status(1)
                .build();
        if (orderMapper.insert(order) != 1) {
            throw new IllegalStateException("插入订单失败: " + message.id());
        }
        return finish(message, "CREATED", null);
    }

    private Decision finish(SeckillOrderMessage message, String outcome, Long existingOrderId) {
        if (decisionMapper.finishDecision(message.id(), outcome, existingOrderId) != 1) {
            throw new IllegalStateException("保存订单决策失败: " + message.id());
        }
        return new Decision(message.id(), message.userId(), message.voucherId(), outcome, existingOrderId, false);
    }
}
```

这一段代码最重要的不是插单，而是事务边界：

```text
BEGIN
  INSERT/锁定订单决策记录
  检查已有决策、订单主键和用户券唯一性
  UPDATE 库存（stock > 0）
  INSERT 订单
  UPDATE 决策记录为最终结果
COMMIT
```

事务使用 READ_COMMITTED，使等待库存行锁后重新查询已购买订单时看到最近提交的结果；唯一索引仍是最终约束。如果插入订单发生唯一索引冲突、死锁或其他异常，库存和未完成的决策会一起回滚。不要在这个事务方法内部捕获异常后假装成功；让异常向外传播，下一次消费重新核对数据库。

第 6 步 `SeckillVoucherMapper` 的条件扣减 SQL 完全保留：

```sql
UPDATE tb_seckill_voucher
SET stock = stock - 1
WHERE voucher_id = #{voucherId} AND stock > 0;
```

这里不是先查库存再扣减。它通过一条条件 UPDATE 在数据库层保护最终库存。不同订单发生并发时，MySQL 行锁和唯一约束是最后一道保护。`VoucherOrderWriter` 是独立 Spring Bean，Listener 跨 Bean 调用事务方法，避免同类自调用绕过事务代理；返回到 Listener 时事务已经正常提交，提交异常也会向外传播。

### 6.02 新增 `src/main/java/com/hmdp/mq/VoucherOrderListener.java`

```java
package com.hmdp.mq;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.hmdp.config.RabbitMQConfig;
import com.hmdp.dto.SeckillOrderMessage;
import com.hmdp.mapper.SeckillOrderDecisionMapper;
import com.hmdp.service.impl.ReservationStore;
import com.hmdp.service.impl.VoucherOrderWriter;
import com.rabbitmq.client.Channel;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
@Slf4j
@RequiredArgsConstructor
public class VoucherOrderListener {
    private final ObjectMapper objectMapper;
    private final RedissonClient redissonClient;
    private final ReservationStore reservations;
    private final VoucherOrderWriter orderWriter;
    private final SeckillOrderDecisionMapper decisionMapper;
    private final MeterRegistry metrics;

    @RabbitListener(queues = RabbitMQConfig.ORDER_QUEUE)
    public void onMessage(Message raw, Channel channel) throws IOException {
        long tag = raw.getMessageProperties().getDeliveryTag();
        SeckillOrderMessage message;
        try {
            message = objectMapper.readValue(raw.getBody(), SeckillOrderMessage.class);
            if (message == null || !message.valid()) {
                throw new IllegalArgumentException("订单 ID 字段无效");
            }
        } catch (IOException | RuntimeException e) {
            metrics.counter("hmdp.seckill.consume", "result", "invalid").increment();
            log.error("非法订单消息 messageId={}", raw.getMessageProperties().getMessageId(), e);
            channel.basicReject(tag, false); // 格式错误，直接进入死信。
            return;
        }

        long started = System.nanoTime();
        try {
            consume(message);
        } catch (InvalidOrderMessage e) {
            metrics.counter("hmdp.seckill.consume", "result", "invalid").increment();
            log.error("订单消息身份不可信 id={}", message.id(), e);
            channel.basicReject(tag, false);
            return;
        } catch (RuntimeException e) {
            metrics.counter("hmdp.seckill.consume", "result", "retry").increment();
            log.warn("订单处理暂时失败 id={}", message.id(), e);
            backoff(raw);
            // 计入 Quorum Queue 投递次数；超过上限后由 Broker 转入死信。
            channel.basicReject(tag, true);
            return;
        } finally {
            metrics.timer("hmdp.seckill.consume.duration").record(
                    System.nanoTime() - started, java.util.concurrent.TimeUnit.NANOSECONDS);
        }

        // 不要放进上面的业务 try/catch：ACK 发送失败时不再对同一 tag 发送 reject。
        // 连接失效后未确认消息可能被重投，由数据库决策保证幂等。
        channel.basicAck(tag, false);
        metrics.counter("hmdp.seckill.consume", "result", "acked").increment();
    }

    private void consume(SeckillOrderMessage message) {
        RLock lock = redissonClient.getLock("lock:order:" + message.userId() + ":" + message.voucherId());
        if (!lock.tryLock()) {
            throw new IllegalStateException("用户订单锁暂不可用");
        }
        try {
            var reservation = reservations.find(message.id());
            if (reservation == null) {
                var decision = decisionMapper.findDecision(message.id());
                if (ReservationStore.sameIdentity(message, decision)
                        && ReservationStore.terminalDecision(decision)
                        && Boolean.TRUE.equals(decision.redisArchived())) {
                    // 仅有明确、持久的已核实归档证明时，才允许无 Redis 记录直接 ACK。
                    return;
                }
                throw new InvalidOrderMessage("预订缺失且没有可信归档证明，需要核对");
            }
            if (!reservation.message().equals(message)) {
                throw new InvalidOrderMessage("消息与 Redis 预订身份不一致");
            }
            // Redis 已是终态时，必须有对应的持久决策；不允许丢失决策后重新落单。
            if (reservation.terminal()) {
                var decision = decisionMapper.findDecision(message.id());
                if (!ReservationStore.sameIdentity(message, decision) || !ReservationStore.terminalDecision(decision)) {
                    throw new InvalidOrderMessage("Redis 已是终态但数据库决策缺失");
                }
                reservations.finish(message, decision);
                return;
            }
            var decision = orderWriter.createVoucherOrder(message);
            // createVoucherOrder 已跨 Spring 事务代理返回，MySQL 已提交。
            reservations.finish(message, decision);
        } finally {
            lock.unlock();
        }
    }

    private void backoff(Message raw) throws IOException {
        Object count = raw.getMessageProperties().getHeaders().get("x-delivery-count");
        long attempts = count instanceof Number n ? Math.max(0, n.longValue()) : 0;
        long delay = Math.min(5_000L, 250L * (1L << Math.min(attempts, 5L)));
        try {
            Thread.sleep(delay);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("消费线程被中断", e);
        }
    }

    private static final class InvalidOrderMessage extends RuntimeException {
        private InvalidOrderMessage(String message) {
            super(message);
        }
    }
}
```

**为什么这里还要使用 Redisson？** Lua 保护的是 Redis 预订阶段，Redisson 锁则覆盖同一个用户、同一张券的数据库落单和 Redis 终态更新，不同优惠券可以并行。数据库决策主键、行锁和订单唯一约束才是最终保护，不能仅依赖一个可能失效的分布式锁。`tryLock()` 失败后不 ACK，而是让消息有限重试。`lock.unlock()` 放在 `finally` 中。锁失效、释放失败等异常不自动确认消息，允许幂等重试。

**为什么不写无限循环 `basicNack(tag, false, true)`？** 失败消息可能立即重新投递，持续消耗 CPU 和数据库连接。此处用短暂退避和 Quorum Queue 的 `x-delivery-limit` 限制重试，再进入死信。使用 `basicReject(tag, true)` 明确表示处理失败。学习版保留有上限的短暂阻塞退避，不额外引入延迟重试队列。高吞吐生产系统可以单独引入 TTL/DLX 或延迟调度，但必须在可靠转发后 ACK 原消息，且跨重新发布维护重试预算，不能把重新发布当作无限重试。

**为什么需要手动 ACK？** 如果 MySQL 提交后、ACK 前宕机，同一订单会被重新投递。`createVoucherOrder()` 读取已提交的决策，返回相同结果，不会再次扣库。若 Redis 终态更新失败也不会 ACK，下一次只需要重新完成终态更新。对格式错误的消息直接拒绝入死信，对无法确认的数据库异常不补偿。

```mermaid
flowchart TD
    A[接收 JSON 消息] --> B{消息合法?}
    B -->|否| C[Reject false / 死信]
    B -->|是| D[获取 Redisson 锁并校验预订]
    D --> E[事务 Writer]
    E --> F{事务是否提交?}
    F -->|否 / 结果未知| G[退避并 Reject true]
    F -->|是| H[按已提交的决策更新 Redis]
    H -->|失败| G
    H -->|成功| I[ACK]
    G --> J{超过投递上限?}
    J -->|否| A
    J -->|是| C
```

### 6.03 新增 `src/main/java/com/hmdp/service/impl/ReservationRecoveryJob.java`

```java
package com.hmdp.service.impl;

import com.hmdp.mapper.SeckillOrderDecisionMapper;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class ReservationRecoveryJob {
    private final ReservationStore reservations;
    private final SeckillOrderDecisionMapper decisionMapper;
    private final MeterRegistry metrics;

    @Scheduled(fixedDelayString = "${hmdp.seckill.recovery-delay-ms:5000}")
    public void recoverExpired() {
        for (String value : reservations.due(ReservationStore.PENDING, 64)) {
            try {
                Long id = Long.parseLong(value);
                var r = reservations.find(id);
                if (r == null) throw new IllegalStateException("Pending 对应预订丢失");
                var d = decisionMapper.findDecision(id);
                if (d != null) {
                    // 数据库有终态时只修复 Redis，绝不再次落单。
                    reservations.finish(r.message(), d);
                    metrics.counter("hmdp.seckill.recovery", "result", "repaired").increment();
                    continue;
                }
                if (r.terminal()) throw new IllegalStateException("Redis 终态缺少数据库决策");
                // DB 未发现终态不代表原消息丢失。脚本再次检查身份、状态、时间和额度。
                long code = reservations.recover(r.message());
                if (code == 1) {
                    metrics.counter("hmdp.seckill.recovery", "result", "replayed").increment();
                    log.warn("超时预订已安排受控重放 id={}", id);
                } else if (code == -2) {
                    metrics.counter("hmdp.seckill.recovery", "result", "exhausted").increment();
                    log.error("超时预订已耗尽自动重放额度，需要人工处理 id={}", id);
                } else if (code < 0) {
                    throw new IllegalStateException("预订恢复状态异常 code=" + code);
                }
                // code 0 已被其他任务处理；code 2 仍在 Outbox，等待下次检查。
            } catch (RuntimeException e) {
                log.error("预订恢复失败 id={}", value, e);
                metrics.counter("hmdp.seckill.recovery", "result", "failed").increment();
                reservations.defer(ReservationStore.PENDING, value, 30);
            }
        }
    }
}
```

扫描首次预订 60 秒后开始。如果数据库不可用，记录异常并延后检查；不盲目重发。如果数据库已经有决策但 Redis 终态尚未同步，直接用该决策修复。若没有决策且 Outbox 不存在，最多安排 3 次重放，每次冷却 180 秒；即使原消息还在主队列，重复消费也必须幂等。超过额度仍保留 Pending，每 300 秒检查一次 DB，产生告警但不再自动重投。不能从超时或死信直接推断“订单失败”。

恢复任务和消费线程可能并发：`finish()` 是 Redis 状态 CAS；MySQL 已提交的决策不可变，所以不需要为纯终态同步额外持有 Redisson 锁。若归属冲突，保留记录等待对账。

### 6.04 新增 `src/main/java/com/hmdp/service/impl/SeckillMetrics.java`

```java
package com.hmdp.service.impl;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import java.time.Instant;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

@Component
@Slf4j
public class SeckillMetrics {
    private final StringRedisTemplate redis;
    private final AtomicLong outbox = new AtomicLong();
    private final AtomicLong pending = new AtomicLong();
    private final AtomicLong dueOutbox = new AtomicLong();
    private final AtomicLong duePending = new AtomicLong();
    private final AtomicLong outboxOverdue = new AtomicLong();
    private final AtomicLong pendingOverdue = new AtomicLong();
    private final AtomicLong sampleOk = new AtomicLong();

    public SeckillMetrics(StringRedisTemplate redis, MeterRegistry registry) {
        this.redis = redis;
        gauge(registry, "hmdp.seckill.outbox.size", outbox);
        gauge(registry, "hmdp.seckill.pending.size", pending);
        gauge(registry, "hmdp.seckill.outbox.due", dueOutbox);
        gauge(registry, "hmdp.seckill.pending.due", duePending);
        gauge(registry, "hmdp.seckill.outbox.overdue.seconds", outboxOverdue);
        gauge(registry, "hmdp.seckill.pending.overdue.seconds", pendingOverdue);
        gauge(registry, "hmdp.seckill.metrics.sample.ok", sampleOk);
    }
    private void gauge(MeterRegistry registry, String name, AtomicLong value) {
        Gauge.builder(name, value, AtomicLong::get).register(registry);
    }
    @Scheduled(fixedDelay = 5000)
    public void sample() {
        try {
            long now = Instant.now().getEpochSecond();
            var z = redis.opsForZSet();
            outbox.set(require(z.zCard(ReservationStore.OUTBOX)));
            pending.set(require(z.zCard(ReservationStore.PENDING)));
            dueOutbox.set(require(z.count(ReservationStore.OUTBOX, 0, now)));
            duePending.set(require(z.count(ReservationStore.PENDING, 0, now)));
            outboxOverdue.set(overdue(z.rangeWithScores(ReservationStore.OUTBOX, 0, 0), now));
            pendingOverdue.set(overdue(z.rangeWithScores(ReservationStore.PENDING, 0, 0), now));
            sampleOk.set(1);
        } catch (RuntimeException e) {
            // 采样失败的旧数值不可视为当前真值。
            sampleOk.set(0);
            log.warn("秒杀指标采样失败", e);
        }
    }
    private long require(Long value) {
        if (value == null) throw new IllegalStateException("指标采样未返回结果");
        return value;
    }
    private long overdue(Set<ZSetOperations.TypedTuple<String>> entries, long now) {
        if (entries == null) throw new IllegalStateException("指标采样未返回结果");
        if (entries.isEmpty()) return 0;
        Double score = entries.iterator().next().getScore();
        if (score == null) throw new IllegalStateException("ZSet score 缺失");
        return Math.max(0, now - score.longValue());
    }
}
```

本章提供可查看的真实指标，而非只有名词。启动后在本机访问：

```bash
curl -s http://127.0.0.1:8082/actuator/metrics
curl -s http://127.0.0.1:8082/actuator/metrics/hmdp.seckill.pending.size
curl -s 'http://127.0.0.1:8082/actuator/metrics/hmdp.seckill.publish.confirm?tag=result:failed'
```

| 指标 / 来源 | 含义与建议 |
| --- | --- |
| `outbox.size` / `pending.size` | 积压量；Pending 持续接近上限需限流/扩容 |
| `outbox.due` / `pending.due` | 到期仍待处理数量 |
| `*.overdue.seconds` | 最早计划处理时间已逾期多久，**不是**最老订单从创建至今的年龄 |
| `publish.confirm` | Confirm/Return/发送失败统计；tag=result:ok/failed |
| `consume` / `consume.duration` | ACK、非法、重试次数及处理耗时（含退避和拒绝，不含成功 ACK 发送耗时） |
| `recovery` | 修复、重放、超限、失败次数；exhausted 按检查次数计数，不是独立订单数 |
| `metrics.sample.ok` | 0 表示最近采样异常，不信任旧指标 |
| RabbitMQ 管理台 | Ready、Unacked、DLQ、Broker 磁盘/内存告警 |
| MySQL 决策/初始化表、Redis 对账 | 库存偏差、初始化失败、长期未完成订单；第 9 节人工核对 |

生产中接入 Prometheus 和报警系统，设置以活动实际规模为依据的阈值，监控 Redis 内存、AOF/磁盘、DB 连接池和慢 SQL。不要把订单 ID/用户 ID 设置成 Micrometer tag，避免高基数。应用层 Pending 上限能控制在途预订数，不等同于 Redis 总内存限制或 HTTP QPS 限流。

## 7. 对照课程中的手写锁（独立练习）

实际订单消费者使用 `Redisson RLock`。以下文件用于理解 `SET NX EX` 和 Lua 安全释放锁，不要把它们注入订单消费者替代 Redisson。

### 7.01 新增 `src/main/java/com/hmdp/utils/ILock.java`

```java
package com.hmdp.utils;

public interface ILock {
    boolean tryLock(Long timeoutSec);
    void unLock();
}
```

### 7.02 新增 `src/main/resources/unlock.lua`

```lua
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
```

### 7.03 新增 `src/main/java/com/hmdp/utils/SimpleRedisLock.java`

```java
package com.hmdp.utils;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

public class SimpleRedisLock implements ILock {
    private static final String KEY_PREFIX = "lock:";
    private static final String ID_PREFIX = UUID.randomUUID() + "-";
    private static final RedisScript<Long> UNLOCK_SCRIPT = RedisScript.of(
            new ClassPathResource("unlock.lua"), Long.class);

    private final String name;
    private final StringRedisTemplate redis;

    // 每次成功获取锁使用独立 token。此练习实现不支持重入。
    private final ThreadLocal<String> heldToken = new ThreadLocal<>();

    public SimpleRedisLock(String name, StringRedisTemplate redis) {
        this.name = name;
        this.redis = redis;
    }

    @Override
    public boolean tryLock(Long timeoutSec) {
        if (timeoutSec == null || timeoutSec <= 0) {
            throw new IllegalArgumentException("锁租期必须大于 0");
        }
        if (heldToken.get() != null) return false;
        String token = ID_PREFIX + Thread.currentThread().threadId() + "-" + UUID.randomUUID();
        Boolean acquired = redis.opsForValue().setIfAbsent(
                KEY_PREFIX + name, token, Duration.ofSeconds(timeoutSec));
        if (Boolean.TRUE.equals(acquired)) {
            heldToken.set(token);
            return true;
        }
        return false;
    }

    @Override
    public void unLock() {
        String token = heldToken.get();
        if (token == null) return;
        try {
            redis.execute(UNLOCK_SCRIPT, List.of(KEY_PREFIX + name), token);
        } finally {
            heldToken.remove();
        }
    }
}
```

锁租期结束后，其他线程可能重新获得锁。释放时必须在同一段 Lua 中比较 token 再删除，否则可能误删其他线程的锁。此实现没有可重入、自动续期或故障转移保证，只用于练习。

## 8. 写完怎么验证

### 8.01 启动前检查

1. 已完成第 1–6 步数据库、Redis、登录等功能，并按 1.03 新增/核对三张表与唯一约束。若曾运行旧版，先执行 9.03 的迁移检查；不要混用新旧代码处理同一活动。
2. 启动 RabbitMQ，确认管理台可访问。Redis 采用单实例、`noeviction`、足够内存、持久化；练习可靠性优先可启用 AOF `appendfsync always`，生产按吞吐与容许损失权衡。`everysec` 在突然掉电时可能丢失最近写入。持久化不等同于异地容灾。
3. App 与 Redis 时钟同步；MySQL 时区保持第 6 步配置。准备一个已登录的管理账号和多个普通测试账号。设置管理账号 ID 白名单（不能填写 token）。
4. 新增/替换文件后删除旧 `reject-order.lua` 和旧 Stream 消费者逻辑。配置 YAML 合并原节点，不重复定义 `spring`、`hmdp`。

```bash
# 替换成自己的测试账号 ID，例如实际 tb_user.id 为 101：
export HMDP_VOUCHER_ADMIN_IDS=101
mvn compile
mvn spring-boot:run
```

在管理台确认 `seckill.exchange`、`seckill.dead.exchange`、`seckill.order.queue`、`seckill.order.dlq` 正确创建，主队列为 quorum，绑定、死信策略和投递限制正确。也可执行：

```bash
docker compose -f compose.rabbitmq.yaml exec rabbitmq \
  rabbitmqctl list_queues name type messages_ready messages_unacknowledged arguments
```

用第 6 步创建券的请求体（管理账号 token）创建**新券**，库存为 3，时间窗口包含当前时刻。记录返回的券 ID。创建后先检查初始化任务和 Redis：

```sql
SELECT voucher_id, initial_stock, state, next_attempt_at
FROM tb_seckill_activity_init WHERE voucher_id = <券ID>;
```

```bash
base='http://127.0.0.1:8081'
voucher_id='替换为新券 ID'
redis_db="${SPRING_DATA_REDIS_DATABASE:-0}"
# 若 Redis 需要认证，设置 REDISCLI_AUTH；使用正确 host/port/数据库。
redis-cli -n "$redis_db" GET "seckill:ready:v1:$voucher_id"
redis-cli -n "$redis_db" GET "seckill:stock:$voucher_id"
redis-cli -n "$redis_db" HGETALL "seckill:window:v2:$voucher_id"
```

预期 DB 状态 ACTIVE、Redis READY、库存 3，窗口字段为 `begin`、`end`。若任务状态 PENDING/PREPARED 且持续不变，检查初始化日志。不要手工直接 SET 库存来“修复”异常。

### 8.02 正常秒杀、请求幂等与状态查询

```bash
token='替换为普通用户的有效 token'
request_key='test-order-001' # 实际前端为每次点击生成随机 UUID
curl -s -X POST -H "authorization: $token" \
  -H "Idempotency-Key: $request_key" "$base/voucher-order/seckill/$voucher_id"
```

示例响应（实际订单号不同，必须使用字符串）：

```json
{"success":true,"data":"4735000000000000001"}
```

模拟 HTTP 响应丢失，使用同一键重新提交：

```bash
curl -s -X POST -H "authorization: $token" \
  -H "Idempotency-Key: $request_key" "$base/voucher-order/seckill/$voucher_id"
# 即使不带 header，同一用户对同一张券的有效资格也会返回同一订单号。
curl -s -X POST -H "authorization: $token" "$base/voucher-order/seckill/$voucher_id"

order_id='替换为首次响应中的订单号'
curl -s -H "authorization: $token" "$base/voucher-order/status/$order_id"
redis-cli -n "$redis_db" GET "seckill:stock:$voucher_id"
redis-cli -n "$redis_db" HGETALL "seckill:buyers:$voucher_id"
redis-cli -n "$redis_db" HGETALL "seckill:reservation:$order_id"
redis-cli -n "$redis_db" ZSCORE seckill:outbox "$order_id"
redis-cli -n "$redis_db" ZSCORE seckill:pending "$order_id"
```

预期三个 POST 返回相同 ID，只消耗一张库存。异步处理完成后查询返回 CREATED，Redis 库存为 2，两个 ZSet 均无该 ID，买家 Hash 指向该订单。另一用户不能查询此订单。售罄或活动结束后，同一个有效买家/已有幂等键仍返回既有 ID，不接受新的预订。

```sql
SELECT id, user_id, voucher_id, status FROM tb_voucher_order WHERE id = <订单号>;
SELECT order_id, outcome, existing_order_id FROM tb_seckill_order_decision WHERE order_id = <订单号>;
SELECT stock FROM tb_seckill_voucher WHERE voucher_id = <券ID>;
```

预期订单存在、决策为 CREATED、MySQL 库存为 2。RabbitMQ 无其他任务时最终 Ready/Unacked 为 0。消息被 ACK 后通常移除，不再有 Stream 历史记录。

### 8.03 验证 RabbitMQ 不可用、Confirm 丢失与租约恢复

确保应用成功运行并声明队列，然后停止 Broker（不要删除数据卷）：

```bash
docker compose -f compose.rabbitmq.yaml stop rabbitmq
```

使用另一位有资格用户或新券提交预订。HTTP 仍返回订单号，Redis 状态为 RESERVED，Outbox/Pending 均存在，MySQL 无订单。Pending 到期后若 Outbox 还存在，不消耗业务重放额度。

```bash
docker compose -f compose.rabbitmq.yaml start rabbitmq
```

预期 Broker 恢复后自动投递、落单并清理两个索引。故障恢复时间取决于连接重建、租约、退避和积压；不保证固定时间。

额外故障注入：在 Publisher `claim()` 成功后、`send()` 前停止应用，再重启。预期租约到期后继续投递。也可在已发送且 Confirm 返回后、`settle()` 前停止应用，允许再次发送但不能重复扣库。在独立练习环境暂时取消主交换机与主队列的绑定，验证 Return 后 Outbox 未被错误删除，恢复绑定后可落单；注意应用重连可能自动重建拓扑。第 8.07 节自动测试模拟旧 token 迟到，验证不会删除新租约。

### 8.04 验证重复投递、数据库提交后宕机与状态修复

在 IDE 中设置断点，仅暂停相应线程（不要暂停整个 JVM 的心跳）：

- `orderWriter.createVoucherOrder(message)` 返回之后、`reservations.finish(...)` 之前。
- `reservations.finish(...)` 返回之后、`channel.basicAck(...)` 之前。

第一种情况下 MySQL 已提交但 Redis 仍 RESERVED。超过查询阈值后，调用状态查询，应读到数据库 CREATED 并修复 Redis；不调用查询时，Pending 恢复任务也能按数据库决策修复。第二种情况下状态已经是 CREATED；结束应用进程并重启，RabbitMQ 可能重投未确认消息。预期两个场景库存都只扣一次，订单与决策各一条。验证消费者与恢复任务并发执行终态 Lua 时不会重复处理。

还可在 RabbitMQ 管理台向主交换机重复发布原消息 JSON，routing key=`seckill.order`，属性 persistent，核对 MySQL 库存和订单行不变。JSON 里的 ID 用真实十进制整数填写，不通过 JS Number 计算/转换。只在练习环境操作。

### 8.05 验证明确拒单、数据库故障和活动初始化

**库存拒单：** 使用独立新券，保持 Redis 库存 1、MySQL 库存 0（测试前先停流量、确认无其他订单，故意制造不一致），时间窗口有效。预订成功后 MySQL 条件 UPDATE 影响 0 行，决策 DB_STOCK_UNAVAILABLE，最终 REJECTED；买家资格释放，Redis 不回补。同一 Idempotency-Key 重新请求仍返回原拒单 ID；不能假装是新订单。

**数据库故障：** 应用已正常运行后停止练习 MySQL（不删除数据）。已有 READY 的活动仍可预订，消费会有限重试，可能进入 DLQ。恢复 MySQL 后，未死信的继续消费；超时 Pending 在满足条件时安排最多 3 次自动重放，已有数据库决策的直接修复。耗尽自动恢复额度的订单仍 RESERVED 并产生告警，按第 9 节人工处理。旧死信不会因为自动重放成功而自动消失。

**初始化失败：** 在练习环境暂时停止 Redis，从已有有效登录态无法直接登录时，可在 IDE 暂停 `initializer.prepare()` 调用之前，先创建新券，确认 DB 活动与 PENDING 任务一起提交；随后恢复 Redis/线程，观察任务完成。分别模拟 `prepare()` 提交后与 `activate()` 将 READY 写入后、提交前的进程退出，重启后初始化可继续，且已 OPEN 的库存不会被重置。再对无在途订单的独立测试券删除 READY 标记：即使 DB 状态 ACTIVE，仍拒绝新的预订，任务不会自动补库存（修复必须经过人工对账）。

**非法消息与权限：** 投递 `{"id":0,"userId":1,"voucherId":1}` 进入 DLQ，不影响库存；未登录和非管理账号不能创建优惠券，普通账号仍能查看券列表、参加秒杀。

### 8.06 并发测试验收

提前为每个虚拟用户取得独立 token，JMeter、k6 或自写 HTTP 客户端均可。新券库存 100，1000 个不同用户并发请求；另做同一用户多次并发（相同与不同请求键）。记录 HTTP P50/P95/P99、成功预订数、最终落单数、每秒投递/消费量、Outbox/Pending 峰值和恢复耗时。不要把同一用户的重复成功响应数误认为订单数。

| 场景 | 预期验收条件（不是实测结果） |
| --- | --- |
| 1000 人抢 100 张，依赖健康且窗口有效 | 不超过 100 个不同有效预订，最终 100 个订单，MySQL 库存 0 |
| 同一用户同券并发 | 返回同一有效订单 ID；库存仅扣一次 |
| 售罄/结束后重试既有请求 | 返回原 ID；不创建新预订 |
| 同用户不同券并发 | 独立锁，可并行；无跨券错误互斥 |
| Broker 停止、Outbox 积压 | 已接受记录保留；Pending 达上限时拒绝新预订 |
| 租约超时、Confirm 迟到 | 旧 token 不清理新租约 |
| MySQL 提交前异常 | 库存、订单、决策一起回滚 |
| MySQL 提交后 Redis/ACK 前宕机 | 重投使用原决策，不重复扣减 |
| Redis 终态同步失败 | 未确认或进入 DLQ，状态查询/恢复任务依据 DB 终态修复 |
| 自动重放耗尽 | 保留 Pending、原预订和 DLQ；无盲目回补 |
| 归档后迟到消息 | 仅持久归档证据与身份一致时 ACK，不再扣库 |
| 活动初始化失败 | 不接受新预订；重试不重置已开放库存 |

确认决策与订单匹配，联合唯一索引未失效：

```sql
SELECT user_id, voucher_id, COUNT(*) AS n FROM tb_voucher_order
GROUP BY user_id, voucher_id HAVING COUNT(*) > 1;
SELECT d.order_id, d.outcome FROM tb_seckill_order_decision d
LEFT JOIN tb_voucher_order o ON o.id = d.order_id
WHERE (d.outcome = 'CREATED' AND (o.id IS NULL OR o.user_id <> d.user_id OR o.voucher_id <> d.voucher_id))
   OR (d.outcome IN ('DB_STOCK_UNAVAILABLE','DB_ALREADY_PURCHASED') AND o.id IS NOT NULL)
   OR d.outcome NOT IN ('CREATED','DB_STOCK_UNAVAILABLE','DB_ALREADY_PURCHASED');
```

健康且无拒单、无在途时 Redis/MySQL 库存相等。保守拒单或仍有在途预订时，不要求两者瞬时相等。

### 8.07 新增 `scripts/test-seckill-lua.sh`（可执行 Lua 回归测试）

此脚本使用真实 Redis 执行本章 Lua，仅使用随机测试前缀与明确列出的 Key，不删除业务数据。不需要先启动 Java/MySQL/RabbitMQ。必须在独立练习 Redis 上执行。支持 macOS/Linux 的 Bash 和 `redis-cli`。

```bash
#!/usr/bin/env bash
set -euo pipefail
resources="$(cd "$(dirname "$0")/../src/main/resources" && pwd)"
rc() { redis-cli --raw -h "${REDIS_HOST:-127.0.0.1}" -p "${REDIS_PORT:-6379}" -n "${REDIS_DB:-0}" "$@"; }
[ "$(rc PING)" = PONG ] || { echo 'Redis 不可用' >&2; exit 1; }
prefix="test:seckill:$(date +%s):$$:$RANDOM:"
stock="${prefix}stock"; buyers="${prefix}buyers"; window="${prefix}window"
ready="${prefix}ready"; outbox="${prefix}outbox"; pending="${prefix}pending"
# ID 大于 JS/Lua double 的精确整数范围，验证全程以字符串处理。
id1=5000000000000000001; id2=5000000000000000002; id3=5000000000000000003
r1="${prefix}r:$id1"; r2="${prefix}r:$id2"; r3="${prefix}r:$id3"
req1="${prefix}req:101"; req2="${prefix}req:102"
keys=("$stock" "$buyers" "$window" "$ready" "$outbox" "$pending" "$r1" "$r2" "$r3" "$req1" "$req2")
# 首先检查没有键冲突，再注册清理回调。
[ "$(rc EXISTS "${keys[@]}")" = 0 ] || { echo '测试前缀已存在，退出' >&2; exit 1; }
cleanup() { rc DEL "${keys[@]}" >/dev/null || true; }
trap cleanup EXIT
times=$(rc TIME)
now=${times%%$'\n'*}
begin=$((now - 60)); end=$((now + 600))
expect() {
    local wanted="$1"; shift
    local actual
    actual=$("$@")
    if [ "$actual" != "$wanted" ]; then
        printf 'FAIL: %s\nexpected=[%s]\nactual=[%s]\n' "$*" "$wanted" "$actual" >&2
        exit 1
    fi
}
init() { rc --eval "$resources/init-activity.lua" "$stock" "$window" "$ready" , "$1" "$begin" "$end"; }
activate() { rc --eval "$resources/activate-activity.lua" "$stock" "$window" "$ready" , "$begin" "$end"; }
reserve() {
    local id="$1" user="$2" request="$3" max="$4"
    rc --eval "$resources/seckill.lua" "$stock" "$buyers" "${prefix}r:$id" "$window" \
        "$outbox" "$pending" "$ready" "${prefix}req:$user" , 8 "$user" "$id" "$request" "$max"
}
claim() { rc --eval "$resources/claim-outbox.lua" "${prefix}r:$1" "$outbox" , "$1" "$2" 60; }
settle() { rc --eval "$resources/settle-outbox.lua" "${prefix}r:$1" "$outbox" , "$1" "$2" "$3" 5; }
recover() { rc --eval "$resources/recover-pending.lua" "$r1" "$pending" "$outbox" , "$id1" 101 8; }
finish() { rc --eval "$resources/finalize-order.lua" "${prefix}r:$1" "$buyers" "$outbox" "$pending" , "$1" "$2" 8 "$3" "$4"; }

# 1. 初始化只开放一次，售罄/结束后仍可找回原单。
expect 1 init 1
expect 2 init 1
expect 3 reserve "$id1" 101 click-a 100
expect 1 activate
expect "$(printf '0\n%s' "$id1")" reserve "$id1" 101 click-a 100
expect 0 rc GET "$stock"
expect "$(printf '2\n%s' "$id1")" reserve "$id2" 101 click-a 100
expect "$(printf '2\n%s' "$id1")" reserve "$id2" 101 '' 100
expect 1 reserve "$id3" 102 other 100
rc HSET "$window" end "$now" >/dev/null
expect "$(printf '2\n%s' "$id1")" reserve "$id2" 101 click-a 100
expect 5 reserve "$id3" 102 other 100
rc HSET "$window" end "$end" >/dev/null
expect 2 activate
expect -1 init 1
expect 0 rc GET "$stock"

# 2. 强制模拟租约到期、旧 Confirm 迟到。
expect 1 claim "$id1" token-a
expect 0 claim "$id1" token-b
rc ZADD "$outbox" 0 "$id1" >/dev/null
expect 1 claim "$id1" token-b
expect 0 settle "$id1" token-a 1
expect 1 rc ZCARD "$outbox"
expect 1 settle "$id1" token-b 1
expect 0 rc ZCARD "$outbox"
expect 1 rc ZCARD "$pending"

# 3. Pending 受控重放：有 Outbox 不消耗额度；超过额度不重投。
rc ZADD "$pending" 0 "$id1" >/dev/null
expect 1 recover
expect 1 rc HGET "$r1" recoveryAttempts
rc ZADD "$pending" 0 "$id1" >/dev/null
expect 2 recover
expect 1 rc HGET "$r1" recoveryAttempts
expect 1 claim "$id1" token-c
expect 1 settle "$id1" token-c 1
rc HSET "$r1" recoveryAttempts 3 >/dev/null
rc ZADD "$pending" 0 "$id1" >/dev/null
expect -2 recover
expect 0 rc ZCARD "$outbox"
expect 1 rc ZCARD "$pending"
expect 1 finish "$id1" 101 CREATED ''
expect 2 finish "$id1" 101 CREATED ''
expect 0 rc ZCARD "$pending"
expect 0 rc ZCARD "$outbox"
expect "$id1" rc HGET "$buyers" 101
expect CREATED rc HGET "$r1" status

# 4. 确认拒单不回补，不误删后来的预订，原请求键可追溯。
cleanup
expect 1 init 2
expect 1 activate
expect "$(printf '0\n%s' "$id1")" reserve "$id1" 101 click-a 1
# 库存尚有 1，但 Pending 上限为 1，应在预扣前拒绝。
expect 8 reserve "$id3" 102 other 1
expect 1 rc GET "$stock"
expect 1 finish "$id1" 101 DB_STOCK_UNAVAILABLE ''
expect 1 rc GET "$stock"
expect '' rc HGET "$buyers" 101
expect "$(printf '2\n%s' "$id1")" reserve "$id2" 101 click-a 100
expect "$(printf '0\n%s' "$id2")" reserve "$id2" 101 click-b 100
expect 2 finish "$id1" 101 DB_STOCK_UNAVAILABLE ''
expect "$id2" rc HGET "$buyers" 101
expect 1 finish "$id2" 101 DB_ALREADY_PURCHASED "$id3"
expect "$id3" rc HGET "$buyers" 101
expect 0 rc GET "$stock"

# 5. 缺少 READY 时不得自动重建库存；WRONGTYPE 在预扣前失败。
cleanup
expect 1 init 1
expect 1 activate
rc DEL "$ready" >/dev/null
expect 3 reserve "$id1" 101 click-a 100
expect 1 rc GET "$stock"
rc SET "$ready" READY >/dev/null
rc SET "$pending" wrong-type >/dev/null
actual=$(reserve "$id1" 101 click-a 100 2>&1 || true)
case "$actual" in *'invalid seckill key type'*) ;; *) echo "未检测到类型错误: $actual" >&2; exit 1;; esac
expect 1 rc GET "$stock"
expect 0 rc EXISTS "$r1"

echo 'PASS: 初始化、幂等、租约、恢复额度、拒单归属、积压保护与类型预检'
```

在项目根目录执行：

```bash
chmod +x scripts/test-seckill-lua.sh
REDIS_DB=0 bash scripts/test-seckill-lua.sh
```

这里验证了脚本级规则；它不替代 Spring AMQP 的真实 Confirm/Return、MySQL 事务和多线程集成测试。第 8.02–8.06 节仍须在本机执行并记录结果。生产交付应把这些场景进一步固化为 Testcontainers/JUnit 集成测试及 CI 故障测试。

## 9. 死信恢复、对账、归档与迁移

### 9.01 死信不是库存补偿指令

管理台检查 `seckill.order.dlq`，结合消息的 orderId/userId/voucherId、日志、决策表、订单表和 Redis 预订核对原因。

| 数据库证据 / Redis 状态 | 处理原则 |
| --- | --- |
| CREATED / Redis RESERVED | 用原决策修复 Redis；绝不重复扣库或回补 |
| 明确拒单 / Redis RESERVED | 按原拒单决策同步 Redis |
| 无决策、可信 RESERVED | 修复故障，有限恢复/重投 |
| 缺预订且已归档 | 核对持久归档证明与三个 ID，确认旧消息无需处理 |
| 缺预订但无归档证明、身份冲突、存储损坏 | 保留证据，人工对账，不直接创建订单或回补 |

自动任务最多安排 3 次业务重放，不会无限消耗 Broker 重试额度。耗尽后若确认故障已修复、该预订真实有效、未有矛盾决策，可在**独立练习环境**人工重放一次。先暂停所有应用实例（停止 HTTP、Publisher、Listener 和 RecoveryJob），查询 MySQL 和 Redis，人工核对以下变量，不能只凭 DLQ 内容当作可信预订。原子地补齐 Pending 并重新加入 Outbox（保持 recoveryAttempts，不清零自动额度）：

```bash
order_id='已核实的订单号'
user_id='已核实的用户 ID'
voucher_id='已核实的券 ID'
redis-cli -n "$redis_db" EVAL \
  'local r=redis.call("HMGET",KEYS[1],"id","userId","voucherId","status"); if r[1]~=ARGV[1] or r[2]~=ARGV[2] or r[3]~=ARGV[3] or r[4]~="RESERVED" then return 0 end; local now=tonumber(redis.call("TIME")[1]); redis.call("ZADD",KEYS[2],"NX",now,ARGV[1]); redis.call("ZADD",KEYS[3],"NX",now+180,ARGV[1]); return 1' \
  3 "seckill:reservation:$order_id" seckill:outbox seckill:pending \
  "$order_id" "$user_id" "$voucher_id"
```

重启应用，观察是否正确落单或同步既有终态。已有租约未过期的记录会等待到期，不覆盖它。旧死信仍保留，须逐条核对再确认/归档。生产工具应保留审计、逐条处理，并在可靠转发后 ACK 原死信，不能直接清空整条 DLQ。若 DB 已有决策但 Redis 预订缺失，先人工确认归档或恢复所需的 Redis 数据，再处理，不要仅凭 `CREATED` 就补造不可信的预订。

### 9.02 对账原则与停流量修复

正常情况下 Redis 可预订库存暂时低于 MySQL 库存：Redis 已预扣，在途预订尚未落库。存在拒单时还可能保守少放库存。对账必须区分这些状态，不能在线直接覆盖 Redis 库存。

```sql
SELECT outcome, COUNT(*) AS n FROM tb_seckill_order_decision
WHERE voucher_id = <券ID> GROUP BY outcome;
SELECT COUNT(*) AS created FROM tb_voucher_order WHERE voucher_id = <券ID>;
SELECT stock FROM tb_seckill_voucher WHERE voucher_id = <券ID>;
SELECT state, initial_stock FROM tb_seckill_activity_init WHERE voucher_id = <券ID>;
```

```bash
redis-cli -n "$redis_db" GET "seckill:stock:$voucher_id"
redis-cli -n "$redis_db" GET "seckill:ready:v1:$voucher_id"
redis-cli -n "$redis_db" HSCAN "seckill:buyers:$voucher_id" 0 COUNT 100
redis-cli -n "$redis_db" ZSCAN seckill:pending 0 COUNT 100
redis-cli -n "$redis_db" ZSCAN seckill:outbox 0 COUNT 100
```

SCAN/HSCAN/ZSCAN 按游标分页直至返回 0，ZSet 是全局索引，需逐条查 `seckill:reservation:{orderId}` 中的 voucherId 归属。遇到 Redis 数据丢失还要扫描预订 Hash 并与 RabbitMQ 未确认/死信及 MySQL 核对，不能只信索引（索引本身也可能丢失）。

当库存偏差、READY/买家映射缺失或 ID 计数器异常时，先停止新请求和相关消费/后台任务，核实每笔在途预订、决策、订单、拒单和活动窗口。仅在确认没有在途预订、所有订单终态已核实、买家映射已重建时，才能以 DB 剩余库存为基准修复该券的 Redis 库存与窗口。否则优先保持关闭。若 Redis 全量数据丢失且未完成预订只存在于 Redis，则不能保证恢复所有 HTTP 已接受的订单；须结合 AOF/备份、MQ、日志和业务处理，不能声称本设计在任意存储灾难下零丢单。

### 9.03 从旧 Redis Stream / 上一版 RabbitMQ 草案迁移

**只完成第 6 步的读者：** 替换本章文件、执行建表，使用改造后的创建券接口建立新券即可；旧券不会自动被标记 READY。已运行旧 07 的读者按以下步骤操作，必须有维护窗口。

1. 停止新秒杀请求，保留旧消费者直到旧 Stream 的未读和 Pending、拒单记录及 MySQL 全部核对；若旧版 RabbitMQ 已运行，核对 Outbox、主队列、未确认、DLQ 与预订 Hash。所有在途订单必须完成或人工恢复，不能直接删除队列/Stream。停止旧应用的全部实例，备份 DB 和 Redis。若仍有无法核实的旧在途订单，暂停迁移，先解决。
2. 创建/升级数据库表并核对唯一索引。原仓库实际 `RedisIdWorker` 有 `long timestamp = nowSecond = BEGIN_TIMESTAMP;` 错误，并使用 `incr:order:yyyy:MM:dd`，原教学版则使用 `icr:order:yyyyMMdd` 且本地时间转换为 UTC 存在偏差。新版使用新的 ID 区间和计数器，不改历史 ID。**首次切换**必须检查历史订单及决策未占用新版 ID 区间：

```sql
SELECT COUNT(*) AS conflicts FROM tb_voucher_order
WHERE id BETWEEN 4611686018427387904 AND 6917529027641081855;
SELECT COUNT(*) AS conflicts FROM tb_seckill_order_decision
WHERE order_id BETWEEN 4611686018427387904 AND 6917529027641081855;
```

两者均应为 0；还要核实已排空的旧预订与历史消息 ID 不占用此区间。若非 0，不直接启用新版 ID 生成器，须先规划新的不重叠 ID 范围。如果已经运行本版 v2，重启不执行上述“首次迁移为零”条件，保持计数器和当前 ID 区间；禁止清空当前 `icr:order:v2:*`。历史计数器与旧 Stream 留作审计。新旧版本不能同时接受同一券的请求。

3. 旧 Stream 使用 `seckill:order:{voucherId}` Set；新版使用 `seckill:buyers:{voucherId}` Hash。对仍需开放的旧券，在全部应用停止、无在途预订的条件下，从 DB 真实订单（包括业务上一人一券唯一约束所覆盖的历史订单）重建买家 Hash：每条 `HSET seckill:buyers:<券ID> <用户ID> <订单ID>`。不能将旧 Set 直接改为 Hash。若旧 RabbitMQ 草案已有终态 Hash，核对与 DB 决策一致；DB_ALREADY_PURCHASED 的 `existingOrderId` 缺失时，从对应决策补齐。不要把旧决策结果篡改为 CREATED。
4. 对上述已核实无在途的旧活动，查询 DB 剩余库存和 Unix 秒窗口（时区沿用第 6 步）：

```sql
SELECT voucher_id, stock, UNIX_TIMESTAMP(begin_time) AS begin_second,
       UNIX_TIMESTAMP(end_time) AS end_second
FROM tb_seckill_voucher WHERE voucher_id = <券ID>;
```

只在维护窗口内，按人工核实值恢复这个券的库存、窗口和 READY 标记（以下命令中的数值必须替换，不用于运行中的活动）：

```bash
stock='已核实的 DB 剩余库存'
begin_second='已核实的开始 Unix 秒'
end_second='已核实的结束 Unix 秒'
redis-cli -n "$redis_db" EVAL \
  'redis.call("SET",KEYS[1],ARGV[1]); redis.call("DEL",KEYS[2]); redis.call("HSET",KEYS[2],"begin",ARGV[2],"end",ARGV[3]); redis.call("SET",KEYS[3],"READY"); return 1' \
  3 "seckill:stock:$voucher_id" "seckill:window:v2:$voucher_id" "seckill:ready:v1:$voucher_id" \
  "$stock" "$begin_second" "$end_second"
```

在初始化任务表中登记旧券 ACTIVE（`initial_stock` 对迁移券记录的是切换时余额，而非原始发行量，仅用于审计）：

```sql
INSERT INTO tb_seckill_activity_init
    (voucher_id, initial_stock, begin_second, end_second, state)
SELECT voucher_id, stock, UNIX_TIMESTAMP(begin_time), UNIX_TIMESTAMP(end_time), 'ACTIVE'
FROM tb_seckill_voucher WHERE voucher_id = <券ID>;
```

若初始化任务已存在，不直接覆盖，先核对它与 Redis 和 DB 的状态。维护过程中断时保持应用停止，按检查结果继续；不得恢复半迁移状态的流量。没有必要继续开放的旧券不设置 READY。旧订单通过数据库状态查询兜底。

5. 启动新版应用，验证配置、管理端、主/死信队列、订单状态查询、初始化任务和两个索引，再逐步恢复流量。旧 Stream 和已核实的旧死信先保留，后续按归档策略清理。

### 9.04 Redis 数据生命周期与受控归档

Redis 中的预订、买家、幂等键、Outbox/Pending 是业务数据，不是可以随意淘汰的普通缓存。未完成预订不能设置短 TTL；READY 活动不能因 Redis 缺失自动重建。

| 数据 | 建议的清理条件 |
| --- | --- |
| 未完成预订 / Outbox / Pending | 只在明确终态或可靠确认对应阶段后清除，不按 TTL 释放 |
| 终态预订 Hash | 活动结束、无在途、DB 决策匹配、完成归档证明后删除（可按业务保留 7–30 天） |
| 买家、幂等请求 Hash | 同一活动全部终态核实且保留期结束后清理 |
| 活动库存、窗口、READY | 关闭活动、核实全部在途处理后清理，保留 DB ACTIVE 任务历史，防止自动重建 |
| 订单 ID 计数器 | 不删除当前 UTC 日期或可能因时钟回退再次使用的日期；制定最大时钟回退与备份恢复策略后再清理历史键 |
| MySQL 决策及归档证明 | 长期持久化；如需归档 DB，也必须保留幂等查询和迟到消息校验能力 |
| DLQ | 逐条核实、重放/确认、记录审计；绝不无条件 purge |

下面是学习版可执行的人工归档流程（不在活跃活动上自动定时删除）：

1. 活动已结束且已过业务保留期；停止所有应用实例，确保无请求、投递、消费和恢复并发。核实全部在途订单和死信，检查该券没有未终结预订。删除此券 READY 标记，保持不再开放。对每笔终态预订核对 `id/userId/voucherId/status/reason/existingOrderId` 与 MySQL 决策、订单，并确保两个 ZSet 都没有该 ID。
2. **先持久化归档证明再删 Redis**。仅在上述核对通过后执行下面的 SQL，替换真实参数；`<已有订单ID或NULL>` 对 CREATED / DB_STOCK_UNAVAILABLE 为 NULL，对 DB_ALREADY_PURCHASED 为真实历史订单 ID。核对受影响行和查询结果；若标记已存在也需核实身份与结果，不能盲目继续。

```sql
UPDATE tb_seckill_order_decision
SET redis_archived_at = NOW()
WHERE order_id = <订单号> AND user_id = <用户ID> AND voucher_id = <券ID>
  AND outcome = '<已核实的决策>'
  AND existing_order_id <=> <已有订单ID或NULL>
  AND outcome IN ('CREATED','DB_STOCK_UNAVAILABLE','DB_ALREADY_PURCHASED')
  AND redis_archived_at IS NULL;
SELECT order_id, user_id, voucher_id, outcome, existing_order_id, redis_archived_at
FROM tb_seckill_order_decision WHERE order_id = <订单号>;
```

```bash
# 仅删除已核实且 DB 归档证明成功持久化的具体预订。
redis-cli -n "$redis_db" DEL "seckill:reservation:$order_id"
```

若在持久化证明后、删除前宕机，保留的终态 Hash 仍可幂等处理；若删除成功后迟到旧消息，Listener 根据同一身份、终态及归档证明 ACK，不再扣库。普通 Redis 数据丢失而未写归档证明的情形仍进入核对，不会被误当作已归档。

3. 所有该券记录都核对归档完毕后，使用 SCAN 逐页列出 `seckill:requests:<券ID>:*`，核实并分批删除该券具体请求键；删除该券买家 Hash、窗口、库存及 READY（只删这一券）。**不要清空全局 Outbox/Pending，也不要使用 KEYS 或 FLUSHDB。** 保留 DB 初始化任务 ACTIVE 与决策记录。归档后按订单号查询仍可走数据库；已清理的 HTTP 请求键/买家映射不再承诺返回原 ID，客户端应持久保存订单号。
4. 记录操作者、券 ID、订单 ID、归档时间和核对结果；恢复其他活动流量。生产可将上述核对与归档证明写入受控后台任务和审计表，但自动归档必须先解决在途消息、删除与恢复并发、保留期和多实例协调，不在本学习版自动执行。


## 10. 本章总结

| 机制 | 解决的问题 |
| --- | --- |
| MySQL 初始化任务 + PREPARED/READY | 事务提交后开放新活动，不重复初始化已消耗库存 |
| Redis INCR + 位运算 + 独立 ID 范围 | 稳定订单 ID、旧生成器迁移 |
| Lua + 买家 Hash + 请求键 | 原子预订、业务一人一单、HTTP 重试幂等 |
| Outbox + 投递租约 + token CAS | 预订与 MQ 双写窗口、过期租约、迟到确认 |
| 批量发送 + 独立 Confirm/Return | 提升投递效率且可靠确认 |
| RabbitMQ Quorum Queue + Listener | 异步削峰、有限重试、死信 |
| Redisson 用户券锁 + MySQL 唯一约束 | 并发控制与数据库最终防重 |
| MySQL 事务 + 落单决策 | 库存、订单和最终结果原子提交，重复投递幂等 |
| Redis 终态 Lua + Consumer ACK | 状态同步、确定拒单资格补偿、不重复落单 |
| Pending + RecoveryJob + DB 权威查询 | 主动发现超时预订、有限重放、修复终态 |
| 积压上限、Actuator、受控归档 | 限制在途请求、观察故障、管理生命周期 |

牢记三个不同的时刻：**预订成功**（Redis 已占库存）、**Publisher Confirm**（RabbitMQ 可靠接收）、**数据库业务终态及 Consumer ACK**（已处理）。它们可以相隔很久。HTTP 返回订单号不代表购买成功，死信也不代表购买失败。系统采用至少一次尝试投递、幂等业务处理及有界自动恢复，不具备 Redis/RabbitMQ/MySQL 的全局原子事务或任意故障下 Exactly Once。

### 本版范围与进一步优化

- 保留原项目的单体 Spring Boot 结构，不引入 Seata、Kafka、微服务或 Redis Cluster。
- 消费退避仍采用有限的 `Thread.sleep` + Quorum delivery limit；独立延迟重试队列、严格端到端在途 Confirm 上限、发布连接隔离属于进一步吞吐优化。
- 活动运行中不提供修改窗口/补货/支付超时取消功能；这些必须另设持久业务决策与原子补偿规则。
- 归档采用维护窗口内受控操作；上线需要真正商家 RBAC、告警系统、自动对账/审计、集群持久化、备份与恢复演练。

### 参考文档与验证边界

- [仓库第 6 步：优惠券与活动库存](06-优惠券与活动库存.md)
- [原仓库第 7 步：秒杀预订与异步落单（Redis Stream）](https://github.com/juemimgcd/hmdp-practice/blob/main/steps/07-%E7%A7%92%E6%9D%80%E9%A2%84%E8%AE%A2%E4%B8%8E%E5%BC%82%E6%AD%A5%E8%90%BD%E5%8D%95.md)
- [Spring AMQP 3.2：Publisher Confirms 与 Returns](https://docs.spring.io/spring-amqp/reference/3.2/amqp/template.html)
- [Spring AMQP 3.2：CorrelationData API（getReturned）](https://docs.spring.io/spring-amqp/docs/3.2.0/api/org/springframework/amqp/rabbit/connection/CorrelationData.html)
- [RabbitMQ 4.2：Quorum Queues、delivery limit、at-least-once dead lettering](https://www.rabbitmq.com/docs/4.2/quorum-queues)
- [RabbitMQ 4.2：Consumer Acknowledgements and Publisher Confirms](https://www.rabbitmq.com/docs/4.2/confirms)
- [Spring Data Redis：Scripting](https://docs.spring.io/spring-data/redis/reference/redis/scripting.html)

本章基于仓库 Java 21、Spring Boot 3.5.16、MyBatis-Plus 3.5.18、第 6 步 Mapper/Service、配置及原 07 进行修改。文档给出完整新增/替换代码、Lua 回归脚本和集成验收步骤。本次已抽取全部 25 个 Java 源文件，通过 JDK 21 的语法解析；9 个 Lua 文件通过 Lua 语法解析，Bash 回归脚本通过 `bash -n`。这些检查不包含依赖解析、Java 类型检查或真实 Redis 脚本执行。未在该仓库实际执行 Maven 依赖编译、真实 Redis/MySQL/RabbitMQ 联调或并发压测，所有功能验收结果均为预期而非实测数据。请在本地练习库执行第 8 节后再合并上线。
