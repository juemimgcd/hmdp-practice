package com.hmdp.service.impl;

import com.hmdp.dto.UserDTO;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.exception.BusinessException;
import com.hmdp.mapper.SeckillVoucherMapper;
import com.hmdp.service.VoucherOrderService;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.core.io.ClassPathResource;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.redis.connection.stream.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Service;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;

import static com.hmdp.utils.RedisConstants.SECKILL_WINDOW_KEY;

@Service
@Slf4j
@RequiredArgsConstructor
public class VoucherOrderServiceImpl implements VoucherOrderService {
    private final SeckillVoucherMapper seckillVoucherMapper;
    private final RedisIdWorker redisIdWorker;
    private final RedissonClient redissonClient;
    private final StringRedisTemplate stringRedisTemplate;
    private final VoucherOrderWriter orderWriter;
    private static final RedisScript<Long> SECKILL_SCRIPT =
            RedisScript.of(new ClassPathResource("seckill.lua"), Long.class);
    private static final RedisScript<Long> REJECT_ORDER_SCRIPT = RedisScript.of(new ClassPathResource("reject-order.lua"), Long.class);
    private final ExecutorService orderExecutor = Executors.newSingleThreadExecutor();

    private static final String ORDER_STREAM = "stream.orders";
    private static final String GROUP = "g1";
    private static final Consumer CONSUMER = Consumer.from(GROUP, "c1");

    @PostConstruct
    private void init() {
        orderExecutor.submit(this::consumeOrders);
    }

    private void consumeOrders() {
        String pendingCursor = "0";
        while (!orderExecutor.isShutdown()) {
            try {
                // Alternate a bounded pending batch with new orders. Advance past retryable failures.
                var pending = stringRedisTemplate.opsForStream().read(CONSUMER, StreamReadOptions.empty().count(16),
                        StreamOffset.create(ORDER_STREAM, ReadOffset.from(pendingCursor)));
                if (pending != null && !pending.isEmpty()) {
                    for (var record : pending) {
                        processRecord(record);
                        pendingCursor = record.getId().getValue();
                    }
                } else {
                    pendingCursor = "0";
                }
                var fresh = stringRedisTemplate.opsForStream().read(CONSUMER,
                        StreamReadOptions.empty().count(16).block(Duration.ofSeconds(1)),
                        StreamOffset.create(ORDER_STREAM, ReadOffset.lastConsumed()));
                if (fresh != null) {
                    fresh.forEach(this::processRecord);
                }
            } catch (RuntimeException e) {
                if (orderExecutor.isShutdown()) return;
                log.error("读取订单队列失败", e);
                try {
                    TimeUnit.SECONDS.sleep(1);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    @EventListener(ContextClosedEvent.class)
    public void stopConsumer() {
        orderExecutor.close();
    }

    private void processRecord(MapRecord<String, Object, Object> record) {
        try {
            consumeOrder(record);
        } catch (RuntimeException e) {
            log.error("订单消息暂未确认，稍后重试 sourceId={}", record.getId(), e);
        }
    }

    private void consumeOrder(MapRecord<String, Object, Object> record) {
        VoucherOrder order;
        try {
            var fields = record.getValue();
            order = VoucherOrder.builder()
                    .id(Long.parseLong((String) fields.get("id")))
                    .userId(Long.parseLong((String) fields.get("userId")))
                    .voucherId(Long.parseLong((String) fields.get("voucherId")))
                    .build();
        } catch (NumberFormatException e) {
            log.warn("订单消息缺少有效 ID，sourceId={}", record.getId(), e);
            reject(record, "INVALID_ORDER", null);
            return;
        }
        if (order.getId() <= 0 || order.getUserId() <= 0 || order.getVoucherId() <= 0) {
            reject(record, "INVALID_ORDER", null);
            return;
        }

        RLock lock = redissonClient.getLock("lock:order:" + order.getUserId());
        if (!lock.tryLock()) return;
        try {
            boolean saved;
            try {
                saved = orderWriter.createVoucherOrder(order);
            } catch (DataAccessException e) {
                // MySQL reports ER_CHECK_CONSTRAINT_VIOLATED with the generic SQLSTATE HY000.
                boolean checkViolation = e.getMostSpecificCause() instanceof SQLException sql && sql.getErrorCode() == 3819;
                if (!(e instanceof DataIntegrityViolationException) && !checkViolation) {
                    throw e;
                }
                log.error("数据库约束拒绝订单 id={}", order.getId(), e);
                reject(record, "DB_CONSTRAINT", order);
                return;
            }
            if (saved) {
                stringRedisTemplate.opsForStream().acknowledge(ORDER_STREAM, GROUP, record.getId());
            } else {
                reject(record, "DB_STOCK_UNAVAILABLE", order);
            }
        } finally {
            lock.unlock();
        }
    }

    private void reject(MapRecord<String, Object, Object> record, String reason, VoucherOrder order) {
        String buyers = order == null ? "" : "seckill:order:" + order.getVoucherId();
        String stock = order == null ? "" : "seckill:stock:" + order.getVoucherId();
        stringRedisTemplate.execute(REJECT_ORDER_SCRIPT, List.of(ORDER_STREAM, ORDER_STREAM + ".rejected", buyers, stock),
                GROUP, record.getId().getValue(), reason, order == null ? "" : order.getUserId().toString());
    }

    @Override
    public Long seckillVoucher(Long voucherId) {
        //获取用户
        UserDTO user = UserHolder.getUser();
        //获取订单id
        Long orderId = redisIdWorker.nextId("order");
        List<String> keys = List.of("seckill:stock:" + voucherId, "seckill:order:" + voucherId,
                "stream.orders", SECKILL_WINDOW_KEY + voucherId);
        long result = reserve(keys, voucherId, user.getId(), orderId);
        if (result == 3) {
            var window = seckillVoucherMapper.findWindow(voucherId);
            if (window == null) {
                throw new BusinessException("秒杀券不存在");
            }
            stringRedisTemplate.opsForHash().putAll(keys.get(3), Map.of(
                    "begin", Long.toString(window.beginSecond()),
                    "end", Long.toString(window.endSecond())));
            result = reserve(keys, voucherId, user.getId(), orderId);
        }
        return switch (Math.toIntExact(result)) {
            case 0 -> orderId;
            case 1 -> throw new BusinessException("库存不足");
            case 2 -> throw new BusinessException("禁止重复下单");
            case 4 -> throw new BusinessException("秒杀尚未开始");
            case 5 -> throw new BusinessException("秒杀已结束");
            default -> throw new IllegalStateException("未知秒杀结果 " + result);
        };
    }

    private long reserve(List<String> keys, Long voucherId, Long userId, Long orderId) {
        return stringRedisTemplate.execute(SECKILL_SCRIPT, keys,
                voucherId.toString(), userId.toString(), orderId.toString());
    }
}