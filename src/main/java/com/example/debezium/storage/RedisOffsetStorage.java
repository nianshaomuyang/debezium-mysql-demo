package com.example.debezium.storage;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.spi.OffsetCommitCallback;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Redis偏移量存储实现
 *
 * <p>功能说明：
 * 1. 将Debezium的消费偏移量存储到Redis中，替代默认的文件存储
 * 2. 支持多实例共享偏移量，实现高可用场景下的断点续传
 * 3. 偏移量数据以JSON格式存储，便于调试和监控
 *
 * <p>存储结构：
 * - Key: debezium:offset:{connectorName}
 * - Value: JSON格式的偏移量数据，包含binlog位置、GTID等信息
 *
 * <p>使用场景：
 * 当主节点宕机后，备节点接管时能够从Redis读取偏移量，继续消费binlog，
 * 避免数据丢失或重复消费
 */
@Slf4j
@Component
public class RedisOffsetStorage {

    private static final String OFFSET_KEY_TEMPLATE = "debezium:offset:%s";

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public RedisOffsetStorage(StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
    }

    /**
     * 构建Redis key
     *
     * @param connectorName 连接器名称
     * @return Redis key
     */
    private String buildKey(String connectorName) {
        return String.format(OFFSET_KEY_TEMPLATE, connectorName);
    }

    /**
     * 保存偏移量到Redis
     *
     * <p>Debezium在以下情况下会调用此方法提交偏移量：
     * 1. 定期提交（根据offset.flush.interval.ms配置）
     * 2. 处理完一批事件后
     * 3. 引擎正常关闭时
     *
     * @param connectorName 连接器名称
     * @param offsets       偏移量数据，key为分区标识，value为偏移量信息
     */
    public void saveOffset(String connectorName, Map<String, ?> offsets) {
        if (offsets == null || offsets.isEmpty()) {
            log.debug("偏移量为空，跳过保存");
            return;
        }

        String key = buildKey(connectorName);
        try {
            // 将偏移量转换为JSON字符串存储
            // 这样便于调试时查看偏移量内容，也便于跨语言解析
            Map<String, Object> serializableOffsets = new HashMap<>();
            offsets.forEach((k, v) -> {
                if (v instanceof byte[]) {
                    // 字节数组转换为Base64字符串
                    serializableOffsets.put(k, java.util.Base64.getEncoder().encodeToString((byte[]) v));
                } else if (v instanceof ByteBuffer) {
                    ByteBuffer buffer = (ByteBuffer) v;
                    byte[] bytes = new byte[buffer.remaining()];
                    buffer.get(bytes);
                    serializableOffsets.put(k, java.util.Base64.getEncoder().encodeToString(bytes));
                } else {
                    serializableOffsets.put(k, v);
                }
            });

            String jsonValue = objectMapper.writeValueAsString(serializableOffsets);
            redisTemplate.opsForValue().set(key, jsonValue);

            log.debug("偏移量已保存到Redis, key={}, value={}", key, jsonValue);
        } catch (JsonProcessingException e) {
            log.error("序列化偏移量失败, connectorName={}", connectorName, e);
            throw new RuntimeException("保存偏移量失败", e);
        }
    }

    /**
     * 从Redis读取偏移量
     *
     * <p>Debezium启动时会调用此方法获取上次消费的位置，
     * 如果Redis中没有存储的偏移量，则返回null，Debezium会根据配置决定从哪里开始消费
     * （如从头开始或从最新位置开始）
     *
     * @param connectorName 连接器名称
     * @return 偏移量数据，如果没有则返回null
     */
    @SuppressWarnings("unchecked")
    public Map<String, Object> loadOffset(String connectorName) {
        String key = buildKey(connectorName);
        String jsonValue = redisTemplate.opsForValue().get(key);

        if (jsonValue == null || jsonValue.isEmpty()) {
            log.info("Redis中没有找到偏移量记录, key={}", key);
            return null;
        }

        try {
            Map<String, Object> offsets = objectMapper.readValue(jsonValue, Map.class);
            // 将Base64编码的字符串转换回字节数组
            Map<String, Object> result = new HashMap<>();
            offsets.forEach((k, v) -> {
                if (v instanceof String && ((String) v).matches("^[A-Za-z0-9+/]+=*$")) {
                    try {
                        result.put(k, java.util.Base64.getDecoder().decode((String) v));
                    } catch (IllegalArgumentException e) {
                        // 如果不是有效的Base64，保持原值
                        result.put(k, v);
                    }
                } else {
                    result.put(k, v);
                }
            });

            log.info("从Redis加载偏移量成功, key={}, offset={}", key, result);
            return result;
        } catch (JsonProcessingException e) {
            log.error("反序列化偏移量失败, key={}, value={}", key, jsonValue, e);
            return null;
        }
    }

    /**
     * 删除偏移量记录
     *
     * <p>通常用于重置消费位置的场景，如：
     * 1. 需要重新消费所有数据时
     * 2. 出现不可恢复的错误需要从头开始时
     *
     * @param connectorName 连接器名称
     */
    public void deleteOffset(String connectorName) {
        String key = buildKey(connectorName);
        Boolean deleted = redisTemplate.delete(key);
        log.info("删除偏移量记录, key={}, deleted={}", key, deleted);
    }

    /**
     * 检查偏移量是否存在
     *
     * @param connectorName 连接器名称
     * @return 如果存在返回true
     */
    public boolean existsOffset(String connectorName) {
        String key = buildKey(connectorName);
        return Boolean.TRUE.equals(redisTemplate.hasKey(key));
    }

    /**
     * 获取偏移量的TTL（剩余过期时间）
     *
     * @param connectorName 连接器名称
     * @return 剩余过期时间（秒），-1表示永不过期，-2表示key不存在
     */
    public Long getOffsetTtl(String connectorName) {
        String key = buildKey(connectorName);
        return redisTemplate.getExpire(key, TimeUnit.SECONDS);
    }

    /**
     * 设置偏移量的过期时间
     *
     * <p>可以用于定期清理长时间未更新的偏移量
     *
     * @param connectorName 连接器名称
     * @param timeout       过期时间
     * @param unit          时间单位
     */
    public void setOffsetExpire(String connectorName, long timeout, TimeUnit unit) {
        String key = buildKey(connectorName);
        redisTemplate.expire(key, timeout, unit);
        log.debug("设置偏移量过期时间, key={}, timeout={} {}", key, timeout, unit);
    }
}
