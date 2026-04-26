package com.example.debezium.storage;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.debezium.document.Document;
import io.debezium.document.DocumentReader;
import io.debezium.document.DocumentWriter;
import io.debezium.relational.history.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Redis数据库历史记录存储实现
 *
 * <p>功能说明：
 * 1. 存储数据库表结构变更历史（DDL语句），用于Debezium解析binlog时理解表结构
 * 2. 在高可用场景下，多个实例共享同一份历史记录，保证解析的一致性
 * 3. 当主备切换时，新主节点能够获取完整的表结构历史，正确解析binlog
 *
 * <p>存储结构：
 * - Key: debezium:history:{connectorName}
 * - Value: List类型，按时间顺序存储DDL记录
 * - 每条记录包含：数据库信息、DDL语句、binlog位置等
 *
 * <p>为什么需要数据库历史：
 * Debezium需要知道表的完整结构才能正确解析binlog中的行变更。
 * 例如：INSERT语句记录的是列值，没有列名，Debezium需要通过表结构映射列名。
 * 当表结构发生变化时（如新增列），Debezium需要知道变化的时间点，
 * 才能正确解析不同时间点的binlog数据。
 */
@Slf4j
@Component
public class RedisDatabaseHistoryStorage {

    private static final String HISTORY_KEY_TEMPLATE = "debezium:history:%s";

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public RedisDatabaseHistoryStorage(StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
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
        return String.format(HISTORY_KEY_TEMPLATE, connectorName);
    }

    /**
     * 追加一条历史记录
     *
     * <p>当Debezium检测到表结构变更时（如CREATE TABLE, ALTER TABLE等DDL），
     * 会调用此方法将变更记录追加到历史存储中
     *
     * @param connectorName 连接器名称
     * @param record        历史记录内容（JSON格式）
     */
    public void appendHistory(String connectorName, String record) {
        if (record == null || record.isEmpty()) {
            log.debug("历史记录为空，跳过追加");
            return;
        }

        String key = buildKey(connectorName);
        // 使用Redis List的RPUSH命令追加到列表末尾
        Long length = redisTemplate.opsForList().rightPush(key, record);

        log.debug("追加历史记录, key={}, record={}, 当前列表长度={}", key, record, length);
    }

    /**
     * 批量追加历史记录
     *
     * @param connectorName 连接器名称
     * @param records       历史记录列表
     */
    public void appendHistoryBatch(String connectorName, List<String> records) {
        if (records == null || records.isEmpty()) {
            return;
        }

        String key = buildKey(connectorName);
        Long length = redisTemplate.opsForList().rightPushAll(key, records);

        log.info("批量追加历史记录, key={}, count={}, 当前列表长度={}", key, records.size(), length);
    }

    /**
     * 获取所有历史记录
     *
     * <p>Debezium启动时会调用此方法获取完整的历史记录，
     * 以便了解表结构的演变过程
     *
     * @param connectorName 连接器名称
     * @return 历史记录列表，按时间顺序排列
     */
    public List<String> getAllHistory(String connectorName) {
        String key = buildKey(connectorName);
        List<String> history = redisTemplate.opsForList().range(key, 0, -1);

        if (history == null || history.isEmpty()) {
            log.info("Redis中没有找到历史记录, key={}", key);
            return Collections.emptyList();
        }

        log.info("从Redis加载历史记录, key={}, count={}", key, history.size());
        return history;
    }

    /**
     * 获取指定范围的历史记录
     *
     * @param connectorName 连接器名称
     * @param start         起始索引（0-based）
     * @param end           结束索引（-1表示到最后）
     * @return 历史记录列表
     */
    public List<String> getHistoryRange(String connectorName, long start, long end) {
        String key = buildKey(connectorName);
        return redisTemplate.opsForList().range(key, start, end);
    }

    /**
     * 获取最近N条历史记录
     *
     * @param connectorName 连接器名称
     * @param count         记录数量
     * @return 历史记录列表
     */
    public List<String> getRecentHistory(String connectorName, long count) {
        String key = buildKey(connectorName);
        Long totalLength = redisTemplate.opsForList().size(key);

        if (totalLength == null || totalLength == 0) {
            return Collections.emptyList();
        }

        // 计算起始位置
        long start = Math.max(0, totalLength - count);
        return redisTemplate.opsForList().range(key, start, -1);
    }

    /**
     * 获取历史记录总数
     *
     * @param connectorName 连接器名称
     * @return 记录数量
     */
    public Long getHistoryCount(String connectorName) {
        String key = buildKey(connectorName);
        return redisTemplate.opsForList().size(key);
    }

    /**
     * 清空历史记录
     *
     * <p>通常用于以下场景：
     * 1. 重新初始化连接器时
     * 2. 需要重新获取表结构快照时
     *
     * @param connectorName 连接器名称
     */
    public void clearHistory(String connectorName) {
        String key = buildKey(connectorName);
        Boolean deleted = redisTemplate.delete(key);
        log.info("清空历史记录, key={}, deleted={}", key, deleted);
    }

    /**
     * 检查历史记录是否存在
     *
     * @param connectorName 连接器名称
     * @return 如果存在返回true
     */
    public boolean existsHistory(String connectorName) {
        String key = buildKey(connectorName);
        Long size = redisTemplate.opsForList().size(key);
        return size != null && size > 0;
    }

    /**
     * 设置历史记录的过期时间
     *
     * @param connectorName 连接器名称
     * @param timeout       过期时间
     * @param unit          时间单位
     */
    public void setHistoryExpire(String connectorName, long timeout, TimeUnit unit) {
        String key = buildKey(connectorName);
        redisTemplate.expire(key, timeout, unit);
        log.debug("设置历史记录过期时间, key={}, timeout={} {}", key, timeout, unit);
    }
}
