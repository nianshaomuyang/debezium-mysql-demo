package com.example.debezium.lock;

import com.example.debezium.model.DebeziumNodeMetadata;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.concurrent.TimeUnit;

/**
 * Debezium分布式锁服务
 *
 * <p>功能说明：
 * 1. 使用Redisson分布式锁实现主备切换
 * 2. 利用Redisson的看门狗(Watchdog)机制自动续期，防止主节点因GC或网络抖动导致锁过期
 * 3. 支持优雅关闭，释放锁资源
 *
 * <p>看门狗机制原理：
 * - Redisson的分布式锁默认持有时间为30秒(lockWatchdogTimeout)
 * - 如果不显式指定leaseTime，Redisson会启动一个定时任务，每10秒(30/3)自动续期
 * - 只有当持有锁的进程真正宕机或网络完全中断时，锁才会因超时而释放
 * - 这避免了因程序暂停(如Full GC)导致的误释放
 *
 * <p>高可用流程：
 * 1. 多个Debezium实例启动，同时尝试获取分布式锁
 * 2. 成功获取锁的实例成为主节点，启动Debezium引擎
 * 3. 未获取锁的实例成为备节点，定期尝试获取锁
 * 4. 主节点通过看门狗持续续期
 * 5. 主节点宕机后，锁自动过期释放
 * 6. 备节点获取锁后升级为主节点，继续处理binlog
 */
@Slf4j
@Service
public class DistributedLockService {

    /**
     * 分布式锁的Redis key
     */
    private static final String LOCK_KEY = "debezium:lock:master";

    /**
     * 节点元数据的Redis key
     */
    private static final String METADATA_KEY = "debezium:metadata:master";

    private final RedissonClient redissonClient;
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    /**
     * 当前节点ID，通常使用 IP:PORT 格式
     */
    @Value("${spring.application.name:debezium-mysql-demo}")
    private String applicationName;

    @Value("${server.port:8080}")
    private String serverPort;

    /**
     * 当前持有的锁实例
     */
    private RLock currentLock;

    public DistributedLockService(RedissonClient redissonClient,
                                  StringRedisTemplate redisTemplate,
                                  ObjectMapper objectMapper) {
        this.redissonClient = redissonClient;
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
    }

    /**
     * 尝试获取分布式锁（非阻塞）
     *
     * <p>使用Redisson的tryLock方法：
     * - waitTime=0：不等待，立即返回结果
     * - 不设置leaseTime：启用看门狗机制，自动续期
     *
     * @return true表示获取锁成功，当前实例成为主节点
     */
    public boolean tryAcquireLock() {
        try {
            RLock lock = redissonClient.getLock(LOCK_KEY);

            // waitTime=0 表示不等待，立即返回
            // 不设置leaseTime，使用看门狗机制自动续期
            boolean acquired = lock.tryLock(0, TimeUnit.SECONDS);

            if (acquired) {
                this.currentLock = lock;
                log.info("成功获取分布式锁，当前节点成为主节点，lockKey={}", LOCK_KEY);

                // 更新节点元数据
                updateNodeMetadata(true);
            } else {
                log.debug("获取分布式锁失败，当前节点为备节点");
            }

            return acquired;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("获取分布式锁被中断", e);
            return false;
        }
    }

    /**
     * 尝试获取分布式锁（阻塞等待）
     *
     * <p>适用于备节点等待成为主节点的场景
     *
     * @param waitTime 等待时间
     * @param unit     时间单位
     * @return true表示获取锁成功
     */
    public boolean tryAcquireLock(long waitTime, TimeUnit unit) {
        try {
            RLock lock = redissonClient.getLock(LOCK_KEY);

            // waitTime>0 表示等待指定时间
            boolean acquired = lock.tryLock(waitTime, TimeUnit.SECONDS);

            if (acquired) {
                this.currentLock = lock;
                log.info("成功获取分布式锁（等待后），当前节点成为主节点，lockKey={}", LOCK_KEY);
                updateNodeMetadata(true);
            } else {
                log.debug("等待{}秒后仍未获取到锁", unit.toSeconds(waitTime));
            }

            return acquired;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.error("获取分布式锁被中断", e);
            return false;
        }
    }

    /**
     * 释放分布式锁
     *
     * <p>注意事项：
     * 1. 只有持有锁的线程才能释放锁（Redisson保证）
     * 2. 释放锁后会停止看门狗续期
     * 3. 应在应用关闭时主动调用，避免等待锁超时
     */
    public void releaseLock() {
        if (currentLock != null && currentLock.isHeldByCurrentThread()) {
            try {
                // 更新节点状态为备节点
                updateNodeMetadata(false);

                currentLock.unlock();
                log.info("已释放分布式锁，当前节点降级为备节点");
            } catch (Exception e) {
                log.error("释放分布式锁异常", e);
            } finally {
                currentLock = null;
            }
        }
    }

    /**
     * 检查当前是否持有锁
     *
     * @return true表示当前是主节点
     */
    public boolean isLockHeld() {
        return currentLock != null && currentLock.isHeldByCurrentThread();
    }

    /**
     * 检查锁是否被任何节点持有
     *
     * @return true表示锁被占用
     */
    public boolean isLocked() {
        RLock lock = redissonClient.getLock(LOCK_KEY);
        return lock.isLocked();
    }

    /**
     * 获取当前持有锁的线程ID
     *
     * @return 线程ID，如果锁未被持有则返回null
     */
    public long getLockHolderThreadId() {
        if (currentLock != null) {
            return currentLock.getThreadId();
        }
        return -1;
    }

    /**
     * 获取锁的剩余持有时间
     *
     * @param unit 时间单位
     * @return 剩余时间，-1表示锁未被持有，-2表示锁存在但没有剩余时间
     */
    public long getLockRemainingTime(TimeUnit unit) {
        RLock lock = redissonClient.getLock(LOCK_KEY);
        return lock.remainTimeToLive();
    }

    /**
     * 更新节点元数据
     *
     * <p>将当前节点的状态信息存储到Redis，便于监控和故障排查
     *
     * @param isMaster 是否为主节点
     */
    private void updateNodeMetadata(boolean isMaster) {
        try {
            DebeziumNodeMetadata metadata = DebeziumNodeMetadata.builder()
                    .nodeId(getNodeId())
                    .role(isMaster ? com.example.debezium.model.NodeRole.MASTER
                            : com.example.debezium.model.NodeRole.STANDBY)
                    .host(getHostAddress())
                    .port(Integer.parseInt(serverPort))
                    .roleChangedTime(LocalDateTime.now())
                    .lastHeartbeatTime(LocalDateTime.now())
                    .engineStatus(isMaster ? "running" : "stopped")
                    .startTime(LocalDateTime.now())
                    .build();

            String jsonValue = objectMapper.writeValueAsString(metadata);
            redisTemplate.opsForValue().set(METADATA_KEY, jsonValue);

            log.debug("更新节点元数据: {}", jsonValue);
        } catch (JsonProcessingException e) {
            log.error("序列化节点元数据失败", e);
        }
    }

    /**
     * 更新心跳时间
     *
     * <p>定期调用此方法更新心跳，用于监控判断节点是否存活
     */
    public void updateHeartbeat() {
        if (!isLockHeld()) {
            return;
        }

        try {
            String existingJson = redisTemplate.opsForValue().get(METADATA_KEY);
            if (existingJson != null) {
                DebeziumNodeMetadata metadata = objectMapper.readValue(existingJson, DebeziumNodeMetadata.class);
                metadata.setLastHeartbeatTime(LocalDateTime.now());

                String updatedJson = objectMapper.writeValueAsString(metadata);
                redisTemplate.opsForValue().set(METADATA_KEY, updatedJson);
            }
        } catch (Exception e) {
            log.error("更新心跳失败", e);
        }
    }

    /**
     * 更新引擎状态
     *
     * @param status 状态值
     * @param error  错误信息（可选）
     */
    public void updateEngineStatus(String status, String error) {
        if (!isLockHeld()) {
            return;
        }

        try {
            String existingJson = redisTemplate.opsForValue().get(METADATA_KEY);
            if (existingJson != null) {
                DebeziumNodeMetadata metadata = objectMapper.readValue(existingJson, DebeziumNodeMetadata.class);
                metadata.setEngineStatus(status);
                metadata.setErrorMessage(error);
                metadata.setLastHeartbeatTime(LocalDateTime.now());

                String updatedJson = objectMapper.writeValueAsString(metadata);
                redisTemplate.opsForValue().set(METADATA_KEY, updatedJson);
            }
        } catch (Exception e) {
            log.error("更新引擎状态失败", e);
        }
    }

    /**
     * 获取节点ID
     *
     * @return 节点标识，格式为 applicationName:port
     */
    private String getNodeId() {
        return applicationName + ":" + serverPort;
    }

    /**
     * 获取主机地址
     *
     * @return IP地址
     */
    private String getHostAddress() {
        try {
            return java.net.InetAddress.getLocalHost().getHostAddress();
        } catch (Exception e) {
            return "unknown";
        }
    }

    /**
     * 获取当前主节点信息
     *
     * @return 主节点元数据，如果不存在返回null
     */
    public DebeziumNodeMetadata getMasterNodeInfo() {
        try {
            String jsonValue = redisTemplate.opsForValue().get(METADATA_KEY);
            if (jsonValue != null) {
                return objectMapper.readValue(jsonValue, DebeziumNodeMetadata.class);
            }
        } catch (Exception e) {
            log.error("获取主节点信息失败", e);
        }
        return null;
    }
}
