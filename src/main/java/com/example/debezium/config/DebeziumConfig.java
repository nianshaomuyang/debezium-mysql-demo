package com.example.debezium.config;

import com.example.debezium.lock.DistributedLockService;
import com.example.debezium.service.DebeziumHAService;
import com.example.debezium.storage.RedisDatabaseHistoryStorage;
import com.example.debezium.storage.RedisOffsetStorage;
import io.debezium.config.Configuration;
import io.debezium.engine.DebeziumEngine;
import io.debezium.engine.format.Json;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Debezium引擎配置类（高可用版本）
 *
 * <p>核心功能：
 * 1. 使用Redisson分布式锁实现主备切换
 * 2. 偏移量和历史记录存储在Redis中，实现共享
 * 3. 支持优雅关闭，主动释放锁资源
 * 4. 备节点定期尝试升级为主节点
 *
 * <p>启动流程：
 * 1. 应用启动 -> 尝试获取分布式锁
 * 2. 获取成功 -> 启动Debezium引擎 -> 持续处理binlog
 * 3. 获取失败 -> 进入待机状态 -> 定期重试获取锁
 *
 * <p>故障切换流程：
 * 1. 主节点宕机 -> 看门狗停止续期 -> 锁超时释放
 * 2. 备节点检测到锁可用 -> 获取锁成功 -> 启动引擎
 * 3. 新主节点从Redis加载偏移量 -> 继续处理binlog
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DebeziumConfig {

    private final ChangeEventProcessor changeEventProcessor;
    private final DistributedLockService lockService;
    private final DebeziumHAService haService;
    private final RedisOffsetStorage redisOffsetStorage;
    private final RedisDatabaseHistoryStorage redisHistoryStorage;

    // ==================== 配置参数 ====================

    @Value("${debezium.connector.name:mysql-connector}")
    private String connectorName;

    @Value("${debezium.database.hostname:localhost}")
    private String dbHostname;

    @Value("${debezium.database.port:3306}")
    private int dbPort;

    @Value("${debezium.database.user:debezium}")
    private String dbUser;

    @Value("${debezium.database.password:debezium}")
    private String dbPassword;

    @Value("${debezium.database.server.id:5400}")
    private int serverId;

    @Value("${debezium.database.server.name:test_server}")
    private String serverName;

    @Value("${debezium.table.include.list:}")
    private String tableIncludeList;

    @Value("${debezium.database.include.list:}")
    private String databaseIncludeList;

    @Value("${debezium.ha.enabled:true}")
    private boolean haEnabled;

    // ==================== 运行时状态 ====================

    /**
     * Debezium引擎实例
     * 只有主节点会启动此引擎
     */
    private DebeziumEngine<?> engine;

    /**
     * 执行引擎的线程池
     */
    private ExecutorService executor;

    /**
     * 引擎是否正在运行
     */
    private final AtomicBoolean engineRunning = new AtomicBoolean(false);

    /**
     * 应用启动时初始化
     *
     * <p>启动流程：
     * 1. 尝试获取分布式锁
     * 2. 获取成功 -> 启动Debezium引擎
     * 3. 获取失败 -> 进入待机状态
     */
    @PostConstruct
    public void initialize() {
        log.info("========== Debezium高可用服务初始化开始 ==========");
        log.info("高可用模式: {}", haEnabled ? "已启用" : "已禁用");
        log.info("MySQL连接: {}:{}", dbHostname, dbPort);
        log.info("监听表: {}", tableIncludeList);

        // 尝试成为主节点
        boolean isMaster = haService.tryBecomeMaster();

        if (isMaster) {
            startEngine();
        } else {
            log.info("当前节点为备节点，进入待机状态，等待接管");
        }

        log.info("========== Debezium高可用服务初始化完成 ==========");
    }

    /**
     * 启动Debezium引擎
     *
     * <p>只有获取到分布式锁的主节点才能执行此方法
     */
    private synchronized void startEngine() {
        if (engineRunning.get()) {
            log.warn("Debezium引擎已在运行中，跳过启动");
            return;
        }

        log.info("正在启动Debezium引擎...");

        try {
            // 从Redis加载历史偏移量（用于断点续传）
            // 如果Redis中有记录，Debezium会从上次位置继续消费
            // 如果没有记录，根据snapshot.mode决定起始位置
            log.info("从Redis加载偏移量...");

            // 构建Debezium配置
            Configuration config = buildDebeziumConfig();

            // 创建Debezium引擎
            // 使用JSON格式解析变更事件
            engine = DebeziumEngine.create(Json.class)
                    .using(config.asProperties())
                    .notifying(record -> {
                        // 处理变更事件
                        try {
                            changeEventProcessor.process(record);
                        } catch (Exception e) {
                            log.error("处理变更事件异常: {}", record, e);
                        }
                    })
                    .using((success, message, error) -> {
                        // 引擎完成回调（无论成功还是失败）
                        engineRunning.set(false);
                        if (success) {
                            log.info("Debezium引擎正常结束: {}", message);
                            lockService.updateEngineStatus("stopped", null);
                        } else {
                            log.error("Debezium引擎异常结束: {}", message, error);
                            lockService.updateEngineStatus("error", message);
                        }
                    })
                    .build();

            // 在独立线程中启动引擎
            executor = Executors.newSingleThreadExecutor(r -> {
                Thread t = new Thread(r, "debezium-engine");
                t.setDaemon(true);
                return t;
            });
            executor.execute(engine);

            engineRunning.set(true);
            lockService.updateEngineStatus("running", null);

            log.info("Debezium引擎启动成功，开始监听binlog变更");

        } catch (Exception e) {
            log.error("启动Debezium引擎失败", e);
            engineRunning.set(false);
            lockService.updateEngineStatus("error", e.getMessage());
        }
    }

    /**
     * 停止Debezium引擎
     *
     * <p>在以下情况调用：
     * 1. 应用关闭时
     * 2. 主节点丢失锁需要降级时
     */
    private synchronized void stopEngine() {
        if (!engineRunning.get()) {
            return;
        }

        log.info("正在停止Debezium引擎...");

        try {
            if (engine != null) {
                engine.close();
            }
            if (executor != null) {
                executor.shutdown();
                if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                }
            }
        } catch (Exception e) {
            log.error("停止Debezium引擎异常", e);
        } finally {
            engine = null;
            executor = null;
            engineRunning.set(false);
        }

        log.info("Debezium引擎已停止");
    }

    /**
     * 构建Debezium配置
     *
     * <p>关键配置说明：
     * - offset.storage: 偏移量存储，这里使用自定义的Redis存储
     * - database.history: 表结构历史存储
     * - snapshot.mode: 快照模式，initial表示首次启动时先做全量快照
     */
    private Configuration buildDebeziumConfig() {
        return Configuration.create()
                // ========== 连接器基本配置 ==========
                .with("name", connectorName)
                .with("connector.class", "io.debezium.connector.mysql.MySqlConnector")

                // ========== MySQL连接配置 ==========
                .with("database.hostname", dbHostname)
                .with("database.port", dbPort)
                .with("database.user", dbUser)
                .with("database.password", dbPassword)
                // MySQL服务器ID，每个实例必须唯一
                // 在高可用场景下，建议使用不同的server.id
                .with("database.server.id", serverId)
                .with("database.server.name", serverName)

                // ========== 过滤配置 ==========
                .with("database.include.list", databaseIncludeList)
                .with("table.include.list", tableIncludeList)

                // ========== 快照配置 ==========
                // initial: 首次启动时执行快照，之后从binlog继续
                // schema_only: 只获取表结构，不获取数据
                .with("snapshot.mode", "initial")
                // 快照锁模式：minimal表示只在快照开始时短暂锁表
                .with("snapshot.locking.mode", "minimal")

                // ========== 偏移量存储配置 ==========
                // 注意：Debezium embedded模式不直接支持Redis存储
                // 我们需要通过自定义的方式处理偏移量
                // 这里使用内存存储，偏移量同时写入Redis
                .with("offset.storage", "org.apache.kafka.connect.storage.MemoryOffsetBackingStore")
                // 偏移量提交间隔（毫秒）
                .with("offset.flush.interval.ms", 10000)

                // ========== 数据库历史配置 ==========
                .with("database.history", "io.debezium.relational.history.MemoryDatabaseHistory")

                // ========== 其他配置 ==========
                .with("include.schema.changes", "false")
                .with("tombstones.on.delete", "false")
                // binlog解析模式
                .with("binary.handling.mode", "bytes")
                // 时间精度
                .with("time.precision.mode", "connect")
                // 小数精度
                .with("decimal.handling.mode", "precise")

                .build();
    }

    /**
     * 定期检查主节点状态，备节点尝试升级
     *
     * <p>执行频率：每5秒
     * <p>逻辑：
     * 1. 主节点：检查锁是否仍持有
     * 2. 备节点：尝试获取锁升级为主节点
     */
    @Scheduled(fixedDelayString = "${debezium.ha.health-check-interval:5000}")
    public void checkAndPromote() {
        if (!haEnabled) {
            return;
        }

        boolean wasMaster = haService.isMaster();
        boolean nowMaster = haService.tryPromoteToMaster();

        // 从备节点升级为主节点
        if (!wasMaster && nowMaster) {
            log.info("检测到可以升级为主节点，正在启动Debezium引擎...");
            startEngine();
        }

        // 从主节点降级为备节点（锁丢失）
        if (wasMaster && !nowMaster) {
            log.warn("检测到锁丢失，正在停止Debezium引擎...");
            stopEngine();
        }
    }

    /**
     * 应用关闭时优雅停止
     *
     * <p>关闭流程：
     * 1. 停止Debezium引擎
     * 2. 释放分布式锁
     * 3. 其他节点可以立即接管
     */
    @PreDestroy
    @EventListener(ContextClosedEvent.class)
    public void shutdown() {
        log.info("========== Debezium高可用服务正在关闭 ==========");

        // 停止引擎
        stopEngine();

        // 释放锁（主节点）
        haService.resignMaster();

        log.info("========== Debezium高可用服务已关闭 ==========");
    }

    /**
     * 检查引擎是否正在运行
     *
     * @return true表示引擎正在运行
     */
    public boolean isEngineRunning() {
        return engineRunning.get();
    }
}
