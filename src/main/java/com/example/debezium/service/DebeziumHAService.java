package com.example.debezium.service;

import com.example.debezium.lock.DistributedLockService;
import com.example.debezium.model.DebeziumNodeMetadata;
import com.example.debezium.model.NodeRole;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Debezium高可用服务
 *
 * <p>功能说明：
 * 1. 管理主备节点的状态切换
 * 2. 定期检查锁状态和心跳
 * 3. 提供节点状态查询接口
 *
 * <p>主备切换流程：
 * 1. 应用启动时尝试获取分布式锁
 * 2. 获取成功 -> 成为主节点 -> 启动Debezium引擎
 * 3. 获取失败 -> 成为备节点 -> 定期重试获取锁
 * 4. 主节点宕机 -> 锁自动过期释放
 * 5. 备节点获取到锁 -> 升级为主节点 -> 启动Debezium引擎
 */
@Slf4j
@Service
public class DebeziumHAService {

    private final DistributedLockService lockService;

    /**
     * 当前节点角色，使用AtomicReference保证线程安全
     */
    private final AtomicReference<NodeRole> currentRole = new AtomicReference<>(NodeRole.STOPPED);

    /**
     * 是否启用高可用模式
     */
    @Value("${debezium.ha.enabled:true}")
    private boolean haEnabled;

    /**
     * 健康检查间隔（毫秒）
     */
    @Value("${debezium.ha.health-check-interval:5000}")
    private long healthCheckInterval;

    public DebeziumHAService(DistributedLockService lockService) {
        this.lockService = lockService;
    }

    /**
     * 尝试成为主节点
     *
     * <p>启动时调用，非阻塞方式尝试获取锁
     *
     * @return true表示成功成为主节点
     */
    public boolean tryBecomeMaster() {
        if (!haEnabled) {
            // 未启用高可用，直接返回true，所有节点都是主节点
            log.info("高可用模式未启用，当前节点直接成为主节点");
            currentRole.set(NodeRole.MASTER);
            return true;
        }

        boolean acquired = lockService.tryAcquireLock();
        if (acquired) {
            currentRole.set(NodeRole.MASTER);
            log.info("当前节点成功升级为主节点");
        } else {
            currentRole.set(NodeRole.STANDBY);
            log.info("当前节点降级为备节点，等待获取锁");
        }
        return acquired;
    }

    /**
     * 备节点尝试获取锁升级为主节点
     *
     * <p>定期调度执行，检查是否可以升级
     *
     * @return true表示成功升级
     */
    public boolean tryPromoteToMaster() {
        if (!haEnabled) {
            return currentRole.get() == NodeRole.MASTER;
        }

        // 如果已经是主节点，检查锁是否仍然持有
        if (isMaster()) {
            if (lockService.isLockHeld()) {
                return true;
            } else {
                // 锁丢失，降级为备节点
                log.warn("主节点锁丢失，降级为备节点");
                currentRole.set(NodeRole.STANDBY);
                return false;
            }
        }

        // 备节点尝试获取锁
        boolean acquired = lockService.tryAcquireLock();
        if (acquired) {
            currentRole.set(NodeRole.MASTER);
            log.info("备节点成功升级为主节点");
        }
        return acquired;
    }

    /**
     * 放弃主节点角色
     *
     * <p>在优雅关闭时调用，主动释放锁让其他节点接管
     */
    public void resignMaster() {
        if (isMaster()) {
            lockService.releaseLock();
            currentRole.set(NodeRole.STOPPED);
            log.info("主节点已放弃角色，降级为停止状态");
        }
    }

    /**
     * 检查当前是否为主节点
     *
     * @return true表示当前是主节点
     */
    public boolean isMaster() {
        return currentRole.get() == NodeRole.MASTER;
    }

    /**
     * 检查当前是否为备节点
     *
     * @return true表示当前是备节点
     */
    public boolean isStandby() {
        return currentRole.get() == NodeRole.STANDBY;
    }

    /**
     * 获取当前节点角色
     *
     * @return 节点角色
     */
    public NodeRole getCurrentRole() {
        return currentRole.get();
    }

    /**
     * 获取当前节点角色名称
     *
     * @return 角色名称字符串
     */
    public String getCurrentRoleName() {
        return currentRole.get().name();
    }

    /**
     * 定期健康检查和心跳更新
     *
     * <p>每5秒执行一次：
     * 1. 主节点更新心跳时间
     * 2. 备节点检查是否可以升级
     */
    @Scheduled(fixedDelayString = "${debezium.ha.health-check-interval:5000}")
    public void healthCheck() {
        if (!haEnabled) {
            return;
        }

        if (isMaster()) {
            // 主节点更新心跳
            lockService.updateHeartbeat();
            log.debug("主节点心跳更新完成");
        }
    }

    /**
     * 获取主节点信息
     *
     * @return 主节点元数据，如果不存在返回null
     */
    public DebeziumNodeMetadata getMasterInfo() {
        return lockService.getMasterNodeInfo();
    }

    /**
     * 检查锁是否被任何节点持有
     *
     * @return true表示锁已被占用
     */
    public boolean isLockOccupied() {
        return lockService.isLocked();
    }
}
