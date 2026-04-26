package com.example.debezium.controller;

import com.example.debezium.config.DebeziumConfig;
import com.example.debezium.lock.DistributedLockService;
import com.example.debezium.model.DebeziumNodeMetadata;
import com.example.debezium.service.DebeziumHAService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

/**
 * 健康检查和状态监控接口
 *
 * <p>提供以下功能：
 * 1. 应用健康检查
 * 2. 主备状态查询
 * 3. 当前主节点信息
 * 4. 锁状态查询
 */
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class HealthController {

    private final DebeziumHAService haService;
    private final DebeziumConfig debeziumConfig;
    private final DistributedLockService lockService;

    /**
     * 健康检查接口
     *
     * @return 健康状态
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        Map<String, Object> status = new HashMap<>();
        status.put("status", "UP");
        status.put("service", "debezium-mysql-demo");
        status.put("role", haService.getCurrentRoleName());
        status.put("engineRunning", debeziumConfig.isEngineRunning());
        return ResponseEntity.ok(status);
    }

    /**
     * 获取当前节点状态
     *
     * @return 当前节点详细信息
     */
    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> getStatus() {
        Map<String, Object> status = new HashMap<>();
        status.put("role", haService.getCurrentRoleName());
        status.put("isMaster", haService.isMaster());
        status.put("isStandby", haService.isStandby());
        status.put("engineRunning", debeziumConfig.isEngineRunning());
        status.put("lockHeld", lockService.isLockHeld());
        status.put("lockOccupied", lockService.isLocked());
        return ResponseEntity.ok(status);
    }

    /**
     * 获取当前主节点信息
     *
     * @return 主节点元数据
     */
    @GetMapping("/master")
    public ResponseEntity<Map<String, Object>> getMasterInfo() {
        Map<String, Object> result = new HashMap<>();
        DebeziumNodeMetadata masterInfo = haService.getMasterInfo();

        if (masterInfo != null) {
            result.put("found", true);
            result.put("nodeId", masterInfo.getNodeId());
            result.put("role", masterInfo.getRole().name());
            result.put("host", masterInfo.getHost());
            result.put("port", masterInfo.getPort());
            result.put("engineStatus", masterInfo.getEngineStatus());
            result.put("lastHeartbeatTime", masterInfo.getLastHeartbeatTime());
            result.put("roleChangedTime", masterInfo.getRoleChangedTime());
            result.put("errorMessage", masterInfo.getErrorMessage());
        } else {
            result.put("found", false);
            result.put("message", "没有找到主节点信息");
        }

        return ResponseEntity.ok(result);
    }

    /**
     * 强制尝试成为主节点（管理接口）
     *
     * <p>注意：此接口仅用于测试或紧急情况
     *
     * @return 操作结果
     */
    @GetMapping("/promote")
    public ResponseEntity<Map<String, Object>> promoteToMaster() {
        Map<String, Object> result = new HashMap<>();

        if (haService.isMaster()) {
            result.put("success", false);
            result.put("message", "当前已经是主节点");
        } else {
            boolean success = haService.tryPromoteToMaster();
            result.put("success", success);
            result.put("message", success ? "成功升级为主节点" : "升级失败，请检查锁状态");
        }

        return ResponseEntity.ok(result);
    }
}
