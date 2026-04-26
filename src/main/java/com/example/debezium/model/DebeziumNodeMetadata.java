package com.example.debezium.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * Debezium节点元数据
 * 用于在Redis中存储当前主节点的信息，方便监控和故障排查
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DebeziumNodeMetadata implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * 节点ID - 唯一标识一个Debezium实例
     * 通常使用 IP:PORT 或 UUID
     */
    private String nodeId;

    /**
     * 节点角色 - MASTER/STANDBY/STOPPED
     */
    private NodeRole role;

    /**
     * 主机地址
     */
    private String host;

    /**
     * 服务端口
     */
    private Integer port;

    /**
     * 成为/失去主节点的时间
     */
    private LocalDateTime roleChangedTime;

    /**
     * 最后心跳时间 - 用于判断节点是否存活
     */
    private LocalDateTime lastHeartbeatTime;

    /**
     * Debezium引擎状态 - running/stopped/error
     */
    private String engineStatus;

    /**
     * 最后处理的binlog位置
     */
    private String lastBinlogPosition;

    /**
     * 错误信息 - 如果有
     */
    private String errorMessage;

    /**
     * 应用启动时间
     */
    private LocalDateTime startTime;
}
