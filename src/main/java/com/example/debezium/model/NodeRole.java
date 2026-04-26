package com.example.debezium.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * Debezium节点角色枚举
 * 用于标识当前实例在高可用集群中的角色状态
 */
public enum NodeRole {

    /**
     * 主节点 - 当前正在运行Debezium引擎，处理binlog变更事件
     */
    MASTER("MASTER", "主节点 - 正在处理binlog事件"),

    /**
     * 备节点 - 待机状态，等待获取分布式锁成为主节点
     */
    STANDBY("STANDBY", "备节点 - 等待接管服务"),

    /**
     * 停止状态 - Debezium引擎已停止
     */
    STOPPED("STOPPED", "已停止");

    private final String code;
    private final String description;

    NodeRole(String code, String description) {
        this.code = code;
        this.description = description;
    }

    public String getCode() {
        return code;
    }

    public String getDescription() {
        return description;
    }
}
