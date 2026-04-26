package com.example.debezium;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Debezium MySQL CDC高可用应用入口
 *
 * <p>功能特性：
 * 1. 基于Redisson分布式锁实现主备切换
 * 2. 偏移量和历史记录存储在Redis中
 * 3. 支持看门狗自动续期，防止误释放
 * 4. 提供健康检查和状态监控接口
 */
@SpringBootApplication
@EnableScheduling
public class DebeziumMysqlDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(DebeziumMysqlDemoApplication.class, args);
    }
}
