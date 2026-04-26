# Debezium MySQL CDC 高可用方案

基于 Spring Boot + Debezium 的 MySQL Binlog 变更数据捕获(CDC)高可用示例项目。

## 架构设计

### 高可用方案

```
┌─────────────────────────────────────────────────────────────────┐
│                          Redis Cluster                          │
│  ┌─────────────────┐  ┌─────────────────┐  ┌────────────────┐  │
│  │ 分布式锁(Redisson) │  │   偏移量存储    │  │  历史记录存储  │  │
│  └─────────────────┘  └─────────────────┘  └────────────────┘  │
└─────────────────────────────────────────────────────────────────┘
                              ▲
                              │
        ┌─────────────────────┼─────────────────────┐
        │                     │                     │
        ▼                     ▼                     ▼
┌───────────────┐     ┌───────────────┐     ┌───────────────┐
│  主节点(MASTER) │     │  备节点(STANDBY)│     │  备节点(STANDBY)│
│               │     │               │     │               │
│ Debezium引擎  │     │   等待接管    │     │   等待接管    │
│   运行中      │     │               │     │               │
└───────────────┘     └───────────────┘     └───────────────┘
        │                     │                     │
        └─────────────────────┼─────────────────────┘
                              │
                              ▼
                    ┌─────────────────┐
                    │     MySQL       │
                    │    (Master)     │
                    │   binlog        │
                    └─────────────────┘
```

### 核心组件

| 组件 | 功能 | 存储位置 |
|------|------|----------|
| Redisson分布式锁 | 主备选举、看门狗续期 | Redis |
| 偏移量存储 | 记录消费位置，断点续传 | Redis |
| 历史记录存储 | 表结构变更历史 | Redis |
| Debezium引擎 | binlog解析、事件分发 | 内存 |

### 故障切换流程

```
1. 正常状态
   ┌─────────┐         ┌─────────┐
   │ 主节点A  │◄──锁───│ 备节点B  │
   │ RUNNING │         │ STANDBY │
   └─────────┘         └─────────┘

2. 主节点A宕机
   ┌─────────┐         ┌─────────┐
   │ 主节点A  │         │ 备节点B  │
   │  DOWN   │         │ STANDBY │
   └─────────┘         └─────────┘
         锁等待超时释放...

3. 备节点B获取锁，升级为主节点
   ┌─────────┐         ┌─────────┐
   │ 主节点A  │         │ 主节点B  │
   │  DOWN   │         │ RUNNING │
   └─────────┘         └─────────┘
                        从Redis加载偏移量继续消费
```

## 项目结构

```
debezium-mysql-demo/
├── src/main/java/com/example/debezium/
│   ├── DebeziumMysqlDemoApplication.java  # 启动类
│   ├── config/
│   │   ├── DebeziumConfig.java            # Debezium引擎配置(高可用)
│   │   └── ChangeEventProcessor.java      # 事件处理器
│   ├── controller/
│   │   └── HealthController.java          # 健康检查/状态接口
│   ├── lock/
│   │   └── DistributedLockService.java    # 分布式锁服务
│   ├── model/
│   │   ├── ChangeEvent.java               # 变更事件模型
│   │   ├── NodeRole.java                  # 节点角色枚举
│   │   └── DebeziumNodeMetadata.java      # 节点元数据
│   ├── service/
│   │   ├── DebeziumHAService.java         # 高可用服务
│   │   └── ChangeEventHandler.java        # 业务处理
│   └── storage/
│       ├── RedisOffsetStorage.java        # Redis偏移量存储
│       └── RedisDatabaseHistoryStorage.java # Redis历史存储
├── src/main/resources/
│   └── application.yml
├── init-scripts/init.sql
├── docker-compose.yml
└── pom.xml
```

## 快速开始

### 1. 启动基础设施

```bash
cd /d/code/debezium-mysql-demo

# 启动MySQL和Redis
docker-compose up -d

# 查看日志
docker-compose logs -f
```

### 2. 编译项目

```bash
mvn clean package -DskipTests
```

### 3. 启动多个实例（模拟高可用）

```bash
# 实例1 - 主节点
java -jar target/debezium-mysql-demo-1.0.0-SNAPSHOT.jar --server.port=8080

# 实例2 - 备节点（新开终端）
java -jar target/debezium-mysql-demo-1.0.0-SNAPSHOT.jar --server.port=8081 --debezium.database.server.id=5401

# 实例3 - 备节点（新开终端）
java -jar target/debezium-mysql-demo-1.0.0-SNAPSHOT.jar --server.port=8082 --debezium.database.server.id=5402
```

### 4. 验证高可用

```bash
# 查看各节点状态
curl http://localhost:8080/api/status
curl http://localhost:8081/api/status
curl http://localhost:8082/api/status

# 查看主节点信息
curl http://localhost:8080/api/master

# 手动停止主节点(8080)，观察备节点是否接管
# Ctrl+C 停止8080端口实例，然后检查其他节点状态
curl http://localhost:8081/api/status
```

## 配置说明

### application.yml 核心配置

```yaml
# Redis配置
spring:
  data:
    redis:
      host: localhost
      port: 6379

# Debezium配置
debezium:
  database:
    hostname: localhost
    port: 3306
    user: debezium
    password: debezium
    server:
      id: 5400              # 每个实例必须不同
      name: test_server

  # 高可用配置
  ha:
    enabled: true                    # 启用高可用
    health-check-interval: 5000      # 健康检查间隔(ms)

  # Redis存储配置
  redis:
    offset-key-prefix: debezium:offset
    history-key-prefix: debezium:history
```

### 关键参数说明

| 参数 | 说明 | 默认值 |
|------|------|--------|
| debezium.ha.enabled | 是否启用高可用 | true |
| debezium.database.server.id | MySQL服务器ID，每个实例唯一 | 5400 |
| debezium.ha.health-check-interval | 备节点检查锁的间隔 | 5000ms |

## 看门狗机制

Redisson的看门狗(Watchdog)机制确保锁不会因GC或网络抖动而误释放：

```
默认配置：
- lockWatchdogTimeout = 30秒（锁持有超时时间）
- 续期间隔 = 10秒（每10秒自动续期到30秒）

工作流程：
1. 获取锁成功，启动看门狗定时任务
2. 每10秒检查一次：
   - 如果锁仍被持有，续期到30秒
   - 如果线程已结束，停止续期
3. 主节点宕机时：
   - 看门狗停止续期
   - 锁在30秒后自动释放
   - 备节点可以获取锁
```

## API接口

| 接口 | 方法 | 说明 |
|------|------|------|
| /api/health | GET | 健康检查 |
| /api/status | GET | 当前节点状态 |
| /api/master | GET | 主节点信息 |
| /api/promote | GET | 尝试升级为主节点 |

### 示例响应

```json
// GET /api/status
{
  "role": "MASTER",
  "isMaster": true,
  "isStandby": false,
  "engineRunning": true,
  "lockHeld": true,
  "lockOccupied": true
}

// GET /api/master
{
  "found": true,
  "nodeId": "debezium-mysql-demo:8080",
  "role": "MASTER",
  "host": "192.168.1.100",
  "port": 8080,
  "engineStatus": "running",
  "lastHeartbeatTime": "2024-01-15T10:30:00",
  "roleChangedTime": "2024-01-15T10:00:00"
}
```

## 测试变更捕获

```sql
-- 连接MySQL
docker exec -it debezium-mysql mysql -u root -proot test_db

-- 插入数据（主节点日志会显示变更事件）
INSERT INTO users (name, email) VALUES ('王五', 'wangwu@example.com');

-- 更新数据
UPDATE users SET name = '张三三' WHERE id = 1;

-- 删除数据
DELETE FROM users WHERE id = 3;
```

## 生产环境建议

1. **Redis高可用**：使用Redis Sentinel或Redis Cluster
2. **监控告警**：监控主节点心跳、引擎状态
3. **日志收集**：集中收集各节点日志，便于排查
4. **数据库Server ID**：确保每个实例使用不同的server.id
5. **优雅关闭**：应用关闭时主动释放锁，加速故障切换

## 故障排查

### 1. 备节点无法升级

```bash
# 检查Redis连接
redis-cli ping

# 检查锁状态
redis-cli GET debezium:lock:master
redis-cli GET debezium:metadata:master
```

### 2. 偏移量不正确

```bash
# 查看当前偏移量
redis-cli GET "debezium:offset:mysql-connector"

# 重置偏移量（谨慎操作）
redis-cli DEL "debezium:offset:mysql-connector"
```

### 3. MySQL连接问题

```sql
-- 检查用户权限
SHOW GRANTS FOR 'debezium'@'%';

-- 检查binlog配置
SHOW VARIABLES LIKE 'binlog_format';
SHOW MASTER STATUS;
```

## License

MIT
