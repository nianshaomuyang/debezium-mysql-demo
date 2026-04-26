package com.example.debezium.service;

import com.example.debezium.model.ChangeEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class ChangeEventHandler {

    public void handleEvent(ChangeEvent event) {
        log.info("Processing change event: id={}, table={}, operation={}",
                event.getId(), event.getTable(), event.getOperation());

        switch (event.getOperation()) {
            case CREATE -> handleInsert(event);
            case UPDATE -> handleUpdate(event);
            case DELETE -> handleDelete(event);
            case READ -> handleRead(event);
        }
    }

    private void handleInsert(ChangeEvent event) {
        log.info("INSERT detected on {}.{}: {}", event.getDatabase(), event.getTable(), event.getAfter());

        // 业务处理逻辑，例如：
        // - 发送消息到消息队列
        // - 更新缓存
        // - 触发其他业务流程

        if ("users".equals(event.getTable())) {
            handleUserInsert(event);
        } else if ("orders".equals(event.getTable())) {
            handleOrderInsert(event);
        }
    }

    private void handleUpdate(ChangeEvent event) {
        log.info("UPDATE detected on {}.{}: before={}, after={}",
                event.getDatabase(), event.getTable(), event.getBefore(), event.getAfter());

        if ("users".equals(event.getTable())) {
            handleUserUpdate(event);
        }
    }

    private void handleDelete(ChangeEvent event) {
        log.info("DELETE detected on {}.{}: {}", event.getDatabase(), event.getTable(), event.getBefore());

        if ("users".equals(event.getTable())) {
            handleUserDelete(event);
        }
    }

    private void handleRead(ChangeEvent event) {
        log.info("READ (snapshot) detected on {}.{}: {}", event.getDatabase(), event.getTable(), event.getAfter());
    }

    private void handleUserInsert(ChangeEvent event) {
        Long userId = (Long) event.getAfter().get("id");
        String name = (String) event.getAfter().get("name");
        String email = (String) event.getAfter().get("email");

        log.info("New user created: id={}, name={}, email={}", userId, name, email);

        // 示例：发送欢迎邮件、同步到ES等
    }

    private void handleUserUpdate(ChangeEvent event) {
        Long userId = (Long) event.getAfter().get("id");
        log.info("User updated: id={}, before={}, after={}", userId, event.getBefore(), event.getAfter());

        // 示例：更新缓存、通知相关服务等
    }

    private void handleUserDelete(ChangeEvent event) {
        Long userId = (Long) event.getBefore().get("id");
        log.info("User deleted: id={}", userId);

        // 示例：清理相关数据、发送通知等
    }

    private void handleOrderInsert(ChangeEvent event) {
        log.info("New order created: {}", event.getAfter());

        // 示例：发送订单通知、更新统计等
    }
}
