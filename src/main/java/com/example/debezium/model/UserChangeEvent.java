package com.example.debezium.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UserChangeEvent {

    private Long id;
    private String name;
    private String email;
    private String operation;
    private Long timestamp;
}
