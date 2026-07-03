package com.heima; // 根包

import org.springframework.boot.SpringApplication; // 启动 Spring Boot
import org.springframework.boot.autoconfigure.SpringBootApplication; // 自动配置

/**
 * AgentScope Demo 应用入口。
 * 启动内嵌 Tomcat，加载 ChatController、AgentScopeConfig 等 Bean。
 */
@SpringBootApplication // 扫描 com.heima 及子包下的 @Component/@Service 等
public class AgentscopeDemoApplication {

    /** JVM 主入口 */
    public static void main(String[] args) {
        SpringApplication.run(AgentscopeDemoApplication.class, args); // 启动 Spring 容器
    }
}
