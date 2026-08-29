package demo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Single artifact, many profiles.
 *
 * Which services start is decided entirely by spring.profiles.active - every
 * listener and controller in this project is annotated with @Profile. The
 * gradle tasks activate six of them in one JVM ("services") and the router in
 * another ("router").
 *
 * That the six can share a process without changing behaviour is not a
 * shortcut, it is the point: a consumer group is defined by its group.id and
 * the partitions assigned to it, not by which OS process it happens to run in.
 * Ex5 in LAB.md starts a second payments instance to make that visible.
 */
@SpringBootApplication
public class EdaApplication {

    public static void main(String[] args) {
        SpringApplication.run(EdaApplication.class, args);
    }
}
