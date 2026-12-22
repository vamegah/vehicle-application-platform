package com.autoreliance.integrationintelligence.graph;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.testcontainers.neo4j.Neo4jContainer;
import org.testcontainers.utility.DockerImageName;

/** Shared with the identity tests (task 9.2). One Neo4j container per test JVM, from the image pinned in platform/docker-compose.yml, with a random admin password. */
public final class Neo4jTestGraph {
    static final Path REPO = Path.of("").toAbsolutePath().getParent().getParent();
    private static Neo4jContainer container;
    private static String password;

    private Neo4jTestGraph() {
    }

    static String composeImage(String service) throws Exception {
        String compose = Files.readString(REPO.resolve("platform/docker-compose.yml"));
        Matcher m = Pattern.compile("(?m)^  " + Pattern.quote(service) + ":\\s*\\R(?:\\s+profiles:.*\\R)?(?:\\s+#.*\\R)*\\s+image:\\s*(\\S+)")
                .matcher(compose);
        if (!m.find()) {
            throw new IllegalStateException("no " + service + " image in platform/docker-compose.yml");
        }
        return m.group(1);
    }

    public static synchronized Neo4jContainer shared() throws Exception {
        if (container == null) {
            password = UUID.randomUUID().toString();
            container = new Neo4jContainer(DockerImageName.parse(composeImage("neo4j")).asCompatibleSubstituteFor("neo4j")).withAdminPassword(password);
            container.start();
        }
        return container;
    }

    public static String password() {
        return password;
    }
}
