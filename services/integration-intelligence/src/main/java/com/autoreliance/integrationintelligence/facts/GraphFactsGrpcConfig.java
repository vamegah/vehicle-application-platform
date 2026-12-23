package com.autoreliance.integrationintelligence.facts;

import com.autoreliance.graphfacts.GraphFactsClient;
import com.autoreliance.integrationintelligence.graph.IntegrationGraphConfig;
import com.autoreliance.integrationintelligence.web.IntegrationApiConfig;
import com.autoreliance.integrationintelligence.web.RejectionAudit;
import com.autoreliance.tenancy.PrincipalServerInterceptor;
import com.autoreliance.tenancy.PrincipalVerifier;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/**
 * The graph facts bindings (task 9.11b, decided by the user on 2026-12-23). With the Dependency_Graph configured, the context always has the
 * core and the in-process {@link GraphFactsClient} that the integration-config deployable binds for configuration-assurance. The network
 * gRPC server starts only when {@value #PORT} is set (0 picks a free port, for tests); compose and Kubernetes leave it unset, because inside
 * the deployable the in-process binding is enough, and a split deployment sets it. The server runs every call through the shared
 * {@link PrincipalServerInterceptor} with the context's principal verifier and rejection audit.
 */
@Configuration(proxyBeanMethods = false)
public class GraphFactsGrpcConfig {

    public static final String PORT = "autoreliance.integration.grpc.port";

    @Bean
    @ConditionalOnProperty(name = IntegrationGraphConfig.PREFIX + ".uri")
    public GraphFactsCore graphFactsCore(GraphFactsReader reader) {
        return new GraphFactsCore(reader);
    }

    @Bean
    @ConditionalOnProperty(name = IntegrationGraphConfig.PREFIX + ".uri")
    public GraphFactsClient inProcessGraphFactsClient(GraphFactsCore core, RejectionAudit audit) {
        return new InProcessGraphFactsClient(core, audit);
    }

    @Bean
    @ConditionalOnProperty(name = {IntegrationGraphConfig.PREFIX + ".uri", PORT})
    public GraphFactsGrpcServer graphFactsGrpcServer(GraphFactsCore core, @Qualifier(IntegrationApiConfig.VERIFIER) PrincipalVerifier verifier,
            RejectionAudit audit, Environment env) {
        int port = env.getRequiredProperty(PORT, Integer.class);
        PrincipalServerInterceptor principal = new PrincipalServerInterceptor(verifier, IntegrationApiConfig.AUDIENCE, audit);
        return new GraphFactsGrpcServer(NettyServerBuilder.forPort(port)
                .addService(ServerInterceptors.intercept(new GraphFactsGrpcService(core), principal)).build());
    }

    /** Starts and stops the network server with the context. */
    public static final class GraphFactsGrpcServer implements SmartLifecycle {
        private static final Logger LOG = LoggerFactory.getLogger(GraphFactsGrpcServer.class);
        private final Server server;
        private volatile boolean running;

        GraphFactsGrpcServer(Server server) {
            this.server = server;
        }

        @Override
        public void start() {
            try {
                server.start();
            } catch (IOException e) {
                throw new UncheckedIOException("the graph facts gRPC server could not start", e);
            }
            running = true;
            LOG.info("graph facts gRPC server listening on port {}", server.getPort());
        }

        @Override
        public void stop() {
            running = false;
            server.shutdown();
            try {
                if (!server.awaitTermination(10, TimeUnit.SECONDS)) {
                    server.shutdownNow();
                }
            } catch (InterruptedException e) {
                server.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public boolean isRunning() {
            return running;
        }

        /** The bound port (the chosen one when the configured port is 0). */
        public int port() {
            return server.getPort();
        }
    }
}
