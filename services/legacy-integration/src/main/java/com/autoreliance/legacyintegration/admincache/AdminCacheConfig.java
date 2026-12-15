package com.autoreliance.legacyintegration.admincache;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import java.time.Clock;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.apache.catalina.connector.Connector;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.tomcat.servlet.TomcatServletWebServerFactory;
import org.springframework.boot.web.server.WebServerFactoryCustomizer;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
/**
 * The {@code admin-cache} management port of legacy-integration (task 7.17; admin.yaml {@code x-internal-port}): a second Tomcat connector
 * of the same application on {@code autoreliance.admin-cache.port}, 8081 by default (0, a free port, when the primary listener is on a free
 * port, as in tests). Compose does not publish it; in Kubernetes the {@code admin-cache} NetworkPolicy restricts it to the aggregate caller
 * and the operator gateway namespace. {@link AdminCachePortFilter} keeps the layout cache route on this port and everything else off it.
 */
@Configuration(proxyBeanMethods = false)
public class AdminCacheConfig {
    public static final int DEFAULT_PORT = 8081;
    /** The connector of the admin-cache port, whose bound port is read per request. */
    public static final class AdminCachePort {
        private final AtomicReference<Connector> connector = new AtomicReference<>();
        public int localPort() {
            Connector c = connector.get();
            return c == null ? -1 : c.getLocalPort();
        }
    }
    @Bean
    public AdminCachePort adminCachePort() {
        return new AdminCachePort();
    }
    @Bean
    public WebServerFactoryCustomizer<TomcatServletWebServerFactory> adminCacheConnector(AdminCachePort port, Environment env) {
        return factory -> {
            int primary = env.getProperty("server.port", Integer.class, 8080);
            Connector connector = new Connector(TomcatServletWebServerFactory.DEFAULT_PROTOCOL);
            connector.setPort(env.getProperty("autoreliance.admin-cache.port", Integer.class, primary == 0 ? 0 : DEFAULT_PORT));
            port.connector.set(connector);
            factory.addAdditionalConnectors(connector);
        };
    }
    @Bean
    public AdminCacheAudit adminCacheAudit(@Qualifier(LegacyIntegrationPersistence.DATA_SOURCE) DataSource dataSource) {
        return new AdminCacheAudit(dataSource, Clock.systemUTC());
    }
    @Bean
    public FilterRegistrationBean<AdminCachePortFilter> adminCachePortFilter(AdminCachePort port) {
        FilterRegistrationBean<AdminCachePortFilter> registration = new FilterRegistrationBean<>(new AdminCachePortFilter(port::localPort));
        registration.addUrlPatterns("/*");
        // Before the principal filter (HIGHEST_PRECEDENCE + 10): a wrong port, path, method, or tenant is answered whoever calls.
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 5);
        return registration;
    }
}
