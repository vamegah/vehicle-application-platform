package com.autoreliance.legacyintegration.connector;
import java.util.List;
import org.springframework.scheduling.annotation.Scheduled;
/**
 * The one scheduled job of the Connector_Framework (task 7.2a, ADR-009): every tick runs each registered connector once for each configured
 * tenant, one after the other, on Spring's single scheduler thread. legacy-integration runs as exactly one replica with Recreate, so no
 * distributed lock (ShedLock, Quartz, redbeat) is used or needed; a tick never overlaps the next (fixed delay), and the runner refuses a
 * second run of a connector and tenant that is still going.
 */
public class ConnectorScheduler {
    private final ConnectorRunner runner;
    private final List<Connector> connectors;
    private final List<String> tenants;
    public ConnectorScheduler(ConnectorRunner runner, List<Connector> connectors, List<String> tenants) {
        this.runner = runner;
        this.connectors = List.copyOf(connectors);
        this.tenants = List.copyOf(tenants);
    }
    @Scheduled(fixedDelayString = "${autoreliance.connectors.fixed-delay:PT5M}", initialDelayString = "${autoreliance.connectors.initial-delay:PT1M}")
    public void tick() {
        for (Connector connector : connectors) {
            for (String tenant : tenants) {
                runner.trigger(connector, tenant);
            }
        }
    }
}
