package com.autoreliance.legacyintegration.document;
import org.springframework.scheduling.annotation.Scheduled;
/**
 * The scheduled document discovery job (task 7.5a, ADR-009): one tick at a time on Spring's single scheduler thread, in the one
 * legacy-integration replica, so no distributed lock is used. Discovery hashes and uploads; PDFBox never runs here (task 7.5b runs it in
 * the bounded extraction pool).
 */
public class DocumentDiscoveryJob {
    private final DocumentDiscovery discovery;
    public DocumentDiscoveryJob(DocumentDiscovery discovery) {
        this.discovery = discovery;
    }
    @Scheduled(fixedDelayString = "${autoreliance.documents.discovery.fixed-delay:PT5M}",
            initialDelayString = "${autoreliance.documents.discovery.initial-delay:PT1M}")
    public void tick() {
        discovery.run();
    }
}
