package com.autoreliance.legacyintegration.storage;
import java.time.Clock;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
/**
 * The per-tenant storage layouts (task 7.7, ADR-018, ADR-021), read once when the resolver is built and never on a request. A tenant with
 * no entry (or {@code storage.layout = shared}) is shared. {@code dedicated} needs {@code storage.layout.reason} (physical-isolation,
 * cost-allocation, or retention-profile), {@code storage.layout.approval-ref} (the ID of the dated decision record in {@code docs/decisions/},
 * {@code DEC-YYYY-MM-DD-<slug>}), and {@code storage.layout.approved-at} (an ISO-8601 date or a timestamp with an offset) (task 7.12); a
 * dedicated entry without all three, or any other value, is a configuration error and building the resolver fails (startup fails). The
 * error names the tenant and the field, never a value. A tenant that was not
 * loaded is refused ({@code LAYOUT_UNKNOWN_TENANT}): guessing shared for it could write into the wrong location.
 */
public final class LayoutResolver {
    public static final Set<String> REASONS = Set.of("physical-isolation", "cost-allocation", "retention-profile");
    private static final Pattern ENV = Pattern.compile("^[a-z0-9]{2,8}$");
    /** The decision-record ID of an approval: {@code DEC-YYYY-MM-DD-<slug>}, the slug lowercase letters and digits in hyphenated words. */
    public static final Pattern APPROVAL_REF = Pattern.compile("^DEC-(\\d{4}-\\d{2}-\\d{2})-[a-z0-9]+(-[a-z0-9]+)*$");
    /** One tenant's layout entry as read from {@code kv/tenants/<tenantId>/storage/layout}: its fields (or null when absent) and KV version. */
    public record Entry(Map<String, String> fields, Integer version) {
    }
    @FunctionalInterface
    public interface Source {
        Entry read(UUID tenantId);
    }
    private final String env;
    private final Map<UUID, TenantLayout> layouts;
    /** Tenants the adapter refuses to serve after initialization, with the refusal message (task 7.7b, ADR-022). */
    private final Map<UUID, String> refused;
    public LayoutResolver(String env, Collection<UUID> tenants, Source source, Clock clock) {
        if (env == null || !ENV.matcher(env).matches()) {
            throw new IllegalArgumentException("the environment name is 2 to 8 lowercase letters or digits");
        }
        this.env = env;
        this.layouts = new LinkedHashMap<>();
        this.refused = Map.of();
        for (UUID tenant : Set.copyOf(tenants)) {
            Entry entry = source.read(tenant);
            layouts.put(tenant, layoutOf(tenant, entry == null ? new Entry(null, null) : entry, clock));
        }
    }
    private LayoutResolver(String env, Map<UUID, TenantLayout> layouts, Map<UUID, String> refused) {
        this.env = env;
        this.layouts = layouts;
        this.refused = Map.copyOf(refused);
    }
    /**
     * The same layouts, with {@code refusals} refused: every request for such a tenant fails with {@link StorageException.Refused}
     * {@code LAYOUT_CHANGE_REQUIRES_MIGRATION} and its message, before any store request, until the adapter is re-initialized.
     */
    public LayoutResolver refusing(Map<UUID, String> refusals) {
        for (UUID tenant : refusals.keySet()) {
            if (!layouts.containsKey(tenant)) {
                throw new IllegalArgumentException("only a loaded tenant can be refused");
            }
        }
        return new LayoutResolver(env, layouts, refusals);
    }
    /** The refused tenants and their refusal messages. */
    public Map<UUID, String> refused() {
        return refused;
    }
    private TenantLayout layoutOf(UUID tenant, Entry entry, Clock clock) {
        Map<String, String> f = entry.fields() == null ? Map.of() : entry.fields();
        String value = f.getOrDefault("storage.layout", "shared");
        if (value.equals("shared")) {
            return new TenantLayout(tenant, TenantLayout.Layout.SHARED, env, entry.version(), clock.instant(), null, null, null);
        }
        if (!value.equals("dedicated")) {
            throw new IllegalStateException("tenant " + tenant + ": storage.layout must be shared or dedicated");
        }
        String reason = f.get("storage.layout.reason");
        String approval = f.get("storage.layout.approval-ref");
        if (reason == null || !REASONS.contains(reason)) {
            throw new IllegalStateException("tenant " + tenant + ": a dedicated layout needs storage.layout.reason, one of " + REASONS);
        }
        if (!validApprovalRef(approval)) {
            throw new IllegalStateException("tenant " + tenant + ": a dedicated layout needs storage.layout.approval-ref, a decision-record ID "
                    + "DEC-YYYY-MM-DD-<slug>");
        }
        String approvedAt = f.get("storage.layout.approved-at");
        if (!validApprovedAt(approvedAt)) {
            throw new IllegalStateException("tenant " + tenant + ": a dedicated layout needs storage.layout.approved-at, an ISO-8601 date or "
                    + "a timestamp with an offset");
        }
        return new TenantLayout(tenant, TenantLayout.Layout.DEDICATED, env, entry.version(), clock.instant(), reason, approval, approvedAt);
    }
    /** Whether the value is a decision-record ID {@code DEC-YYYY-MM-DD-<slug>} with a real calendar date. */
    public static boolean validApprovalRef(String value) {
        if (value == null) {
            return false;
        }
        var m = APPROVAL_REF.matcher(value);
        return m.matches() && validDate(m.group(1));
    }
    /** Whether the value is an ISO-8601 date ({@code 2026-12-12}) or a timestamp with an offset ({@code 2026-12-12T10:00:00Z}). */
    public static boolean validApprovedAt(String value) {
        if (value == null) {
            return false;
        }
        if (validDate(value)) {
            return true;
        }
        try {
            OffsetDateTime.parse(value);
            return true;
        } catch (DateTimeParseException e) {
            return false;
        }
    }
    private static boolean validDate(String value) {
        try {
            LocalDate.parse(value);
            return value.length() == 10;
        } catch (DateTimeParseException e) {
            return false;
        }
    }
    /**
     * The tenant's layout; {@link StorageException.Refused} LAYOUT_UNKNOWN_TENANT when it was not loaded, and
     * LAYOUT_CHANGE_REQUIRES_MIGRATION when it was refused at initialization.
     */
    public TenantLayout layout(UUID tenant) {
        String refusal = refused.get(tenant);
        if (refusal != null) {
            throw new StorageException.Refused("LAYOUT_CHANGE_REQUIRES_MIGRATION", refusal);
        }
        TenantLayout layout = layouts.get(tenant);
        if (layout == null) {
            throw new StorageException.Refused("LAYOUT_UNKNOWN_TENANT", "the tenant is not in the layout registry; re-initialize the adapter");
        }
        return layout;
    }
    public Map<UUID, TenantLayout> snapshot() {
        return Map.copyOf(layouts);
    }
    public String env() {
        return env;
    }
}
