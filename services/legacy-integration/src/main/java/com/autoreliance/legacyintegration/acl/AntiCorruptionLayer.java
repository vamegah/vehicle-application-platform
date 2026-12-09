package com.autoreliance.legacyintegration.acl;
import com.autoreliance.legacyintegration.connector.LegacyRecord;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
/**
 * The Anti_Corruption_Layer of legacy-integration (task 7.2a, Req 3.12): every legacy record goes through exactly one mapper, chosen by its
 * kind, before anything leaves the context. A kind with no mapper is rejected ({@code unknown-kind}). The four mappers cover the four ERP
 * and MES topics; the fifth, task 7.3c, covers test.result.recorded of the CI connectors.
 */
public final class AntiCorruptionLayer {
    public static final List<AclMapper> MAPPERS = List.of(new ErpMasterdataMapper(), new ErpPurchaseOrderMapper(), new MesWorkOrderMapper(),
            new MesQualityInspectionMapper(), new CiTestResultMapper());
    private final Map<String, AclMapper> byKind = new HashMap<>();
    public AntiCorruptionLayer() {
        this(MAPPERS);
    }
    /** An ACL over the given mappers, each kind handled by exactly one (the default constructor uses {@link #MAPPERS}). */
    public AntiCorruptionLayer(List<AclMapper> mappers) {
        for (AclMapper mapper : mappers) {
            for (String kind : mapper.kinds()) {
                if (byKind.put(kind, mapper) != null) {
                    throw new IllegalStateException("two mappers for kind " + kind);
                }
            }
        }
    }
    public AclMapper.Mapped translate(LegacyRecord record) throws RecordRejected {
        AclMapper mapper = byKind.get(record.kind());
        if (mapper == null) {
            throw new RecordRejected("unknown-kind");
        }
        return mapper.map(record);
    }
}
