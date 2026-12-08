package com.autoreliance.legacyintegration.acl;
import com.autoreliance.legacyintegration.connector.LegacyRecord;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.node.ObjectNode;
/**
 * {@code erp.masterdata.changed} (task 7.2a). Fictional ERP columns read:
 * <ul>
 * <li>kind {@code erp.material} (a part): MATERIAL_NO, PLANT_CD, MAT_DESC, HW_REV, VALID_FROM ({@code yyyyMMdd}), CHG_TYPE, CHG_TS;
 * naturalKey {@code <sourceSystem>|part|<MATERIAL_NO>|<PLANT_CD>}.</li>
 * <li>kind {@code erp.vendor} (a supplier): VENDOR_NO, COMPANY_CD, VENDOR_NAME, CHG_TYPE, CHG_TS; naturalKey
 * {@code <sourceSystem>|supplier|<VENDOR_NO>|<COMPANY_CD>}.</li>
 * </ul>
 * CHG_TYPE codes I, U, D become created, updated, deleted; CHG_TS ({@code yyyy-MM-dd HH:mm:ss}, UTC) becomes changedAt.
 */
public final class ErpMasterdataMapper implements AclMapper {
    public static final String TOPIC = "erp.masterdata.changed";
    static final Map<String, String> CHANGE_TYPES = Map.of("I", "created", "U", "updated", "D", "deleted");
    @Override
    public String topic() {
        return TOPIC;
    }
    @Override
    public Set<String> kinds() {
        return Set.of("erp.material", "erp.vendor");
    }
    @Override
    public Mapped map(LegacyRecord record) throws RecordRejected {
        Columns c = Columns.of(record);
        ObjectNode payload = JSON.createObjectNode();
        if (record.kind().equals("erp.material")) {
            String material = c.required("MATERIAL_NO");
            String plant = c.required("PLANT_CD");
            payload.put("masterDataType", "part");
            payload.put("changeType", c.code("CHG_TYPE", CHANGE_TYPES));
            payload.put("changedAt", c.requiredTimestamp("CHG_TS"));
            payload.put("partNumber", material);
            putIfPresent(payload, "description", c.optional("MAT_DESC"));
            putIfPresent(payload, "hardwareRevision", c.optional("HW_REV"));
            putIfPresent(payload, "effectiveFrom", c.optionalDate("VALID_FROM"));
            return new Mapped(TOPIC, payload, List.of("part", material, plant));
        }
        if (record.kind().equals("erp.vendor")) {
            String vendor = c.required("VENDOR_NO");
            String company = c.required("COMPANY_CD");
            payload.put("masterDataType", "supplier");
            payload.put("changeType", c.code("CHG_TYPE", CHANGE_TYPES));
            payload.put("changedAt", c.requiredTimestamp("CHG_TS"));
            payload.put("supplierCode", vendor);
            putIfPresent(payload, "description", c.optional("VENDOR_NAME"));
            return new Mapped(TOPIC, payload, List.of("supplier", vendor, company));
        }
        throw new RecordRejected("unknown-kind");
    }
    static void putIfPresent(ObjectNode node, String field, String value) {
        if (value != null) {
            node.put(field, value);
        }
    }
}
