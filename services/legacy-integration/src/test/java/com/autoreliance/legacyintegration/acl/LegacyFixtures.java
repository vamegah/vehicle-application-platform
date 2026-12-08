package com.autoreliance.legacyintegration.acl;
import com.autoreliance.legacyintegration.connector.LegacyRecord;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
/** Fictional legacy-shaped records of each kind, with one legacy column no mapper reads (INTERNAL_FLAG), for the ACL tests (task 7.2a). */
public final class LegacyFixtures {
    public static final String SOURCE = "FICTIONAL-ERP";
    public static final String MES = "FICTIONAL-MES";
    private LegacyFixtures() {
    }
    static Map<String, Object> with(Map<String, Object> base, Object... pairs) {
        Map<String, Object> m = new HashMap<>(base);
        for (int i = 0; i < pairs.length; i += 2) {
            m.put((String) pairs[i], pairs[i + 1]);
        }
        return m;
    }
    public static LegacyRecord material(String materialNo, Object... overrides) {
        return LegacyRecord.of(SOURCE, "erp.material", with(Map.of("MATERIAL_NO", materialNo, "PLANT_CD", "PL01", "MAT_DESC", "Fictional bracket",
                "HW_REV", "B2", "VALID_FROM", "20261101", "CHG_TYPE", "U", "CHG_TS", "2026-11-02 09:00:00", "INTERNAL_FLAG", "X"), overrides));
    }
    public static LegacyRecord vendor(String vendorNo, Object... overrides) {
        return LegacyRecord.of(SOURCE, "erp.vendor", with(Map.of("VENDOR_NO", vendorNo, "COMPANY_CD", "C100", "VENDOR_NAME", "Fictional Supplier",
                "CHG_TYPE", "I", "CHG_TS", "2026-11-02 09:00:00", "INTERNAL_FLAG", "X"), overrides));
    }
    public static LegacyRecord purchaseOrder(String poNo, Object... overrides) {
        List<Map<String, Object>> items = List.of(
                Map.of("POS_NO", "10", "MATERIAL_NO", "FICT-PN-1", "BATCH_NO", "FICT-B-1", "QTY_ORD", "5", "QTY_DLV", "0", "INTERNAL_FLAG", "X"),
                Map.of("POS_NO", 20, "MATERIAL_NO", "FICT-PN-2", "QTY_ORD", 2, "QTY_DLV", 1));
        return LegacyRecord.of(SOURCE, "erp.purchase-order", with(Map.of("PO_NO", poNo, "VENDOR_NO", "V-9", "PO_STATUS", "pd",
                "CHG_TS", "2026-11-02 09:00:00", "ITEMS", items, "INTERNAL_FLAG", "X"), overrides));
    }
    public static LegacyRecord workOrder(String woNo, Object... overrides) {
        List<Map<String, Object>> sw = List.of(Map.of("ECU_ID", "FICT-ECU-1", "FW_VER", "1.2.3", "CAL_ID", "FICT-CAL-1", "INTERNAL_FLAG", "X"));
        return LegacyRecord.of(MES, "mes.work-order", with(Map.of("WO_NO", woNo, "PLANT_CD", "PL01", "VIN", "1fxct00000test001",
                "WO_STATUS", "INP", "REP_TS", "2026-11-02 09:00:00", "SW_ITEMS", sw, "INTERNAL_FLAG", "X"), overrides));
    }
    public static LegacyRecord inspection(String inspectionId, Object... overrides) {
        List<Map<String, Object>> defects = List.of(Map.of("DEFECT_CD", "FICT-D-7", "SEVERITY_CD", "2", "INTERNAL_FLAG", "X"));
        return LegacyRecord.of(MES, "mes.quality-inspection", with(Map.of("INSPECTION_ID", inspectionId, "PLANT_CD", "PL01", "WO_NO", "FICT-WO-1",
                "STATION_ID", "ST-4", "RESULT_CD", "F", "INSP_TS", "2026-11-02 09:00:00", "DEFECTS", defects, "INTERNAL_FLAG", "X"), overrides));
    }
}
