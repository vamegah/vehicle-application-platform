package com.autoreliance.legacyintegration.acl;
import com.autoreliance.legacyintegration.connector.LegacyRecord;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
/**
 * {@code mes.quality.inspection.recorded} (task 7.2a). Fictional MES columns of kind {@code mes.quality-inspection}: INSPECTION_ID, PLANT_CD,
 * WO_NO, STATION_ID, RESULT_CD, VIN (optional), INSP_TS, and DEFECTS, a list with DEFECT_CD and SEVERITY_CD. naturalKey
 * {@code <sourceSystem>|<PLANT_CD>|<INSPECTION_ID>}. RESULT_CD codes P, F, R become pass, fail, rework; SEVERITY_CD 1, 2, 3 become minor,
 * major, critical. The plant is part of the key only; the contract payload has no plant field.
 */
public final class MesQualityInspectionMapper implements AclMapper {
    public static final String TOPIC = "mes.quality.inspection.recorded";
    static final Map<String, String> RESULTS = Map.of("P", "pass", "F", "fail", "R", "rework");
    static final Map<String, String> SEVERITIES = Map.of("1", "minor", "2", "major", "3", "critical");
    @Override
    public String topic() {
        return TOPIC;
    }
    @Override
    public Set<String> kinds() {
        return Set.of("mes.quality-inspection");
    }
    @Override
    public Mapped map(LegacyRecord record) throws RecordRejected {
        Columns c = Columns.of(record);
        String inspection = c.required("INSPECTION_ID");
        String plant = c.required("PLANT_CD");
        ObjectNode payload = JSON.createObjectNode();
        payload.put("inspectionId", inspection);
        payload.put("workOrderNumber", c.required("WO_NO"));
        payload.put("station", c.required("STATION_ID"));
        payload.put("result", c.code("RESULT_CD", RESULTS));
        String vin = c.optional("VIN");
        if (vin != null) {
            payload.put("vin", vin.toUpperCase());
        }
        List<Columns> defects = c.items("DEFECTS");
        if (!defects.isEmpty()) {
            ArrayNode list = payload.putArray("defects");
            for (Columns item : defects) {
                ObjectNode defect = list.addObject();
                defect.put("defectCode", item.required("DEFECT_CD"));
                defect.put("severity", item.code("SEVERITY_CD", SEVERITIES));
            }
        }
        payload.put("inspectedAt", c.requiredTimestamp("INSP_TS"));
        return new Mapped(TOPIC, payload, List.of(plant, inspection));
    }
}
