package com.autoreliance.legacyintegration.acl;
import com.autoreliance.legacyintegration.connector.LegacyRecord;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
/**
 * {@code mes.workorder.reported} (task 7.2a). Fictional MES columns of kind {@code mes.work-order}: WO_NO, PLANT_CD, VIN, WO_STATUS, REP_TS,
 * and SW_ITEMS, a list with ECU_ID, FW_VER, CAL_ID. naturalKey {@code <sourceSystem>|<PLANT_CD>|<WO_NO>}. WO_STATUS codes REL, INP, CMP, REJ
 * become released, in-progress, completed, rejected. The VIN is upper-cased; its form is checked by the contract.
 */
public final class MesWorkOrderMapper implements AclMapper {
    public static final String TOPIC = "mes.workorder.reported";
    static final Map<String, String> STATUSES = Map.of("REL", "released", "INP", "in-progress", "CMP", "completed", "REJ", "rejected");
    @Override
    public String topic() {
        return TOPIC;
    }
    @Override
    public Set<String> kinds() {
        return Set.of("mes.work-order");
    }
    @Override
    public Mapped map(LegacyRecord record) throws RecordRejected {
        Columns c = Columns.of(record);
        String workOrder = c.required("WO_NO");
        String plant = c.required("PLANT_CD");
        ObjectNode payload = JSON.createObjectNode();
        payload.put("workOrderNumber", workOrder);
        payload.put("plant", plant);
        payload.put("vin", c.required("VIN").toUpperCase());
        payload.put("status", c.code("WO_STATUS", STATUSES));
        List<Columns> software = c.items("SW_ITEMS");
        if (!software.isEmpty()) {
            ArrayNode installed = payload.putArray("installedSoftware");
            for (Columns item : software) {
                ObjectNode sw = installed.addObject();
                sw.put("ecu", item.required("ECU_ID"));
                sw.put("firmwareVersion", item.required("FW_VER"));
                sw.put("calibrationId", item.required("CAL_ID"));
            }
        }
        payload.put("reportedAt", c.requiredTimestamp("REP_TS"));
        return new Mapped(TOPIC, payload, List.of(plant, workOrder));
    }
}
