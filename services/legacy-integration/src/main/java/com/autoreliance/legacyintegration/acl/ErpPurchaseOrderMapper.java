package com.autoreliance.legacyintegration.acl;
import com.autoreliance.legacyintegration.connector.LegacyRecord;
import java.util.List;
import java.util.Map;
import java.util.Set;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;
/**
 * {@code erp.purchaseorder.updated} (task 7.2a). Fictional ERP columns of kind {@code erp.purchase-order}: PO_NO, VENDOR_NO, PO_STATUS,
 * CHG_TS, and ITEMS, a list of lines with POS_NO, MATERIAL_NO, BATCH_NO (optional), QTY_ORD, QTY_DLV. naturalKey {@code <sourceSystem>|<PO_NO>}.
 * PO_STATUS codes OP, CF, PD, DL, CN become open, confirmed, partially-delivered, delivered, cancelled. A purchase order has at least one line.
 */
public final class ErpPurchaseOrderMapper implements AclMapper {
    public static final String TOPIC = "erp.purchaseorder.updated";
    static final Map<String, String> STATUSES = Map.of("OP", "open", "CF", "confirmed", "PD", "partially-delivered", "DL", "delivered",
            "CN", "cancelled");
    @Override
    public String topic() {
        return TOPIC;
    }
    @Override
    public Set<String> kinds() {
        return Set.of("erp.purchase-order");
    }
    @Override
    public Mapped map(LegacyRecord record) throws RecordRejected {
        Columns c = Columns.of(record);
        String po = c.required("PO_NO");
        ObjectNode payload = JSON.createObjectNode();
        payload.put("purchaseOrderNumber", po);
        payload.put("supplierCode", c.required("VENDOR_NO"));
        payload.put("status", c.code("PO_STATUS", STATUSES));
        ArrayNode lines = payload.putArray("lines");
        for (Columns item : c.items("ITEMS")) {
            ObjectNode line = lines.addObject();
            line.put("lineNumber", item.requiredInteger("POS_NO", 1));
            line.put("partNumber", item.required("MATERIAL_NO"));
            ErpMasterdataMapper.putIfPresent(line, "supplierBatch", item.optional("BATCH_NO"));
            line.put("quantityOrdered", item.requiredInteger("QTY_ORD", 1));
            line.put("quantityDelivered", item.requiredInteger("QTY_DLV", 0));
        }
        if (lines.isEmpty()) {
            throw new RecordRejected("missing-column:items");
        }
        payload.put("updatedAt", c.requiredTimestamp("CHG_TS"));
        return new Mapped(TOPIC, payload, List.of(po));
    }
}
