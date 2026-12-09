package com.autoreliance.legacyintegration.acl;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.inspection;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.material;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.purchaseOrder;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.vendor;
import static com.autoreliance.legacyintegration.acl.LegacyFixtures.workOrder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import com.autoreliance.events.CanonicalJson;
import com.autoreliance.events.EventIds;
import com.autoreliance.events.EventValidator;
import com.autoreliance.events.Keys;
import com.autoreliance.legacyintegration.connector.LegacyRecord;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * Task 7.2a unit tests of the Anti_Corruption_Layer: each legacy-shaped fixture maps to its topic's contract shape (the payload, then the
 * whole envelope validated against the schema bundled from the topic's AsyncAPI file); an unmapped legacy column is dropped; the naturalKey
 * composition per topic and entity variant; and the rejections (missing or empty key column, unmapped code, unknown kind, malformed value).
 */
class AntiCorruptionLayerTest {
    static final JsonMapper JSON = JsonMapper.builder().build();
    static final String TENANT = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
    static final List<String> LEGACY_COLUMNS = List.of("MATERIAL_NO", "PLANT_CD", "MAT_DESC", "HW_REV", "VALID_FROM", "CHG_TYPE", "CHG_TS",
            "VENDOR_NO", "COMPANY_CD", "VENDOR_NAME", "PO_NO", "PO_STATUS", "ITEMS", "POS_NO", "BATCH_NO", "QTY_ORD", "QTY_DLV", "WO_NO", "VIN",
            "WO_STATUS", "REP_TS", "SW_ITEMS", "ECU_ID", "FW_VER", "CAL_ID", "INSPECTION_ID", "STATION_ID", "RESULT_CD", "INSP_TS", "DEFECTS",
            "DEFECT_CD", "SEVERITY_CD", "INTERNAL_FLAG");
    final AntiCorruptionLayer acl = new AntiCorruptionLayer();
    static Stream<Arguments> fixtures() {
        return Stream.of(
                Arguments.of(material("FICT-PN-100"), "erp.masterdata.changed", List.of("part", "FICT-PN-100", "PL01"),
                        "{\"masterDataType\":\"part\",\"changeType\":\"updated\",\"changedAt\":\"2026-11-02T09:00:00Z\",\"partNumber\":\"FICT-PN-100\","
                                + "\"description\":\"Fictional bracket\",\"hardwareRevision\":\"B2\",\"effectiveFrom\":\"2026-11-01\"}"),
                Arguments.of(vendor("V-77"), "erp.masterdata.changed", List.of("supplier", "V-77", "C100"),
                        "{\"masterDataType\":\"supplier\",\"changeType\":\"created\",\"changedAt\":\"2026-11-02T09:00:00Z\",\"supplierCode\":\"V-77\","
                                + "\"description\":\"Fictional Supplier\"}"),
                Arguments.of(purchaseOrder("PO-4711"), "erp.purchaseorder.updated", List.of("PO-4711"),
                        "{\"purchaseOrderNumber\":\"PO-4711\",\"supplierCode\":\"V-9\",\"status\":\"partially-delivered\",\"lines\":["
                                + "{\"lineNumber\":10,\"partNumber\":\"FICT-PN-1\",\"supplierBatch\":\"FICT-B-1\",\"quantityOrdered\":5,\"quantityDelivered\":0},"
                                + "{\"lineNumber\":20,\"partNumber\":\"FICT-PN-2\",\"quantityOrdered\":2,\"quantityDelivered\":1}],"
                                + "\"updatedAt\":\"2026-11-02T09:00:00Z\"}"),
                Arguments.of(workOrder("WO-9"), "mes.workorder.reported", List.of("PL01", "WO-9"),
                        "{\"workOrderNumber\":\"WO-9\",\"plant\":\"PL01\",\"vin\":\"1FXCT00000TEST001\",\"status\":\"in-progress\",\"installedSoftware\":["
                                + "{\"ecu\":\"FICT-ECU-1\",\"firmwareVersion\":\"1.2.3\",\"calibrationId\":\"FICT-CAL-1\"}],\"reportedAt\":\"2026-11-02T09:00:00Z\"}"),
                Arguments.of(inspection("INS-3"), "mes.quality.inspection.recorded", List.of("PL01", "INS-3"),
                        "{\"inspectionId\":\"INS-3\",\"workOrderNumber\":\"FICT-WO-1\",\"station\":\"ST-4\",\"result\":\"fail\",\"defects\":["
                                + "{\"defectCode\":\"FICT-D-7\",\"severity\":\"major\"}],\"inspectedAt\":\"2026-11-02T09:00:00Z\"}"));
    }
    @ParameterizedTest
    @MethodSource("fixtures")
    void aLegacyRecordMapsToTheContractPayloadOfExactlyOneTopic(LegacyRecord record, String topic, List<String> key, String expected) throws Exception {
        AclMapper.Mapped mapped = acl.translate(record);
        assertThat(mapped.topic()).isEqualTo(topic);
        assertThat(CanonicalJson.canonical(mapped.payload())).isEqualTo(CanonicalJson.canonical(JSON.readTree(expected)));
        assertThat(mapped.keySegments()).isEqualTo(key);
        assertThat(AntiCorruptionLayer.MAPPERS.stream().filter(m -> m.kinds().contains(record.kind())).map(AclMapper::topic).toList())
                .containsExactly(topic);
    }
    @ParameterizedTest
    @MethodSource("fixtures")
    void anUnmappedLegacyColumnIsDroppedAndNoLegacyNameReachesThePayload(LegacyRecord record) throws Exception {
        String text = acl.translate(record).payload().toString();
        for (String column : LEGACY_COLUMNS) {
            assertThat(text).as(column).doesNotContain("\"" + column + "\"");
        }
        assertThat(text).doesNotContain("INTERNAL_FLAG").doesNotContain("\"X\"");
    }
    @ParameterizedTest
    @MethodSource("fixtures")
    void theWholeEnvelopeIsValidAgainstTheTopicsAsyncApiSchema(LegacyRecord record, String topic) throws Exception {
        AclMapper.Mapped mapped = acl.translate(record);
        List<String> segments = new java.util.ArrayList<>(List.of(record.sourceSystem()));
        segments.addAll(mapped.keySegments());
        String naturalKey = Keys.naturalKey(segments.toArray(String[]::new));
        String hash = CanonicalJson.contentHash(mapped.payload());
        String at = "2026-11-02T09:00:05.000Z";
        ObjectNode e = JSON.createObjectNode();
        e.put("eventId", EventIds.sourceRecordEventId(UUID.fromString(TENANT), topic, naturalKey, hash, at).toString());
        e.put("eventType", topic).put("version", 1).put("tenantId", TENANT).put("occurredAt", at).put("sourceSystem", record.sourceSystem())
                .put("naturalKey", naturalKey).put("contentHash", hash).put("extractedAt", at);
        e.set("payload", mapped.payload());
        JsonNode valid = EventValidator.validateOutbound(e);
        assertThat(valid.get("eventType").asString()).isEqualTo(topic);
    }
    @Test
    void theNaturalKeyOfEachTopicAndVariantIsTheContractComposition() throws Exception {
        Map<LegacyRecord, String> expected = Map.of(
                material("MAT|1%"), "FICTIONAL-ERP|part|MAT%7C1%25|PL01",
                vendor("V-77"), "FICTIONAL-ERP|supplier|V-77|C100",
                purchaseOrder(" PO-1 "), "FICTIONAL-ERP|PO-1",
                workOrder("WO-9"), "FICTIONAL-MES|PL01|WO-9",
                inspection("INS-3"), "FICTIONAL-MES|PL01|INS-3");
        for (Map.Entry<LegacyRecord, String> e : expected.entrySet()) {
            List<String> segments = new java.util.ArrayList<>(List.of(e.getKey().sourceSystem()));
            segments.addAll(acl.translate(e.getKey()).keySegments());
            assertThat(Keys.naturalKey(segments.toArray(String[]::new))).isEqualTo(e.getValue());
        }
    }
    static Stream<Arguments> rejections() {
        return Stream.of(
                Arguments.of(material("FICT-PN-1", "PLANT_CD", "   "), "missing-column:plant_cd"),
                Arguments.of(material("FICT-PN-1", "MATERIAL_NO", null), "missing-column:material_no"),
                Arguments.of(vendor("V-1", "COMPANY_CD", ""), "missing-column:company_cd"),
                Arguments.of(purchaseOrder("PO-1", "PO_STATUS", "ZZ"), "unmapped-code:po_status"),
                Arguments.of(purchaseOrder("PO-1", "ITEMS", List.of()), "missing-column:items"),
                Arguments.of(purchaseOrder("PO-1", "ITEMS", List.of(Map.of("POS_NO", "0", "MATERIAL_NO", "P", "QTY_ORD", "1", "QTY_DLV", "0"))),
                        "malformed-column:pos_no"),
                Arguments.of(workOrder("WO-1", "REP_TS", "02.11.2026"), "malformed-column:rep_ts"),
                Arguments.of(workOrder("WO-1", "WO_NO", " "), "missing-column:wo_no"),
                Arguments.of(inspection("INS-1", "RESULT_CD", "?"), "unmapped-code:result_cd"),
                Arguments.of(inspection("INS-1", "STATION_ID", List.of("x")), "malformed-column:station_id"),
                Arguments.of(LegacyRecord.of("FICTIONAL-ERP", "erp.unknown", Map.of("A", "1")), "unknown-kind"),
                // task 7.3c: the CI test results
                Arguments.of(ci("OUTCOME", "Flaky"), "unmapped-code:outcome"),
                Arguments.of(ci("ENVIRONMENT", "prod"), "unmapped-code:environment"),
                Arguments.of(ci("FINISHED", "yesterday"), "malformed-column:finished"),
                Arguments.of(ci("ECU", null), "missing-column:ecu"));
    }
    static LegacyRecord ci(String column, Object value) {
        Map<String, Object> c = new java.util.HashMap<>(Map.of("RUN_ID", "9001", "CASE_ID", "Fict.Case", "OUTCOME", "Passed", "FINISHED",
                "2026-11-10T10:00:00Z", "ENVIRONMENT", "ci", "ECU", "FICT-ECU", "FW", "1.0.0", "CAL", "FICT-CAL"));
        c.put(column, value);
        return LegacyRecord.of("azure-devops", "ci.azure-devops.test-result", c);
    }
    @ParameterizedTest
    @MethodSource("rejections")
    void aRecordTheAclCannotTranslateIsRejectedWithAStableReasonAndNoValue(LegacyRecord record, String reason) {
        assertThatThrownBy(() -> acl.translate(record)).isInstanceOfSatisfying(RecordRejected.class, e -> {
            assertThat(e.reason()).isEqualTo(reason);
            assertThat(e.getMessage()).doesNotContain("02.11.2026").doesNotContain("ZZ");
        });
    }
    @Test
    void anEmptyKeySegmentIsRejectedByTheNaturalKeyBuilder() {
        assertThatThrownBy(() -> Keys.naturalKey("FICTIONAL-ERP", "part", " ", "PL01")).isInstanceOf(IllegalArgumentException.class);
    }
    @Test
    void theMappersCoverTheFourErpAndMesTopicsAndTestResultsAndEveryKindOnce() {
        assertThat(AntiCorruptionLayer.MAPPERS.stream().map(AclMapper::topic).toList()).containsExactly("erp.masterdata.changed",
                "erp.purchaseorder.updated", "mes.workorder.reported", "mes.quality.inspection.recorded", "test.result.recorded");
        assertThat(AntiCorruptionLayer.MAPPERS.stream().flatMap(m -> m.kinds().stream()).toList()).doesNotHaveDuplicates().hasSize(7);
        assertThat(CanonicalJson.contentHash(JSON.createObjectNode())).hasSize(64);
    }
}
