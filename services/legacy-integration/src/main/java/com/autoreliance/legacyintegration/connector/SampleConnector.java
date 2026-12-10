package com.autoreliance.legacyintegration.connector;
import com.autoreliance.legacyintegration.LegacyIntegrationPersistence;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;
/**
 * The Sample_Connector (task 7.3a, Req 3.6): reads the FICTIONAL seed source tables ({@code seed_erp_*}, {@code seed_mes_*}, migration V4)
 * of the run's tenant as a legacy ERP and MES source would deliver them, with the legacy column names the Anti_Corruption_Layer reads.
 * Tables are read in a fixed order, each by its {@code seq}; the checkpoint is {@code <table index>:<last seq>}. When every table is read
 * the checkpoint goes back to the start, so the next run rescans the source and the unchanged records publish nothing (contentHash). The
 * seed tables are local, so the connector needs no credential and its connection test always passes. The source has no record versions.
 * Settings: {@code batch-size} (default 100), {@code erp-source-system} (FICTIONAL-ERP-01), {@code mes-source-system} (FICTIONAL-MES-01).
 */
public final class SampleConnector implements Connector {
    public static final String NAME = "sample";
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final String S = LegacyIntegrationPersistence.SCHEMA;
    private static final TypeReference<List<Map<String, Object>>> ITEMS = new TypeReference<>() {
    };
    /** One source table: the legacy record kind, whether it is ERP (else MES), and the query of a page after a seq. */
    record Table(String kind, boolean erp, String sql) {
    }
    static final List<Table> TABLES = List.of(
            new Table("erp.material", true, "SELECT seq, material_no AS \"MATERIAL_NO\", plant_cd AS \"PLANT_CD\", mat_desc AS \"MAT_DESC\", "
                    + "hw_rev AS \"HW_REV\", valid_from AS \"VALID_FROM\", chg_type AS \"CHG_TYPE\", chg_ts AS \"CHG_TS\" FROM " + S + ".seed_erp_material"),
            new Table("erp.vendor", true, "SELECT seq, vendor_no AS \"VENDOR_NO\", company_cd AS \"COMPANY_CD\", vendor_name AS \"VENDOR_NAME\", "
                    + "chg_type AS \"CHG_TYPE\", chg_ts AS \"CHG_TS\" FROM " + S + ".seed_erp_vendor"),
            new Table("erp.purchase-order", true, "SELECT p.seq, p.po_no AS \"PO_NO\", p.vendor_no AS \"VENDOR_NO\", p.po_status AS \"PO_STATUS\", "
                    + "p.chg_ts AS \"CHG_TS\", (SELECT json_agg(json_build_object('POS_NO', i.pos_no, 'MATERIAL_NO', i.material_no, 'BATCH_NO', i.batch_no, "
                    + "'QTY_ORD', i.qty_ord, 'QTY_DLV', i.qty_dlv) ORDER BY i.pos_no) FROM " + S + ".seed_erp_purchase_order_item i "
                    + "WHERE i.tenant_id = p.tenant_id AND i.po_no = p.po_no)::text AS \"ITEMS\" FROM " + S + ".seed_erp_purchase_order p"),
            new Table("mes.work-order", false, "SELECT w.seq, w.wo_no AS \"WO_NO\", w.plant_cd AS \"PLANT_CD\", w.vin AS \"VIN\", w.wo_status AS \"WO_STATUS\", "
                    + "w.rep_ts AS \"REP_TS\", (SELECT json_agg(json_build_object('ECU_ID', s.ecu_id, 'FW_VER', s.fw_ver, 'CAL_ID', s.cal_id) ORDER BY s.ecu_id) "
                    + "FROM " + S + ".seed_mes_work_order_software s WHERE s.tenant_id = w.tenant_id AND s.plant_cd = w.plant_cd AND s.wo_no = w.wo_no)::text "
                    + "AS \"SW_ITEMS\" FROM " + S + ".seed_mes_work_order w"),
            new Table("mes.quality-inspection", false, "SELECT q.seq, q.inspection_id AS \"INSPECTION_ID\", q.plant_cd AS \"PLANT_CD\", q.wo_no AS \"WO_NO\", "
                    + "q.station_id AS \"STATION_ID\", q.result_cd AS \"RESULT_CD\", q.vin AS \"VIN\", q.insp_ts AS \"INSP_TS\", (SELECT json_agg(json_build_object("
                    + "'DEFECT_CD', d.defect_cd, 'SEVERITY_CD', d.severity_cd) ORDER BY d.defect_cd) FROM " + S + ".seed_mes_inspection_defect d "
                    + "WHERE d.tenant_id = q.tenant_id AND d.plant_cd = q.plant_cd AND d.inspection_id = q.inspection_id)::text AS \"DEFECTS\" "
                    + "FROM " + S + ".seed_mes_quality_inspection q"));
    private static final List<String> CHILD_COLUMNS = List.of("ITEMS", "SW_ITEMS", "DEFECTS");
    private final TenantTransactions tx;
    private int batchSize = 100;
    private String erpSource = "FICTIONAL-ERP-01";
    private String mesSource = "FICTIONAL-MES-01";
    public SampleConnector(DataSource dataSource) {
        this.tx = new TenantTransactions(dataSource);
    }
    @Override
    public String kind() {
        return "sample";
    }
    @Override
    public String name() {
        return NAME;
    }
    @Override
    public boolean sourceProvidesVersions() {
        return false;
    }
    @Override
    public boolean needsCredential() {
        return false;
    }
    @Override
    public void configure(Map<String, String> settings) {
        batchSize = Integer.parseInt(settings.getOrDefault("batch-size", "100"));
        if (batchSize < 1 || batchSize > 1000) {
            throw new IllegalArgumentException("batch-size must be 1 to 1000");
        }
        erpSource = settings.getOrDefault("erp-source-system", erpSource);
        mesSource = settings.getOrDefault("mes-source-system", mesSource);
    }
    @Override
    public void testConnection(ConnectorCredential credential) {
        // the seed tables are in the context's own database
    }
    @Override
    public Batch extract(String tenantId, ConnectorCredential credential, String checkpoint) throws ConnectionFailure {
        int table = 0;
        long after = 0;
        if (checkpoint != null) {
            String[] parts = checkpoint.split(":", 2);
            table = Integer.parseInt(parts[0]);
            after = parts[1].isEmpty() ? 0 : Long.parseLong(parts[1]);
        }
        try {
            for (; table < TABLES.size(); table++, after = 0) {
                Table t = TABLES.get(table);
                long from = after;
                List<Object[]> page = tx.inTenant(tenantId, c -> read(c, t, from));
                if (!page.isEmpty()) {
                    List<LegacyRecord> records = new ArrayList<>();
                    for (Object[] row : page) {
                        records.add((LegacyRecord) row[1]);
                    }
                    long last = (Long) page.get(page.size() - 1)[0];
                    return new Batch(records, table + ":" + last, false);
                }
            }
        } catch (SQLException e) {
            throw new ConnectionFailure("the seed source could not be read (" + e.getSQLState() + ")");
        }
        return new Batch(List.of(), "0:", true);
    }
    private List<Object[]> read(Connection c, Table t, long after) throws SQLException {
        List<Object[]> out = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement(t.sql() + " WHERE seq > ? ORDER BY seq LIMIT ?")) {
            ps.setLong(1, after);
            ps.setInt(2, batchSize);
            try (ResultSet rs = ps.executeQuery()) {
                ResultSetMetaData meta = rs.getMetaData();
                while (rs.next()) {
                    Map<String, Object> columns = new LinkedHashMap<>();
                    for (int i = 2; i <= meta.getColumnCount(); i++) {
                        String name = meta.getColumnLabel(i);
                        String value = rs.getString(i);
                        columns.put(name, CHILD_COLUMNS.contains(name) && value != null ? JSON.readValue(value, ITEMS) : value);
                    }
                    out.add(new Object[] {rs.getLong(1), LegacyRecord.of(t.erp() ? erpSource : mesSource, t.kind(), columns)});
                }
            }
        }
        return out;
    }
}
