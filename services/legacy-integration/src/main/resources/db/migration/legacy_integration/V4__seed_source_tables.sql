-- FICTIONAL seed source tables of the Sample_Connector (task 7.3a; Req 3.6, 26.x; decided by the user on 2026-12-08). ALL DATA IS
-- FICTIONAL: no row describes a real automaker, part, supplier, plant, vehicle, or VIN.
-- They stand in for a legacy ERP and MES database: legacy column names (the ones the Anti_Corruption_Layer mappers read), legacy codes,
-- legacy date formats. They are source data, not the context's own state: only the Sample_Connector reads them, and every record
-- leaves the context only after the ACL has translated it into one of the four ERP and MES topics. Each table carries tenant_id with
-- forced row-level security, and `seq` is the read order (the connector's checkpoint).
CREATE TABLE legacy_integration.seed_erp_material (
    seq         integer GENERATED ALWAYS AS IDENTITY UNIQUE,
    tenant_id   uuid NOT NULL,
    material_no text NOT NULL,
    plant_cd    text NOT NULL,
    mat_desc    text,
    hw_rev      text,
    valid_from  text,
    chg_type    text NOT NULL,
    chg_ts      text NOT NULL,
    PRIMARY KEY (tenant_id, material_no, plant_cd)
);
CREATE TABLE legacy_integration.seed_erp_vendor (
    seq         integer GENERATED ALWAYS AS IDENTITY UNIQUE,
    tenant_id   uuid NOT NULL,
    vendor_no   text NOT NULL,
    company_cd  text NOT NULL,
    vendor_name text,
    chg_type    text NOT NULL,
    chg_ts      text NOT NULL,
    PRIMARY KEY (tenant_id, vendor_no, company_cd)
);
CREATE TABLE legacy_integration.seed_erp_purchase_order (
    seq       integer GENERATED ALWAYS AS IDENTITY UNIQUE,
    tenant_id uuid NOT NULL,
    po_no     text NOT NULL,
    vendor_no text NOT NULL,
    po_status text NOT NULL,
    chg_ts    text NOT NULL,
    PRIMARY KEY (tenant_id, po_no)
);
CREATE TABLE legacy_integration.seed_erp_purchase_order_item (
    tenant_id   uuid    NOT NULL,
    po_no       text    NOT NULL,
    pos_no      integer NOT NULL,
    material_no text    NOT NULL,
    batch_no    text,
    qty_ord     integer NOT NULL,
    qty_dlv     integer NOT NULL,
    PRIMARY KEY (tenant_id, po_no, pos_no),
    FOREIGN KEY (tenant_id, po_no) REFERENCES legacy_integration.seed_erp_purchase_order (tenant_id, po_no)
);
CREATE TABLE legacy_integration.seed_mes_work_order (
    seq       integer GENERATED ALWAYS AS IDENTITY UNIQUE,
    tenant_id uuid NOT NULL,
    plant_cd  text NOT NULL,
    wo_no     text NOT NULL,
    vin       text NOT NULL,
    wo_status text NOT NULL,
    rep_ts    text NOT NULL,
    PRIMARY KEY (tenant_id, plant_cd, wo_no)
);
CREATE TABLE legacy_integration.seed_mes_work_order_software (
    tenant_id uuid NOT NULL,
    plant_cd  text NOT NULL,
    wo_no     text NOT NULL,
    ecu_id    text NOT NULL,
    fw_ver    text NOT NULL,
    cal_id    text NOT NULL,
    PRIMARY KEY (tenant_id, plant_cd, wo_no, ecu_id),
    FOREIGN KEY (tenant_id, plant_cd, wo_no) REFERENCES legacy_integration.seed_mes_work_order (tenant_id, plant_cd, wo_no)
);
CREATE TABLE legacy_integration.seed_mes_quality_inspection (
    seq           integer GENERATED ALWAYS AS IDENTITY UNIQUE,
    tenant_id     uuid NOT NULL,
    plant_cd      text NOT NULL,
    inspection_id text NOT NULL,
    wo_no         text NOT NULL,
    station_id    text NOT NULL,
    result_cd     text NOT NULL,
    vin           text,
    insp_ts       text NOT NULL,
    PRIMARY KEY (tenant_id, plant_cd, inspection_id)
);
CREATE TABLE legacy_integration.seed_mes_inspection_defect (
    tenant_id     uuid NOT NULL,
    plant_cd      text NOT NULL,
    inspection_id text NOT NULL,
    defect_cd     text NOT NULL,
    severity_cd   text NOT NULL,
    PRIMARY KEY (tenant_id, plant_cd, inspection_id, defect_cd),
    FOREIGN KEY (tenant_id, plant_cd, inspection_id) REFERENCES legacy_integration.seed_mes_quality_inspection (tenant_id, plant_cd, inspection_id)
);
SELECT platform.enable_tenant_rls('legacy_integration.seed_erp_material');
SELECT platform.enable_tenant_rls('legacy_integration.seed_erp_vendor');
SELECT platform.enable_tenant_rls('legacy_integration.seed_erp_purchase_order');
SELECT platform.enable_tenant_rls('legacy_integration.seed_erp_purchase_order_item');
SELECT platform.enable_tenant_rls('legacy_integration.seed_mes_work_order');
SELECT platform.enable_tenant_rls('legacy_integration.seed_mes_work_order_software');
SELECT platform.enable_tenant_rls('legacy_integration.seed_mes_quality_inspection');
SELECT platform.enable_tenant_rls('legacy_integration.seed_mes_inspection_defect');

-- FICTIONAL rows for the two seed tenants. Each tenant's rows are inserted with app.tenant_id bound to it, so the tenant policy checks
-- them like any other write.
DO $seed$
DECLARE
    t record;
BEGIN
    FOR t IN SELECT * FROM (VALUES
        ('0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d'::uuid, 'A', '1FXCT00000SEED0'),
        ('7f6e5d4c-3b2a-4190-8f7e-6d5c4b3a2910'::uuid, 'B', '2FXCT00000SEED0')) AS s(tenant, tag, vin)
    LOOP
        PERFORM set_config('app.tenant_id', t.tenant::text, true);
        INSERT INTO legacy_integration.seed_erp_material (tenant_id, material_no, plant_cd, mat_desc, hw_rev, valid_from, chg_type, chg_ts) VALUES
            (t.tenant, 'FICT-MAT-' || t.tag || '100', 'FICT-PL01', 'FICTIONAL ECU housing', 'A1', '20261101', 'I', '2026-11-01 08:00:00'),
            (t.tenant, 'FICT-MAT-' || t.tag || '200', 'FICT-PL01', 'FICTIONAL sensor bracket', 'B2', '20261101', 'U', '2026-11-02 08:00:00'),
            (t.tenant, 'FICT-MAT-' || t.tag || '300', 'FICT-PL02', 'FICTIONAL wiring loom', NULL, NULL, 'I', '2026-11-03 08:00:00');
        INSERT INTO legacy_integration.seed_erp_vendor (tenant_id, vendor_no, company_cd, vendor_name, chg_type, chg_ts) VALUES
            (t.tenant, 'FICT-VEN-' || t.tag || '10', 'FICT-C100', 'FICTIONAL Supplier One', 'I', '2026-11-01 09:00:00'),
            (t.tenant, 'FICT-VEN-' || t.tag || '20', 'FICT-C100', 'FICTIONAL Supplier Two', 'U', '2026-11-02 09:00:00');
        INSERT INTO legacy_integration.seed_erp_purchase_order (tenant_id, po_no, vendor_no, po_status, chg_ts) VALUES
            (t.tenant, 'FICT-PO-' || t.tag || '4711', 'FICT-VEN-' || t.tag || '10', 'CF', '2026-11-04 10:00:00'),
            (t.tenant, 'FICT-PO-' || t.tag || '4712', 'FICT-VEN-' || t.tag || '20', 'PD', '2026-11-05 10:00:00');
        INSERT INTO legacy_integration.seed_erp_purchase_order_item (tenant_id, po_no, pos_no, material_no, batch_no, qty_ord, qty_dlv) VALUES
            (t.tenant, 'FICT-PO-' || t.tag || '4711', 10, 'FICT-MAT-' || t.tag || '100', 'FICT-BATCH-' || t.tag || '01', 50, 0),
            (t.tenant, 'FICT-PO-' || t.tag || '4711', 20, 'FICT-MAT-' || t.tag || '200', NULL, 20, 0),
            (t.tenant, 'FICT-PO-' || t.tag || '4712', 10, 'FICT-MAT-' || t.tag || '300', 'FICT-BATCH-' || t.tag || '02', 10, 4);
        INSERT INTO legacy_integration.seed_mes_work_order (tenant_id, plant_cd, wo_no, vin, wo_status, rep_ts) VALUES
            (t.tenant, 'FICT-PL01', 'FICT-WO-' || t.tag || '9001', t.vin || '01', 'INP', '2026-11-06 11:00:00'),
            (t.tenant, 'FICT-PL01', 'FICT-WO-' || t.tag || '9002', t.vin || '02', 'CMP', '2026-11-07 11:00:00');
        INSERT INTO legacy_integration.seed_mes_work_order_software (tenant_id, plant_cd, wo_no, ecu_id, fw_ver, cal_id) VALUES
            (t.tenant, 'FICT-PL01', 'FICT-WO-' || t.tag || '9001', 'FICT-ECU-' || t.tag || '-BCM', '1.4.0', 'FICT-CAL-' || t.tag || '-BCM-7'),
            (t.tenant, 'FICT-PL01', 'FICT-WO-' || t.tag || '9001', 'FICT-ECU-' || t.tag || '-GW', '3.0.2', 'FICT-CAL-' || t.tag || '-GW-2'),
            (t.tenant, 'FICT-PL01', 'FICT-WO-' || t.tag || '9002', 'FICT-ECU-' || t.tag || '-BCM', '1.5.0', 'FICT-CAL-' || t.tag || '-BCM-8');
        INSERT INTO legacy_integration.seed_mes_quality_inspection (tenant_id, plant_cd, inspection_id, wo_no, station_id, result_cd, vin, insp_ts) VALUES
            (t.tenant, 'FICT-PL01', 'FICT-INS-' || t.tag || '501', 'FICT-WO-' || t.tag || '9001', 'FICT-ST-04', 'P', t.vin || '01', '2026-11-06 12:00:00'),
            (t.tenant, 'FICT-PL01', 'FICT-INS-' || t.tag || '502', 'FICT-WO-' || t.tag || '9002', 'FICT-ST-07', 'F', NULL, '2026-11-07 12:00:00');
        INSERT INTO legacy_integration.seed_mes_inspection_defect (tenant_id, plant_cd, inspection_id, defect_cd, severity_cd) VALUES
            (t.tenant, 'FICT-PL01', 'FICT-INS-' || t.tag || '502', 'FICT-D-17', '2'),
            (t.tenant, 'FICT-PL01', 'FICT-INS-' || t.tag || '502', 'FICT-D-23', '1');
    END LOOP;
END
$seed$;
