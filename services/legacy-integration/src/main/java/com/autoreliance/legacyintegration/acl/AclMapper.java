package com.autoreliance.legacyintegration.acl;
import com.autoreliance.legacyintegration.connector.LegacyRecord;
import java.util.List;
import java.util.Set;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;
/**
 * One Anti_Corruption_Layer mapper (task 7.2a): translates the legacy records of the kinds it accepts into the stable payload of exactly one
 * ERP or MES topic, and names the source columns its naturalKey is built from (the composition in the topic contract). The payload holds
 * only contract fields: a legacy column the mapper does not read is dropped, never forwarded. Each mapper builds its own payload; no
 * payload code is shared between topics.
 */
public interface AclMapper {
    JsonMapper JSON = JsonMapper.builder().build();
    /** The topic (equal to the eventType) of every payload this mapper builds. */
    String topic();
    /** The legacy record kinds this mapper accepts, for example {@code erp.material}. */
    Set<String> kinds();
    /** Translates one record; throws {@link RecordRejected} with a stable reason when it cannot. */
    Mapped map(LegacyRecord record) throws RecordRejected;
    /** The contract payload and the naturalKey segments after the source system (trimmed by Keys.naturalKey, which rejects an empty one). */
    record Mapped(String topic, ObjectNode payload, List<String> keySegments) {
        public Mapped {
            keySegments = List.copyOf(keySegments);
        }
    }
}
