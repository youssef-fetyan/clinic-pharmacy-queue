// Apache NiFi ExecuteGroovyScript — Pharmacy Domain ETL Validator, Normalizer & Enricher
//
// Enforces database/events.md Section 5 and database/init/01_schema.sql column bounds
// for `pharmacy-events-raw` -> `pharmacy-events-clean` (invalid -> REL_FAILURE / pharmacy-events-dlq):
//   - Strict JSON object parsing and string whitespace trimming
//   - UUID validation + lowercase normalization for `event_id`
//   - Pharmacy-only `event_type` allowlist (`RX_RECEIVED`, `DISPENSE_START`, `DISPENSED`)
//   - Strict ISO-8601 (with timezone) parsing + canonical UTC ms `event_time`
//   - Per-event required identifiers, positive integer `item_count`, enums, and optional defaults
//   - PostgreSQL VARCHAR(N) max-length enforcement across all pharmacy schema columns
//   - Authoritative UTC ms `ingested_at` enrichment (overwriting any spoofed value)
//   - Strict canonical Kafka partition key enforcement (`prescription_id`)

import groovy.json.JsonOutput
import groovy.json.JsonParserType
import groovy.json.JsonSlurper
import org.apache.nifi.processor.io.InputStreamCallback
import org.apache.nifi.processor.io.OutputStreamCallback

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import java.time.format.ResolverStyle
import java.util.Locale
import java.util.regex.Pattern

final String DOMAIN = 'pharmacy'
final Set<String> ALLOWED_TYPES = ['RX_RECEIVED', 'DISPENSE_START', 'DISPENSED'] as Set
final Set<String> VALID_PRIORITIES = ['NORMAL', 'URGENT', 'CRITICAL'] as Set
final Pattern UUID_PATTERN = Pattern.compile('^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$')
final DateTimeFormatter STRICT_ISO_PARSER = DateTimeFormatter.ISO_OFFSET_DATE_TIME.withResolverStyle(ResolverStyle.STRICT)
final DateTimeFormatter UTC_MILLIS_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC)

// Matches PostgreSQL VARCHAR(N) column limits in database/init/01_schema.sql
final Map<String, Integer> MAX_LENGTHS = [
    event_type      : 32,
    prescription_id : 64,
    patient_id      : 64,
    visit_id        : 64,
    department      : 64,
    counter_id      : 64,
    pharmacist_id   : 64,
    priority        : 16,
]

def ff = session.get()
if (ff == null) {
    return
}

Map<String, Object> record = null

def reject = { String reason ->
    Map<String, String> attrs = [
        'event.domain'     : DOMAIN,
        'validation.status': 'invalid',
        'validation.reason': reason,
    ]
    if (record != null) {
        Object eid = record['event_id']
        if (eid instanceof String && !((String) eid).isEmpty()) {
            String s = (String) eid
            attrs['event_id'] = s.length() > 64 ? s.substring(0, 64) : s
        }
    }
    ff = session.putAllAttributes(ff, attrs)
    session.transfer(ff, REL_FAILURE)
}

String rawText = null
session.read(ff, { InputStream inputStream ->
    rawText = new String(inputStream.readAllBytes(), StandardCharsets.UTF_8)
} as InputStreamCallback)

if (rawText == null || rawText.trim().isEmpty()) {
    reject('empty_payload')
    return
}

Object parsed
try {
    def slurper = new JsonSlurper().setType(JsonParserType.CHARACTER_SOURCE)
    parsed = slurper.parseText(rawText)
} catch (Throwable t) {
    reject('malformed_json')
    return
}

if (!(parsed instanceof Map)) {
    reject('json_not_object')
    return
}

record = new LinkedHashMap<>()
((Map) parsed).each { k, v ->
    String key = String.valueOf(k)
    if (v instanceof String) {
        record[key] = ((String) v).trim()
    } else {
        record[key] = v
    }
}

// 1. Validate & normalize event_id (UUID -> lowercase)
Object rawEventId = record['event_id']
if (!(rawEventId instanceof String) || ((String) rawEventId).isEmpty() || !UUID_PATTERN.matcher((String) rawEventId).matches()) {
    reject('invalid_event_id')
    return
}
record['event_id'] = ((String) rawEventId).toLowerCase(Locale.ROOT)

// 2. Validate & normalize event_type (pharmacy-scoped -> UPPERCASE)
Object rawEventType = record['event_type']
if (!(rawEventType instanceof String) || ((String) rawEventType).isEmpty()) {
    reject('missing_event_type')
    return
}
String eventType = ((String) rawEventType).toUpperCase(Locale.ROOT)
if (!ALLOWED_TYPES.contains(eventType)) {
    reject('invalid_or_cross_domain_event_type:' + eventType)
    return
}
record['event_type'] = eventType

// 3. Validate & normalize event_time (ISO-8601 with tz -> canonical UTC millis)
Object rawEventTime = record['event_time']
if (!(rawEventTime instanceof String) || ((String) rawEventTime).isEmpty()) {
    reject('missing_event_time')
    return
}
try {
    OffsetDateTime odt = OffsetDateTime.parse((String) rawEventTime, STRICT_ISO_PARSER)
    Instant inst = odt.toInstant()
    record['event_time'] = UTC_MILLIS_FMT.format(inst)
} catch (Throwable t) {
    reject('invalid_event_time')
    return
}

def hasNonBlankString = { String field ->
    Object val = record[field]
    return (val instanceof String) && !((String) val).isEmpty()
}

def validOptionalStringOrNull = { String field ->
    Object val = record[field]
    return val == null || (val instanceof String)
}

def parsePositiveInt = { Object val ->
    if (val == null || val instanceof Boolean || !(val instanceof Number)) {
        return null
    }
    if (val instanceof BigDecimal) {
        BigDecimal bd = (BigDecimal) val
        if (bd.stripTrailingZeros().scale() > 0) {
            return null
        }
        long lv = bd.longValueExact()
        return (lv >= 1L && lv <= (long) Integer.MAX_VALUE) ? Integer.valueOf((int) lv) : null
    }
    if (val instanceof Float || val instanceof Double) {
        double dv = ((Number) val).doubleValue()
        if (Double.isNaN(dv) || Double.isInfinite(dv) || dv != Math.floor(dv)) {
            return null
        }
        long lv = (long) dv
        return (lv >= 1L && lv <= (long) Integer.MAX_VALUE) ? Integer.valueOf((int) lv) : null
    }
    long lv = ((Number) val).longValue()
    return (lv >= 1L && lv <= (long) Integer.MAX_VALUE) ? Integer.valueOf((int) lv) : null
}

// 4. Per-event-type schema validation, enum normalization & optional defaults
String derivedKey = null

if (eventType == 'RX_RECEIVED') {
    for (String reqField : ['prescription_id', 'patient_id', 'visit_id', 'counter_id']) {
        if (!hasNonBlankString(reqField)) {
            reject('missing_required_field:' + reqField)
            return
        }
    }
    Integer itemCount = parsePositiveInt(record['item_count'])
    if (itemCount == null) {
        reject('invalid_item_count:' + String.valueOf(record['item_count']))
        return
    }
    record['item_count'] = itemCount
    if (!validOptionalStringOrNull('department')) {
        reject('invalid_field_type:department')
        return
    }
    Object prio = record['priority']
    if (prio == null || (prio instanceof String && ((String) prio).isEmpty())) {
        record['priority'] = 'NORMAL'
    } else if (prio instanceof String) {
        String normPrio = ((String) prio).toUpperCase(Locale.ROOT)
        if (!VALID_PRIORITIES.contains(normPrio)) {
            reject('invalid_priority:' + normPrio)
            return
        }
        record['priority'] = normPrio
    } else {
        reject('invalid_field_type:priority')
        return
    }
    derivedKey = (String) record['prescription_id']

} else if (eventType == 'DISPENSE_START') {
    for (String reqField : ['prescription_id', 'patient_id', 'visit_id', 'counter_id']) {
        if (!hasNonBlankString(reqField)) {
            reject('missing_required_field:' + reqField)
            return
        }
    }
    for (String optField : ['pharmacist_id', 'department']) {
        if (!validOptionalStringOrNull(optField)) {
            reject('invalid_field_type:' + optField)
            return
        }
    }
    derivedKey = (String) record['prescription_id']

} else if (eventType == 'DISPENSED') {
    for (String reqField : ['prescription_id', 'patient_id', 'visit_id', 'counter_id']) {
        if (!hasNonBlankString(reqField)) {
            reject('missing_required_field:' + reqField)
            return
        }
    }
    for (String optField : ['pharmacist_id', 'department']) {
        if (!validOptionalStringOrNull(optField)) {
            reject('invalid_field_type:' + optField)
            return
        }
    }
    if (record.containsKey('item_count') && record['item_count'] != null) {
        Integer itemCount = parsePositiveInt(record['item_count'])
        if (itemCount == null) {
            reject('invalid_item_count:' + String.valueOf(record['item_count']))
            return
        }
        record['item_count'] = itemCount
    }
    derivedKey = (String) record['prescription_id']
}

// 5. Enforce PostgreSQL VARCHAR(N) column-length & type bounds across all pharmacy schema fields
for (Map.Entry<String, Integer> entry : MAX_LENGTHS.entrySet()) {
    String field = entry.key
    int maxLen = entry.value.intValue()
    Object val = record[field]
    if (val != null) {
        if (!(val instanceof String)) {
            reject('invalid_field_type:' + field)
            return
        }
        if (((String) val).length() > maxLen) {
            reject('field_too_long:' + field + ':max_' + maxLen)
            return
        }
    }
}
if (record.containsKey('item_count') && record['item_count'] != null) {
    Integer itemCount = parsePositiveInt(record['item_count'])
    if (itemCount == null) {
        reject('invalid_item_count:' + String.valueOf(record['item_count']))
        return
    }
    record['item_count'] = itemCount
}

// 6. Enforce canonical Kafka partition key (never pass through arbitrary/corrupted incoming kafka.key)
if (derivedKey == null || derivedKey.isEmpty()) {
    reject('missing_partition_key')
    return
}

// 7. Enrich directly with authoritative UTC millisecond ingested_at (overwriting any spoofed value)
record['ingested_at'] = UTC_MILLIS_FMT.format(Instant.now())

String normalizedJson = JsonOutput.toJson(record)
byte[] outBytes = normalizedJson.getBytes(StandardCharsets.UTF_8)

ff = session.write(ff, { OutputStream outputStream ->
    outputStream.write(outBytes)
} as OutputStreamCallback)

ff = session.putAllAttributes(ff, [
    'kafka.key'        : derivedKey,
    'mime.type'        : 'application/json',
    'event.domain'     : DOMAIN,
    'event.type'       : eventType,
    'event_id'         : (String) record['event_id'],
    'validation.status': 'valid',
])
session.transfer(ff, REL_SUCCESS)
