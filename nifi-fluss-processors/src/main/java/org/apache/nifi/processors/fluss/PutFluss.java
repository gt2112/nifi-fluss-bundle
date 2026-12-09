package org.apache.nifi.processors.fluss;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.ConnectionFactory;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.writer.AppendWriter;
import org.apache.fluss.client.table.writer.TableWriter;
import org.apache.fluss.client.table.writer.UpsertWriter;
import org.apache.fluss.config.Configuration;
import org.apache.fluss.metadata.Schema;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.row.BinaryString;
import org.apache.fluss.row.Decimal;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.TimestampLtz;
import org.apache.fluss.row.TimestampNtz;
import org.apache.fluss.types.DataType;
import org.apache.fluss.types.DecimalType;

//import org.apache.fluss.types.DataTypes;
import org.apache.nifi.annotation.behavior.InputRequirement;
import org.apache.nifi.annotation.behavior.InputRequirement.Requirement;
import org.apache.nifi.annotation.behavior.SupportsBatching;
import org.apache.nifi.annotation.documentation.CapabilityDescription;
import org.apache.nifi.annotation.documentation.Tags;
import org.apache.nifi.annotation.lifecycle.OnScheduled;
import org.apache.nifi.annotation.lifecycle.OnStopped;
import org.apache.nifi.components.PropertyDescriptor;
import org.apache.nifi.expression.ExpressionLanguageScope;
import org.apache.nifi.flowfile.FlowFile;
import org.apache.nifi.processor.AbstractProcessor;
import org.apache.nifi.processor.ProcessContext;
import org.apache.nifi.processor.ProcessSession;
import org.apache.nifi.processor.Relationship;
import org.apache.nifi.processor.exception.ProcessException;
import org.apache.nifi.processor.util.StandardValidators;
import org.apache.nifi.serialization.RecordReader;
import org.apache.nifi.serialization.RecordReaderFactory;
import org.apache.nifi.serialization.record.Record;

import java.io.InputStream;
import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.List;
import java.util.Set;


@SupportsBatching
@InputRequirement(Requirement.INPUT_REQUIRED)
@Tags({"fluss", "streaming", "lakehouse", "upsert", "append", "record", "put"})
@CapabilityDescription("Reads records from incoming FlowFiles using a configured RecordReader and writes them to an Apache Fluss table "
        + "(automatically using UpsertWriter for Primary Key tables and AppendWriter for Log tables).")
public class PutFluss extends AbstractProcessor {

    public static final PropertyDescriptor BOOTSTRAP_SERVERS = new PropertyDescriptor.Builder()
            .name("Bootstrap Servers")
            .description("Comma-separated list of host:port pairs for the Apache Fluss Coordinator Servers (e.g., node1:9123).")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.ENVIRONMENT)
            .build();

    public static final PropertyDescriptor DATABASE_NAME = new PropertyDescriptor.Builder()
            .name("Database Name")
            .description("The name of the target Apache Fluss database.")
            .required(true)
            .defaultValue("fluss")
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .build();

    public static final PropertyDescriptor TABLE_NAME = new PropertyDescriptor.Builder()
            .name("Table Name")
            .description("The name of the target Apache Fluss table.")
            .required(true)
            .addValidator(StandardValidators.NON_EMPTY_VALIDATOR)
            .expressionLanguageSupported(ExpressionLanguageScope.FLOWFILE_ATTRIBUTES)
            .build();

    public static final PropertyDescriptor RECORD_READER = new PropertyDescriptor.Builder()
            .name("Record Reader")
            .description("Specifies the Controller Service to use for parsing incoming FlowFile data into records.")
            .identifiesControllerService(RecordReaderFactory.class)
            .required(true)
            .build();

    public static final Relationship REL_SUCCESS = new Relationship.Builder()
            .name("success")
            .description("FlowFiles that are successfully written and flushed to Apache Fluss are routed to this relationship.")
            .build();

    public static final Relationship REL_FAILURE = new Relationship.Builder()
            .name("failure")
            .description("FlowFiles that fail to parse or fail to write to Apache Fluss are routed to this relationship.")
            .build();

    private static final List<PropertyDescriptor> PROPERTY_DESCRIPTORS = List.of(
            BOOTSTRAP_SERVERS,
            DATABASE_NAME,
            TABLE_NAME,
            RECORD_READER
    );

    private static final Set<Relationship> RELATIONSHIPS = Set.of(
            REL_SUCCESS,
            REL_FAILURE
    );

    private volatile Connection flussConnection;

    @Override
    protected List<PropertyDescriptor> getSupportedPropertyDescriptors() {
        return PROPERTY_DESCRIPTORS;
    }

    @Override
    public Set<Relationship> getRelationships() {
        return RELATIONSHIPS;
    }

    @OnScheduled
    public void onScheduled(final ProcessContext context) {
        final String bootstrapServers = context.getProperty(BOOTSTRAP_SERVERS).evaluateAttributeExpressions().getValue();
        final Configuration conf = new Configuration();
        conf.setString("bootstrap.servers", bootstrapServers);
        this.flussConnection = ConnectionFactory.createConnection(conf);
        getLogger().info("Initialized Apache Fluss connection to {}", bootstrapServers);
    }

    @OnStopped
    public void onStopped() {
        if (flussConnection != null) {
            try {
                flussConnection.close();
                getLogger().info("Closed Apache Fluss connection");
            } catch (Exception e) {
                getLogger().warn("Error while closing Apache Fluss connection", e);
            } finally {
                flussConnection = null;
            }
        }
    }

    @Override
    public void onTrigger(final ProcessContext context, final ProcessSession session) throws ProcessException {
        FlowFile flowFile = session.get();
        if (flowFile == null) {
            return;
        }

        final String database = context.getProperty(DATABASE_NAME).evaluateAttributeExpressions(flowFile).getValue();
        final String tableName = context.getProperty(TABLE_NAME).evaluateAttributeExpressions(flowFile).getValue();
        final TablePath tablePath = TablePath.of(database, tableName);
        final RecordReaderFactory readerFactory = context.getProperty(RECORD_READER).asControllerService(RecordReaderFactory.class);

        long recordCount = 0L;

        try (Admin admin = flussConnection.getAdmin();
             Table table = flussConnection.getTable(tablePath);
             InputStream in = session.read(flowFile);
             RecordReader reader = readerFactory.createRecordReader(flowFile, in, getLogger())) {

            final TableInfo tableInfo = admin.getTableInfo(tablePath).get();
            final List<Schema.Column> flussFields = tableInfo.getSchema().getColumns();
            final boolean isPrimaryKeyTable = tableInfo.hasPrimaryKey();

            final TableWriter writer = isPrimaryKeyTable
                    ? table.newUpsert().createWriter()
                    : table.newAppend().createWriter();

            Record record;
            while ((record = reader.nextRecord()) != null) {
                final GenericRow row = convertRecordToGenericRow(record, flussFields);
                if (isPrimaryKeyTable) {
                    ((UpsertWriter) writer).upsert(row);
                } else {
                    ((AppendWriter) writer).append(row);
                }
                recordCount++;
            }

            writer.flush();

            flowFile = session.putAttribute(flowFile, "fluss.record.count", String.valueOf(recordCount));
            flowFile = session.putAttribute(flowFile, "fluss.table", tablePath.toString());
            session.getProvenanceReporter().send(flowFile, "fluss://" + tablePath);
            session.transfer(flowFile, REL_SUCCESS);

        } catch (Exception e) {
            getLogger().error("Failed to write FlowFile {} to Fluss table {}", flowFile, tablePath, e);
            flowFile = session.putAttribute(flowFile, "fluss.error.message", e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName());
            session.transfer(flowFile, REL_FAILURE);
        }
    }

    private GenericRow convertRecordToGenericRow(final Record record, final List<Schema.Column> flussFields) {
        final GenericRow row = new GenericRow(flussFields.size());

        for (int i = 0; i < flussFields.size(); i++) {
            final Schema.Column column = flussFields.get(i);
            final String fieldName = column.getName();
            final Object rawValue = record.getValue(fieldName);

            if (rawValue == null) {
                row.setField(i, null);
            } else {
                row.setField(i, convertValue(rawValue, column.getDataType()));
            }
        }
        return row;
    }

    private Object convertValue(final Object value, final DataType targetType) {
        return switch (targetType.getTypeRoot()) {
            case CHAR, STRING -> BinaryString.fromString(value.toString());
            case BOOLEAN -> (value instanceof Boolean b) ? b : Boolean.parseBoolean(value.toString());
            case TINYINT -> (value instanceof Number n) ? n.byteValue() : Byte.parseByte(value.toString());
            case SMALLINT -> (value instanceof Number n) ? n.shortValue() : Short.parseShort(value.toString());
            case INTEGER -> (value instanceof Number n) ? n.intValue() : Integer.parseInt(value.toString());
            case BIGINT -> (value instanceof Number n) ? n.longValue() : Long.parseLong(value.toString());
            case FLOAT -> (value instanceof Number n) ? n.floatValue() : Float.parseFloat(value.toString());
            case DOUBLE -> (value instanceof Number n) ? n.doubleValue() : Double.parseDouble(value.toString());
            case DECIMAL -> {
                final DecimalType dt = (DecimalType) targetType;
                final BigDecimal bd = (value instanceof BigDecimal b) ? b : new BigDecimal(value.toString());
                yield Decimal.fromBigDecimal(bd, dt.getPrecision(), dt.getScale());
            }
            case DATE -> {
                if (value instanceof LocalDate ld) {
                    yield (int) ld.toEpochDay();
                } else if (value instanceof java.sql.Date sd) {
                    yield (int) sd.toLocalDate().toEpochDay();
                }
                yield (int) LocalDate.parse(value.toString()).toEpochDay();
            }
            case TIME_WITHOUT_TIME_ZONE -> {
                if (value instanceof LocalTime lt) {
                    yield (int) (lt.toNanoOfDay() / 1_000_000L);
                }
                yield (int) (LocalTime.parse(value.toString()).toNanoOfDay() / 1_000_000L);
            }
            case TIMESTAMP_WITHOUT_TIME_ZONE -> {
                if (value instanceof LocalDateTime ldt) {
                    yield TimestampNtz.fromLocalDateTime(ldt);
                } else if (value instanceof Timestamp ts) {
                    yield TimestampNtz.fromLocalDateTime(ts.toLocalDateTime());
                }
                yield TimestampNtz.fromLocalDateTime(LocalDateTime.parse(value.toString()));
            }
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> {
                if (value instanceof Instant inst) {
                    yield TimestampLtz.fromInstant(inst);
                } else if (value instanceof Timestamp ts) {
                    yield TimestampLtz.fromInstant(ts.toInstant());
                }
                yield TimestampLtz.fromInstant(Instant.parse(value.toString()));
            }
            case BINARY, BYTES -> (value instanceof byte[] bytes) ? bytes : value.toString().getBytes();
            default -> throw new IllegalArgumentException("Unsupported Fluss column data type: " + targetType);
        };
    }
}