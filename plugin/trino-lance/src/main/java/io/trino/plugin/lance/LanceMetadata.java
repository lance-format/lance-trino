/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.lance;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.airlift.json.JsonCodec;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.units.Duration;
import io.trino.plugin.base.classloader.ClassLoaderSafeSystemTable;
import io.trino.plugin.lance.procedure.LanceProcedureHandle;
import io.trino.plugin.lance.procedure.LanceTableExecuteHandle;
import io.trino.plugin.lance.procedure.LanceTableProcedureId;
import io.trino.plugin.lance.procedure.LanceVacuumHandle;
import io.trino.plugin.lance.procedure.LanceVacuumTableProcedure;
import io.trino.plugin.lance.ptf.LanceFullTextSearchFunction;
import io.trino.plugin.lance.ptf.LanceFullTextSearchFunction.LanceFullTextSearchFunctionHandle;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ColumnPosition;
import io.trino.spi.connector.ConnectorAccessControl;
import io.trino.spi.connector.ConnectorInsertTableHandle;
import io.trino.spi.connector.ConnectorMergeTableHandle;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorOutputMetadata;
import io.trino.spi.connector.ConnectorOutputTableHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableExecuteHandle;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableLayout;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.LimitApplicationResult;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.RelationColumnsMetadata;
import io.trino.spi.connector.RetryMode;
import io.trino.spi.connector.RowChangeParadigm;
import io.trino.spi.connector.SaveMode;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.SystemTable;
import io.trino.spi.connector.TableFunctionApplicationResult;
import io.trino.spi.connector.TableNotFoundException;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.FieldDereference;
import io.trino.spi.expression.Variable;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.security.TrinoPrincipal;
import io.trino.spi.statistics.ComputedStatistics;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.DateType;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TimestampType;
import io.trino.spi.type.TimestampWithTimeZoneType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.lance.CommitBuilder;
import org.lance.Dataset;
import org.lance.FragmentMetadata;
import org.lance.ManifestSummary;
import org.lance.ReadOptions;
import org.lance.Transaction;
import org.lance.cleanup.CleanupPolicy;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.errors.NamespaceNotFoundException;
import org.lance.namespace.model.CreateNamespaceRequest;
import org.lance.namespace.model.DeclareTableRequest;
import org.lance.namespace.model.DeclareTableResponse;
import org.lance.namespace.model.DescribeTableRequest;
import org.lance.namespace.model.DescribeTableResponse;
import org.lance.namespace.model.DropNamespaceRequest;
import org.lance.namespace.model.DropTableRequest;
import org.lance.namespace.model.ListNamespacesRequest;
import org.lance.namespace.model.ListNamespacesResponse;
import org.lance.namespace.model.ListTablesRequest;
import org.lance.namespace.model.NamespaceExistsRequest;
import org.lance.operation.Append;
import org.lance.operation.Operation;
import org.lance.operation.Overwrite;
import org.lance.operation.Update;
import org.lance.schema.ColumnAlteration;
import org.lance.schema.LanceSchema;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.UnaryOperator;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.plugin.lance.LancePageToArrowConverter.toArrowField;
import static io.trino.plugin.lance.LanceTableNames.isValidLanceTable;
import static io.trino.plugin.lance.LanceTableNames.tableNameFrom;
import static io.trino.plugin.lance.LanceTableNames.tableTypeFrom;
import static io.trino.plugin.lance.RowAddress.LANCE_ROW_ADDRESS;
import static io.trino.spi.StandardErrorCode.ALREADY_EXISTS;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.StandardErrorCode.PROCEDURE_CALL_FAILED;
import static io.trino.spi.StandardErrorCode.TRANSACTION_CONFLICT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.unpackMillisUtc;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;
import static java.util.concurrent.TimeUnit.MICROSECONDS;

public class LanceMetadata
        implements ConnectorMetadata
{
    private static final Logger log = Logger.get(LanceMetadata.class);
    // Longer names make the native schema export unreadable
    static final int MAX_COLUMN_NAME_LENGTH = 32766;
    private static final ConcurrentMap<String, Dataset> transactionDatasets = new ConcurrentHashMap<>();

    private final LanceRuntime runtime;
    private final JsonCodec<LanceCommitTaskData> commitTaskDataCodec;
    private final JsonCodec<LanceMergeCommitData> mergeCommitDataCodec;

    @Inject
    public LanceMetadata(
            LanceRuntime runtime,
            JsonCodec<LanceCommitTaskData> commitTaskDataCodec,
            JsonCodec<LanceMergeCommitData> mergeCommitDataCodec)
    {
        this.runtime = requireNonNull(runtime, "runtime is null");
        this.commitTaskDataCodec = requireNonNull(commitTaskDataCodec, "commitTaskDataCodec is null");
        this.mergeCommitDataCodec = requireNonNull(mergeCommitDataCodec, "mergeCommitDataCodec is null");
    }

    // ===== Schema/Namespace Operations =====

    @Override
    public List<String> listSchemaNames(ConnectorSession session)
    {
        if (runtime.isSingleLevelNs()) {
            return List.of(LanceRuntime.DEFAULT_SCHEMA);
        }

        ListNamespacesRequest request = new ListNamespacesRequest();
        if (runtime.getParentPrefix().isPresent()) {
            request.setId(runtime.getParentPrefix().get());
        }
        ListNamespacesResponse response = getNamespace().listNamespaces(request);
        Set<String> namespaces = response.getNamespaces();
        if (namespaces == null || namespaces.isEmpty()) {
            return Collections.emptyList();
        }
        return namespaces.stream().collect(toImmutableList());
    }

    @Override
    public void createSchema(ConnectorSession session, String schemaName, Map<String, Object> properties, TrinoPrincipal owner)
    {
        checkArgument(properties.isEmpty(), "Can't have properties for schema creation");

        if (runtime.isSingleLevelNs()) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support creating schemas");
        }

        List<String> namespaceId = runtime.trinoSchemaToLanceNamespace(schemaName);
        log.debug("createSchema: creating namespace with id=%s for schema '%s'", namespaceId, schemaName);

        CreateNamespaceRequest request = new CreateNamespaceRequest();
        request.setId(namespaceId);

        getNamespace().createNamespace(request);
    }

    @Override
    public void dropSchema(ConnectorSession session, String schemaName, boolean cascade)
    {
        if (runtime.isSingleLevelNs()) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support dropping schemas");
        }

        if (cascade) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support dropping schemas with CASCADE option");
        }

        List<String> namespaceId = runtime.trinoSchemaToLanceNamespace(schemaName);

        DropNamespaceRequest request = new DropNamespaceRequest();
        request.setId(namespaceId);
        request.setBehavior("Restrict");
        getNamespace().dropNamespace(request);
    }

    // ===== Table Operations =====

    @Override
    public LanceTableHandle getTableHandle(ConnectorSession session, SchemaTableName name,
            Optional<ConnectorTableVersion> startVersion, Optional<ConnectorTableVersion> endVersion)
    {
        if (startVersion.isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "Lance connector does not support start version for time travel");
        }

        Optional<ResolvedTable> existingTable = resolveTable(name);
        if (existingTable.isEmpty()) {
            return null;
        }
        ResolvedTable resolvedTable = existingTable.get();
        String tablePath = resolvedTable.description().getLocation();
        List<String> tableId = resolvedTable.tableId();
        Map<String, String> storageOptions = storageOptionsFrom(resolvedTable.description());
        String userIdentity = session.getUser();

        Long datasetVersion;
        String refName = null;
        String branchName = null;
        String readUri = null;
        if (endVersion.isPresent()) {
            LanceRuntime.ResolvedLanceRef resolved = resolveVersion(session, tablePath, storageOptions, endVersion.get());
            datasetVersion = resolved.version();
            refName = resolved.refName();
            branchName = resolved.branchName();
            readUri = resolved.readUri();
        }
        else {
            datasetVersion = runtime.getLatestVersion(userIdentity, tablePath, storageOptions);
        }

        return new LanceTableHandle(name, tablePath, tableId, storageOptions, datasetVersion, refName, branchName, readUri);
    }

    private LanceRuntime.ResolvedLanceRef resolveVersion(ConnectorSession session, String tablePath,
            Map<String, String> storageOptions, ConnectorTableVersion version)
    {
        String userIdentity = session.getUser();
        Type versionType = version.getVersionType();

        return switch (version.getPointerType()) {
            case TARGET_ID -> resolveTargetIdVersion(tablePath, storageOptions, userIdentity, version, versionType);
            case TEMPORAL -> new LanceRuntime.ResolvedLanceRef(
                    null,
                    resolveTemporalVersion(session, tablePath, storageOptions, userIdentity, version, versionType),
                    null,
                    null);
        };
    }

    private LanceRuntime.ResolvedLanceRef resolveTargetIdVersion(String tablePath, Map<String, String> storageOptions,
            String userIdentity, ConnectorTableVersion version, Type versionType)
    {
        if (versionType instanceof VarcharType) {
            return runtime.resolveNamedRef(
                    userIdentity, tablePath, storageOptions, refName(version.getVersion()));
        }

        long versionNumber;
        if (versionType.equals(BIGINT)) {
            versionNumber = (long) version.getVersion();
        }
        else if (versionType.equals(INTEGER)) {
            versionNumber = ((Number) version.getVersion()).longValue();
        }
        else if (versionType.equals(SMALLINT)) {
            versionNumber = ((Number) version.getVersion()).longValue();
        }
        else if (versionType.equals(TINYINT)) {
            versionNumber = ((Number) version.getVersion()).longValue();
        }
        else {
            throw new TrinoException(NOT_SUPPORTED, "Unsupported type for Lance version: " + versionType.getDisplayName() +
                    ". Only integer types (TINYINT, SMALLINT, INTEGER, BIGINT) and VARCHAR ref names are supported for FOR VERSION AS OF.");
        }

        if (versionNumber <= 0) {
            throw new TrinoException(INVALID_ARGUMENTS, "Lance version number must be positive: " + versionNumber);
        }

        // Verify the version exists
        if (!runtime.versionExists(userIdentity, tablePath, versionNumber, storageOptions)) {
            throw new TrinoException(INVALID_ARGUMENTS, "Lance version does not exist: " + versionNumber);
        }

        return new LanceRuntime.ResolvedLanceRef(null, versionNumber, null, null);
    }

    private static void rejectNamedRefWrite(LanceTableHandle table)
    {
        if (table.getRefName() != null) {
            throw new TrinoException(NOT_SUPPORTED, "Writing to Lance ref '" + table.getRefName() + "' is not supported");
        }
    }

    private static String refName(Object value)
    {
        if (value instanceof Slice slice) {
            return slice.toStringUtf8();
        }
        if (value instanceof String string) {
            return string;
        }
        throw new TrinoException(INVALID_ARGUMENTS, "Lance ref name must be a string");
    }

    private Long resolveTemporalVersion(ConnectorSession session, String tablePath,
            Map<String, String> storageOptions, String userIdentity, ConnectorTableVersion version, Type versionType)
    {
        long timestampMillis = getTimestampMillis(session, version, versionType);

        Optional<Long> resolvedVersion = runtime.getVersionAtTimestamp(
                userIdentity, tablePath, timestampMillis, storageOptions);

        if (resolvedVersion.isEmpty()) {
            throw new TrinoException(INVALID_ARGUMENTS,
                    "No Lance version found at or before timestamp: " + Instant.ofEpochMilli(timestampMillis));
        }

        log.debug("Resolved temporal version for timestamp %s to version %d",
                Instant.ofEpochMilli(timestampMillis), resolvedVersion.get());
        return resolvedVersion.get();
    }

    private long getTimestampMillis(ConnectorSession session, ConnectorTableVersion version, Type versionType)
    {
        if (versionType.equals(DateType.DATE)) {
            // Convert date to start of day in session timezone
            long epochDay = (long) version.getVersion();
            return LocalDate.ofEpochDay(epochDay)
                    .atStartOfDay()
                    .atZone(session.getTimeZoneKey().getZoneId())
                    .toInstant()
                    .toEpochMilli();
        }

        if (versionType instanceof TimestampType timestampType) {
            long epochMicrosUtc = timestampType.isShort()
                    ? (long) version.getVersion()
                    : ((LongTimestamp) version.getVersion()).getEpochMicros();
            long epochMillisUtc = MICROSECONDS.toMillis(epochMicrosUtc);
            return LocalDateTime.ofInstant(Instant.ofEpochMilli(epochMillisUtc), ZoneOffset.UTC)
                    .atZone(session.getTimeZoneKey().getZoneId())
                    .toInstant()
                    .toEpochMilli();
        }

        if (versionType instanceof TimestampWithTimeZoneType timeZonedVersionType) {
            return timeZonedVersionType.isShort()
                    ? unpackMillisUtc((long) version.getVersion())
                    : ((LongTimestampWithTimeZone) version.getVersion()).getEpochMillis();
        }

        throw new TrinoException(NOT_SUPPORTED,
                "Unsupported type for Lance temporal version: " + versionType.getDisplayName());
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table)
    {
        LanceTableHandle lanceTableHandle = (LanceTableHandle) table;
        try {
            Map<String, String> storageOptions = getEffectiveStorageOptions(lanceTableHandle);
            String userIdentity = session.getUser();
            LanceSchema lanceSchema = runtime.getLanceSchema(userIdentity, lanceTableHandle.getEffectiveReadUri(), lanceTableHandle.getDatasetVersion(), storageOptions);
            Schema arrowSchema = runtime.getSchema(userIdentity, lanceTableHandle.getEffectiveReadUri(), lanceTableHandle.getDatasetVersion(), storageOptions);
            List<ColumnMetadata> columnsMetadata = LanceRuntime.getColumnMetadata(lanceSchema, arrowSchema);
            Map<String, Object> properties = LanceRuntime.getTableProperties(arrowSchema);
            return new ConnectorTableMetadata(lanceTableHandle.getName(), columnsMetadata, properties);
        }
        catch (Exception e) {
            log.debug(e, "Failed to get table metadata for %s", lanceTableHandle.getName());
            return null;
        }
    }

    @Override
    public Optional<SystemTable> getSystemTable(ConnectorSession session, SchemaTableName tableName)
    {
        return getRawSystemTable(tableName)
                .map(systemTable -> new ClassLoaderSafeSystemTable(systemTable, getClass().getClassLoader()));
    }

    private Optional<SystemTable> getRawSystemTable(SchemaTableName tableName)
    {
        String name = tableName.getTableName();
        if (!isValidLanceTable(name)) {
            return Optional.empty();
        }
        Optional<TableType> tableType = tableTypeFrom(name);
        if (tableType.isEmpty()) {
            return Optional.empty();
        }

        SchemaTableName baseName = new SchemaTableName(tableName.getSchemaName(), tableNameFrom(name));
        return resolveTable(baseName).map(table -> switch (tableType.get()) {
                    case VERSIONS -> new VersionsTable(runtime, tableName, table.tableId);
                    case REFS -> new LanceRefsTable(
                            runtime,
                            tableName,
                            table.description().getLocation(),
                            storageOptionsFrom(table.description()));
                    case INDEXES -> new IndexesTable(
                            runtime,
                            tableName,
                            table.description().getLocation(),
                            storageOptionsFrom(table.description()));
                    case PROPERTIES -> new PropertiesTable(
                            runtime,
                            tableName,
                            table.description().getLocation(),
                            storageOptionsFrom(table.description()));
                });
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName)
    {
        Map<String, Set<String>> remoteTableNamesBySchema = listRemoteTableNamesBySchema(session, schemaName);
        return List.copyOf(toTrinoTableNames(remoteTableNamesBySchema));
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        LanceTableHandle lanceTableHandle = (LanceTableHandle) tableHandle;
        try {
            Map<String, String> storageOptions = getEffectiveStorageOptions(lanceTableHandle);
            String userIdentity = session.getUser();
            Map<String, ColumnHandle> columns = runtime.getColumnHandles(userIdentity, lanceTableHandle.getEffectiveReadUri(),
                    lanceTableHandle.getDatasetVersion(), storageOptions);
            if (lanceTableHandle.getFullTextQuery() == null) {
                return columns;
            }
            Map<String, ColumnHandle> withScore = new LinkedHashMap<>(columns);
            withScore.put(LanceFullTextSearchFunction.SCORE_COLUMN, LanceColumnHandle.optional(LanceFullTextSearchFunction.SCORE_COLUMN).setTrinoType(REAL).build());
            return withScore;
        }
        catch (Exception e) {
            throw new TableNotFoundException(lanceTableHandle.getName());
        }
    }

    @Override
    public Iterator<RelationColumnsMetadata> streamRelationColumns(
            ConnectorSession session,
            Optional<String> schemaName,
            UnaryOperator<Set<SchemaTableName>> relationFilter)
    {
        Map<String, Set<String>> remoteTableNamesBySchema = listRemoteTableNamesBySchema(session, schemaName);
        Set<SchemaTableName> requestedTables = relationFilter.apply(toTrinoTableNames(remoteTableNamesBySchema));
        return loadRelationColumns(session, remoteTableNamesBySchema, requestedTables).iterator();
    }

    private Map<String, Set<String>> listRemoteTableNamesBySchema(ConnectorSession session, Optional<String> schemaName)
    {
        List<String> schemaNames = schemaName.map(List::of).orElseGet(() -> listSchemaNames(session));
        Map<String, Set<String>> remoteTableNamesBySchema = new LinkedHashMap<>();
        for (String currentSchemaName : schemaNames) {
            if (runtime.isSingleLevelNs() && !LanceRuntime.DEFAULT_SCHEMA.equals(currentSchemaName)) {
                continue;
            }
            try {
                remoteTableNamesBySchema.put(currentSchemaName, listRemoteTableNames(currentSchemaName));
            }
            catch (NamespaceNotFoundException e) {
                // Namespace may disappear between schema list and table list.
            }
        }
        return remoteTableNamesBySchema;
    }

    private static Set<SchemaTableName> toTrinoTableNames(Map<String, Set<String>> remoteTableNamesBySchema)
    {
        Set<SchemaTableName> tableNames = new HashSet<>();
        for (Map.Entry<String, Set<String>> schemaEntry : remoteTableNamesBySchema.entrySet()) {
            for (String remoteTableName : schemaEntry.getValue()) {
                tableNames.add(new SchemaTableName(schemaEntry.getKey(), remoteTableName));
            }
        }
        return Set.copyOf(tableNames);
    }

    private List<RelationColumnsMetadata> loadRelationColumns(
            ConnectorSession session,
            Map<String, Set<String>> remoteTableNamesBySchema,
            Set<SchemaTableName> requestedTables)
    {
        List<RelationColumnsMetadata> relationColumns = new ArrayList<>();
        for (SchemaTableName tableName : requestedTables) {
            Set<String> remoteTableNames = remoteTableNamesBySchema.get(tableName.getSchemaName());
            if (remoteTableNames == null) {
                continue;
            }
            Optional<String> remoteTableName = resolveRemoteTableName(remoteTableNames, tableName.getTableName());
            if (remoteTableName.isEmpty()) {
                continue;
            }
            loadRelationColumnsForTable(session, tableName, remoteTableName.get()).ifPresent(relationColumns::add);
        }
        return relationColumns;
    }

    private Optional<RelationColumnsMetadata> loadRelationColumnsForTable(
            ConnectorSession session,
            SchemaTableName tableName,
            String remoteTableName)
    {
        List<String> tableId = runtime.getTableId(tableName.getSchemaName(), remoteTableName);
        try {
            DescribeTableResponse tableDescription = getNamespace().describeTable(new DescribeTableRequest().id(tableId));
            List<ColumnMetadata> columns = runtime.getColumnMetadata(
                    session.getUser(),
                    tableDescription.getLocation(),
                    null,
                    storageOptionsFrom(tableDescription));
            return Optional.of(RelationColumnsMetadata.forTable(tableName, columns));
        }
        catch (org.lance.namespace.errors.TableNotFoundException e) {
            // Table may disappear between list and describe.
            return Optional.empty();
        }
        catch (RuntimeException e) {
            if (isDatasetNotFound(e)) {
                // Dataset may be removed between describe and open.
                return Optional.empty();
            }
            throw e;
        }
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle tableHandle,
            ColumnHandle columnHandle)
    {
        return ((LanceColumnHandle) columnHandle).getColumnMetadata();
    }

    @Override
    public Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(ConnectorSession session,
            ConnectorTableHandle handle, List<ConnectorExpression> projections, Map<String, ColumnHandle> assignments)
    {
        LanceTableHandle lanceTableHandle = (LanceTableHandle) handle;
        List<ConnectorExpression> projectedExpressions = new ArrayList<>();
        Map<String, LanceColumnHandle> projectedColumns = new LinkedHashMap<>();
        boolean pushedDereference = false;

        for (ConnectorExpression projection : projections) {
            Optional<LanceColumnHandle> column = resolveProjectionColumn(projection, assignments);
            if (column.isEmpty()) {
                return Optional.empty();
            }

            LanceColumnHandle lanceColumn = column.get();
            String variableName = lanceColumn.path();
            projectedColumns.putIfAbsent(variableName, lanceColumn);
            projectedExpressions.add(new Variable(variableName, lanceColumn.trinoType()));
            pushedDereference |= lanceColumn.isNestedField();
        }

        if (!pushedDereference) {
            return Optional.empty();
        }

        List<Assignment> projectedAssignments = new ArrayList<>();
        for (Map.Entry<String, LanceColumnHandle> entry : projectedColumns.entrySet()) {
            projectedAssignments.add(new Assignment(entry.getKey(), entry.getValue(), entry.getValue().trinoType()));
        }

        return Optional.of(new ProjectionApplicationResult<>(
                lanceTableHandle,
                projectedExpressions,
                projectedAssignments,
                false));
    }

    private static Optional<LanceColumnHandle> resolveProjectionColumn(
            ConnectorExpression expression,
            Map<String, ColumnHandle> assignments)
    {
        if (expression instanceof Variable variable) {
            ColumnHandle columnHandle = assignments.get(variable.getName());
            if (columnHandle instanceof LanceColumnHandle lanceColumn) {
                return Optional.of(lanceColumn);
            }
            return Optional.empty();
        }

        if (expression instanceof FieldDereference fieldDereference) {
            Optional<LanceColumnHandle> target = resolveProjectionColumn(fieldDereference.getTarget(), assignments);
            if (target.isEmpty()) {
                return Optional.empty();
            }
            LanceColumnHandle targetColumn = target.get();
            if (!(fieldDereference.getTarget().getType() instanceof RowType rowType)) {
                return Optional.empty();
            }

            int fieldIndex = fieldDereference.getField();
            if (fieldIndex < 0 || fieldIndex >= rowType.getFields().size()) {
                return Optional.empty();
            }

            RowType.Field field = rowType.getFields().get(fieldIndex);
            if (field.getName().isEmpty()) {
                return Optional.empty();
            }

            List<Integer> dereferencePath = new ArrayList<>(targetColumn.dereferencePath());
            dereferencePath.add(fieldIndex);
            List<String> dereferenceNames = new ArrayList<>(targetColumn.dereferenceNames());
            dereferenceNames.add(field.getName().get());
            String canonicalPath = LanceFieldPath.canonicalPath(buildFieldPath(targetColumn.baseColumnName(), dereferenceNames));

            return Optional.of(LanceColumnHandle.nestedColumn(
                    canonicalPath,
                    fieldDereference.getType(),
                    targetColumn.isNullable(),
                    targetColumn.fieldId(),
                    targetColumn.baseColumnName(),
                    targetColumn.baseColumnType(),
                    dereferencePath,
                    dereferenceNames));
        }

        return Optional.empty();
    }

    private static List<String> buildFieldPath(String baseColumnName, List<String> dereferenceNames)
    {
        List<String> fieldPath = new ArrayList<>();
        fieldPath.add(baseColumnName);
        fieldPath.addAll(dereferenceNames);
        return fieldPath;
    }

    @Override
    public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        LanceTableHandle lanceTableHandle = (LanceTableHandle) tableHandle;

        try {
            Map<String, String> storageOptions = getEffectiveStorageOptions(lanceTableHandle);
            String userIdentity = session.getUser();
            ManifestSummary summary = runtime.getManifestSummary(
                    userIdentity, lanceTableHandle.getEffectiveReadUri(), lanceTableHandle.getDatasetVersion(), storageOptions);

            log.debug("getTableStatistics: table=%s, totalRows=%d, totalFilesSize=%d, totalFragments=%d",
                    lanceTableHandle.getName(),
                    summary.getTotalRows(),
                    summary.getTotalFilesSize(),
                    summary.getTotalFragments());

            // Note: TableStatistics is used for query planning/cost estimation only.
            // The row-count fast path is handled by applyAggregation().
            return TableStatistics.builder()
                    .setRowCount(Estimate.of(summary.getTotalRows()))
                    .build();
        }
        catch (Exception e) {
            log.warn(e, "Failed to get table statistics for %s", lanceTableHandle.getName());
            return TableStatistics.empty();
        }
    }

    @Override
    public Optional<TableFunctionApplicationResult<ConnectorTableHandle>> applyTableFunction(ConnectorSession session, ConnectorTableFunctionHandle handle)
    {
        if (!(handle instanceof LanceFullTextSearchFunctionHandle matchHandle)) {
            return Optional.empty();
        }
        LanceTableHandle tableHandle = matchHandle.table().withFullTextQuery(matchHandle.query());
        List<ColumnHandle> columns = ImmutableList.<ColumnHandle>builder()
                .addAll(getColumnHandles(session, tableHandle).values())
                .build();
        return Optional.of(new TableFunctionApplicationResult<>(tableHandle, columns));
    }

    @Override
    public Optional<LimitApplicationResult<ConnectorTableHandle>> applyLimit(ConnectorSession session,
            ConnectorTableHandle table, long limit)
    {
        LanceTableHandle lanceTableHandle = (LanceTableHandle) table;

        if (lanceTableHandle.getLimit().isPresent() && lanceTableHandle.getLimit().getAsLong() <= limit) {
            return Optional.empty();
        }

        LanceTableHandle newHandle = lanceTableHandle.withLimit(limit);
        return Optional.of(new LimitApplicationResult<>(newHandle, false, false));
    }

    @Override
    public Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
            ConnectorSession session,
            ConnectorTableHandle table,
            List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments,
            List<List<ColumnHandle>> groupingSets)
    {
        LanceTableHandle lanceTableHandle = (LanceTableHandle) table;

        // Don't push if already has aggregate or FTS
        if (lanceTableHandle.isCountStar() || lanceTableHandle.getFullTextQuery() != null) {
            return Optional.empty();
        }

        // Don't push row-count aggregates if there's a table filter - let Trino aggregate distributed counts
        // We can only return a single row from aggregate pushdown, but with filter we need
        // to count each fragment separately which would return multiple rows
        if (lanceTableHandle.hasFilter()) {
            log.debug("applyAggregation: not pushing row-count aggregate with filter");
            return Optional.empty();
        }

        // Only push an ungrouped aggregate (a single, empty grouping set)
        if (groupingSets.size() != 1 || !groupingSets.get(0).isEmpty()) {
            return Optional.empty();
        }

        // Only support single row-count aggregate
        if (aggregates.size() != 1) {
            return Optional.empty();
        }

        AggregateFunction aggregate = aggregates.get(0);
        if (!isRowCountAggregate(aggregate)) {
            log.debug("applyAggregation: unsupported aggregate function: %s", aggregate.getFunctionName());
            return Optional.empty();
        }

        log.debug("applyAggregation: pushing row-count aggregate for table %s (no filter)",
                lanceTableHandle.getName());

        LanceTableHandle newHandle = lanceTableHandle.withCountStar();

        // Create synthetic column handle for the row-count result
        LanceColumnHandle countColumnHandle = LanceColumnHandle.required("_count").setTrinoType(aggregate.getOutputType()).build();
        Variable variable = new Variable("_count", aggregate.getOutputType());

        return Optional.of(new AggregationApplicationResult<>(
                newHandle,
                ImmutableList.of(variable),
                ImmutableList.of(new Assignment("_count", countColumnHandle, aggregate.getOutputType())),
                ImmutableMap.of(),
                false));
    }

    private boolean isRowCountAggregate(AggregateFunction aggregate)
    {
        // Only push plain COUNT(*). Filtered and ordered aggregates are not supported.
        return "count".equalsIgnoreCase(aggregate.getFunctionName())
                && aggregate.getArguments().isEmpty()
                && !aggregate.isDistinct()
                && aggregate.getFilter().isEmpty()
                && aggregate.getSortItems().isEmpty();
    }

    @Override
    public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session,
            ConnectorTableHandle table, Constraint constraint)
    {
        LanceTableHandle lanceTableHandle = (LanceTableHandle) table;

        TupleDomain<ColumnHandle> summary = constraint.getSummary();
        TupleDomain<LanceColumnHandle> newConstraint = summary.transformKeys(LanceColumnHandle.class::cast);

        // Virtual blob columns are Trino only. Substrait has to match the Lance scanner schema.
        Map<String, String> storageOptions = getEffectiveStorageOptions(lanceTableHandle);
        String userIdentity = session.getUser();
        List<LanceColumnHandle> allColumns = runtime.getColumnHandleList(
                userIdentity, lanceTableHandle.getEffectiveReadUri(), lanceTableHandle.getDatasetVersion(), storageOptions);
        List<LanceColumnHandle> physicalColumns = allColumns.stream()
                .filter(column -> !column.isBlobVirtualColumn())
                .toList();

        Map<String, Integer> fieldIdMap = buildPositionalOrdinals(physicalColumns);
        SubstraitExpressionBuilder.TupleDomainExtractionResult tupleDomainResult =
                SubstraitExpressionBuilder.extractTupleDomain(newConstraint, fieldIdMap);

        // Extract pushable expressions (LIKE, OR, NOT, comparisons, IN) from ConnectorExpression
        io.trino.spi.expression.ConnectorExpression expression = constraint.getExpression();
        SubstraitExpressionBuilder.ExpressionExtractionResult exprResult =
                SubstraitExpressionBuilder.extractPushableExpressions(expression, constraint.getAssignments(), fieldIdMap);
        List<io.substrait.expression.Expression> pushedExpressions = exprResult.substraitExpressions();
        List<String> exprColumnNames = exprResult.columnNames();
        io.trino.spi.expression.ConnectorExpression remainingExpression = exprResult.remainingExpression();

        log.debug("applyFilter: newConstraint=%s, pushedTupleDomain=%s, remainingTupleDomain=%s, pushedExpressions=%d",
                newConstraint, tupleDomainResult.pushedTupleDomain(), tupleDomainResult.remainingTupleDomain(), pushedExpressions.size());

        // If no TupleDomain constraints and no pushed expressions, nothing to push down
        if (tupleDomainResult.expression().isEmpty() && pushedExpressions.isEmpty()) {
            log.debug("applyFilter: no constraints to push, returning empty");
            return Optional.empty();
        }

        // Combine TupleDomain and pushed expressions
        Optional<ByteBuffer> substraitFilter = SubstraitExpressionBuilder.combineAllExpressionsToSubstrait(
                tupleDomainResult.expression(), pushedExpressions, physicalColumns);

        if (substraitFilter.isEmpty()) {
            log.debug("applyFilter: no substrait filter generated, returning empty");
            return Optional.empty();
        }

        // Combine with existing filter if present
        byte[] newFilterBytes = substraitFilter.get().array();
        byte[] existingFilter = lanceTableHandle.getSubstraitFilter();

        // If there's an existing filter, we can't easily combine Substrait expressions,
        // so we just use the new one (this matches the previous behavior with TupleDomain.intersect)
        // In practice, Trino calls applyFilter once with the full constraint
        if (existingFilter != null && existingFilter.length > 0 &&
                Arrays.equals(existingFilter, newFilterBytes)) {
            log.debug("applyFilter: filter unchanged, returning empty");
            return Optional.empty();
        }

        // Collect column names for display in EXPLAIN
        List<String> filterColumnNames = new ArrayList<>();
        for (LanceColumnHandle col : tupleDomainResult.pushedTupleDomain().getDomains().orElse(Map.of()).keySet()) {
            filterColumnNames.add(col.path());
        }
        for (String colName : exprColumnNames) {
            if (!filterColumnNames.contains(colName)) {
                filterColumnNames.add(colName);
            }
        }

        LanceTableHandle newHandle = lanceTableHandle.withSubstraitFilter(newFilterBytes, filterColumnNames);
        TupleDomain<LanceColumnHandle> remainingFilter = tupleDomainResult.remainingTupleDomain();

        log.debug("applyFilter: pushing substrait filter (size=%d bytes, %d expressions), remaining=%s",
                newFilterBytes.length, pushedExpressions.size(), remainingFilter);

        return Optional.of(new ConstraintApplicationResult<>(
                newHandle,
                remainingFilter.transformKeys(ColumnHandle.class::cast),
                remainingExpression,
                false));
    }

    /**
     * Used for interacting with Substrait field references. Returns a map of column name to ordinal position {@link LanceColumnHandle#fieldId()}.
     */
    @VisibleForTesting
    static Map<String, Integer> buildPositionalOrdinals(List<LanceColumnHandle> allColumns)
    {
        List<LanceColumnHandle> sortedColumns = allColumns.stream()
                .sorted(Comparator.comparingInt(LanceColumnHandle::fieldId))
                .toList();
        Map<String, Integer> ordinals = new HashMap<>();
        for (int i = 0; i < sortedColumns.size(); ++i) {
            ordinals.put(sortedColumns.get(i).path(), i);
        }
        return ordinals;
    }

    // ===== DROP TABLE =====

    @Override
    public void dropTable(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        LanceTableHandle lanceTableHandle = (LanceTableHandle) tableHandle;
        List<String> tableId = lanceTableHandle.getTableId();
        String tablePath = lanceTableHandle.getTablePath();

        log.debug("dropTable: table=%s, path=%s", lanceTableHandle.getName(), tablePath);

        DropTableRequest dropRequest = new DropTableRequest()
                .id(tableId);
        getNamespace().dropTable(dropRequest);

        String userIdentity = session.getUser();
        runtime.invalidate(userIdentity, tablePath);
    }

    // ===== CREATE TABLE =====

    @Override
    public void createTable(ConnectorSession session, ConnectorTableMetadata tableMetadata, SaveMode saveMode)
    {
        if (tableMetadata.getComment().isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support creating tables with table comment");
        }

        SchemaTableName tableName = tableMetadata.getTable();

        if (!schemaExists(tableName.getSchemaName())) {
            throw new TrinoException(NOT_SUPPORTED, "Schema " + tableName.getSchemaName() + " not found");
        }

        validateColumns(tableMetadata.getColumns());

        // Get blob and vector columns from table properties
        Set<String> blobColumns = LanceTableProperties.getBlobColumns(tableMetadata.getProperties());
        Map<String, Integer> vectorColumns = LanceTableProperties.getVectorColumns(tableMetadata.getProperties());
        LancePageToArrowConverter.validateBlobColumns(tableMetadata.getColumns(), blobColumns);
        LancePageToArrowConverter.validateVectorColumns(tableMetadata.getColumns(), vectorColumns);

        Optional<ResolvedTable> existingTable = resolveTable(tableName);
        if (existingTable.isPresent()) {
            if (saveMode == SaveMode.FAIL) {
                throw new TrinoException(ALREADY_EXISTS, "Table already exists: " + tableName);
            }
            else if (saveMode == SaveMode.IGNORE) {
                return;
            }
            ResolvedTable resolvedTable = existingTable.get();
            String existingPath = resolvedTable.description().getLocation();
            Map<String, String> storageOptions = storageOptionsFrom(resolvedTable.description());
            String userIdentity = session.getUser();
            try (Dataset dataset = runtime.openDatasetDirect(userIdentity, existingPath, null, storageOptions)) {
                Schema arrowSchema = LancePageToArrowConverter.toArrowSchema(
                        tableMetadata.getColumns(),
                        blobColumns,
                        vectorColumns,
                        BlobUtils.useBlobV2(dataset.getLanceFileFormatVersion()));
                commitOverwrite(dataset, List.of(), arrowSchema, storageOptions);
            }
            runtime.invalidate(userIdentity, existingPath);
            log.debug("createTable: replaced table %s at %s", tableName, existingPath);
            return;
        }

        List<String> tableId = runtime.getTableId(tableName.getSchemaName(), tableName.getTableName());
        DeclareTableRequest declareTableRequest = new DeclareTableRequest()
                .id(tableId);
        DeclareTableResponse createResponse = getNamespace().declareTable(declareTableRequest);
        String tablePath = createResponse.getLocation();

        Map<String, String> storageOptions = getStorageOptionsForTable(tableId);
        String fileFormatVersion = LanceTableProperties.getFileFormatVersion(tableMetadata.getProperties());
        Schema arrowSchema = LancePageToArrowConverter.toArrowSchema(
                tableMetadata.getColumns(),
                blobColumns,
                vectorColumns,
                BlobUtils.useBlobV2(fileFormatVersion));

        createEmptyDataset(tablePath, arrowSchema, storageOptions, fileFormatVersion);

        log.debug("createTable: created empty table %s at %s", tableName, tablePath);
    }

    @Override
    public ConnectorOutputTableHandle beginCreateTable(
            ConnectorSession session,
            ConnectorTableMetadata tableMetadata,
            Optional<ConnectorTableLayout> layout,
            RetryMode retryMode,
            boolean replace)
    {
        if (tableMetadata.getComment().isPresent()) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support creating tables with table comment");
        }

        SchemaTableName tableName = tableMetadata.getTable();

        if (!schemaExists(tableName.getSchemaName())) {
            throw new TrinoException(NOT_SUPPORTED, "Schema " + tableName.getSchemaName() + " not found");
        }

        validateColumns(tableMetadata.getColumns());

        // Get blob and vector columns from table properties
        Set<String> blobColumns = LanceTableProperties.getBlobColumns(tableMetadata.getProperties());
        Map<String, Integer> vectorColumns = LanceTableProperties.getVectorColumns(tableMetadata.getProperties());
        // Get storage format version from table properties (for new tables)
        String requestedFileFormatVersion = LanceTableProperties.getFileFormatVersion(tableMetadata.getProperties());
        LancePageToArrowConverter.validateBlobColumns(tableMetadata.getColumns(), blobColumns);
        LancePageToArrowConverter.validateVectorColumns(tableMetadata.getColumns(), vectorColumns);

        List<String> tableId;
        String tablePath;
        boolean tableExisted;
        Map<String, String> storageOptions;
        String fileFormatVersion = null;

        Optional<ResolvedTable> existingTable = resolveTable(tableName);
        if (existingTable.isPresent()) {
            if (!replace) {
                throw new TrinoException(ALREADY_EXISTS, "Table already exists: " + tableName);
            }
            ResolvedTable resolvedTable = existingTable.get();
            tableId = resolvedTable.tableId();
            tablePath = resolvedTable.description().getLocation();
            tableExisted = true;
            storageOptions = storageOptionsFrom(resolvedTable.description());
            log.debug("beginCreateTable: replacing existing table at: %s", tablePath);
        }
        else {
            tableId = runtime.getTableId(tableName.getSchemaName(), tableName.getTableName());
            tableExisted = false;
            DeclareTableRequest declareRequest = new DeclareTableRequest();
            tableId.forEach(declareRequest::addIdItem);
            DeclareTableResponse declareResponse = getNamespace().declareTable(declareRequest);
            tablePath = declareResponse.getLocation();
            // Get storage options from the declare response; fall back to namespace-level options
            // (e.g. S3 credentials configured via lance.storage.*) if the namespace doesn't vend credentials.
            storageOptions = declareResponse.getStorageOptions();
            if (storageOptions == null || storageOptions.isEmpty()) {
                storageOptions = runtime.getNamespaceStorageOptions();
            }
            // For new tables, use the requested storage version from table properties
            fileFormatVersion = requestedFileFormatVersion;
        }

        List<LanceColumnHandle> columns = tableMetadata.getColumns().stream()
                .map(col -> LanceColumnHandle.builder(col.getName())
                        .setTrinoType(col.getType())
                        .setNullable(col.isNullable())
                        .setBlob(blobColumns.contains(col.getName()))
                        .build())
                .collect(toImmutableList());

        String transactionId = null;
        if (tableExisted) {
            transactionId = UUID.randomUUID().toString();
            ReadOptions readOptions = new ReadOptions.Builder()
                    .setStorageOptions(storageOptions)
                    .build();
            Dataset dataset = Dataset.open().uri(tablePath).readOptions(readOptions).build();
            transactionDatasets.put(transactionId, dataset);
            // For replace tables (RTAS/CORTAS), use existing table's format if not specified
            if (fileFormatVersion == null) {
                fileFormatVersion = dataset.getLanceFileFormatVersion();
            }
        }

        Schema arrowSchema = LancePageToArrowConverter.toArrowSchema(
                tableMetadata.getColumns(),
                blobColumns,
                vectorColumns,
                BlobUtils.useBlobV2(fileFormatVersion));
        String schemaJson = arrowSchema.toJson();

        log.debug("beginCreateTable: table=%s, path=%s, replace=%s, tableExisted=%s, transactionId=%s, blobColumns=%s, fileFormatVersion=%s",
                tableName, tablePath, replace, tableExisted, transactionId, blobColumns, fileFormatVersion);

        return new LanceWritableTableHandle(
                tableName,
                tablePath,
                schemaJson,
                columns,
                tableId,
                storageOptions,
                true,
                replace,
                tableExisted,
                transactionId,
                fileFormatVersion);
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishCreateTable(
            ConnectorSession session,
            ConnectorOutputTableHandle tableHandle,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        LanceWritableTableHandle handle = (LanceWritableTableHandle) tableHandle;
        Schema arrowSchema;
        try {
            arrowSchema = Schema.fromJSON(handle.schemaJson());
        }
        catch (IOException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to parse Arrow schema", e);
        }

        String transactionId = handle.transactionId();
        log.debug("finishCreateTable: table=%s, fragments=%d, replace=%s, tableExisted=%s, transactionId=%s",
                handle.tableName(), fragments.size(), handle.replace(), handle.tableExisted(), transactionId);

        Map<String, String> storageOptions = handle.storageOptions();

        if (handle.tableExisted()) {
            Dataset dataset = transactionDatasets.remove(transactionId);
            if (dataset == null) {
                throw new TrinoException(GENERIC_INTERNAL_ERROR, "No dataset found for transaction: " + transactionId);
            }
            try {
                if (fragments.isEmpty()) {
                    commitOverwrite(dataset, List.of(), arrowSchema, storageOptions);
                }
                else {
                    List<String> allFragmentsJson = collectFragmentsFromSlices(fragments);
                    commitOverwrite(dataset, allFragmentsJson, arrowSchema, storageOptions);
                }
            }
            finally {
                dataset.close();
            }
        }
        else {
            List<String> allFragmentsJson = collectFragmentsFromSlices(fragments);
            createDatasetWithFragments(handle.tablePath(), allFragmentsJson, arrowSchema, storageOptions);
        }

        String userIdentity = session.getUser();
        runtime.invalidate(userIdentity, handle.tablePath());
        return Optional.empty();
    }

    private static void validateColumns(List<ColumnMetadata> columns)
    {
        for (ColumnMetadata column : columns) {
            if (column.getName().getBytes(UTF_8).length > MAX_COLUMN_NAME_LENGTH) {
                throw new TrinoException(NOT_SUPPORTED, "Column name is too long, maximum is %s bytes".formatted(MAX_COLUMN_NAME_LENGTH));
            }
            if (column.getComment() != null) {
                throw new TrinoException(NOT_SUPPORTED, "This connector does not support creating tables with column comment");
            }
        }
    }

    // ===== INSERT =====

    @Override
    public ConnectorInsertTableHandle beginInsert(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            List<ColumnHandle> columns,
            RetryMode retryMode)
    {
        LanceTableHandle table = (LanceTableHandle) tableHandle;
        rejectNamedRefWrite(table);
        SchemaTableName tableName = table.getName();

        String tablePath = table.getTablePath();
        List<String> tableId = table.getTableId();

        List<LanceColumnHandle> lanceColumns = columns.stream()
                .map(LanceColumnHandle.class::cast)
                .collect(toImmutableList());

        Map<String, String> storageOptions = getStorageOptionsForTable(tableId);
        String userIdentity = session.getUser();
        // For write operations, get schema but open dataset directly (not cached)
        Schema arrowSchema = runtime.getSchema(userIdentity, tablePath, null, storageOptions);
        String schemaJson = arrowSchema.toJson();

        String transactionId = UUID.randomUUID().toString();
        // For write operations, open dataset directly (not cached)
        Dataset dataset = runtime.openDatasetDirect(userIdentity, tablePath, null, storageOptions);
        transactionDatasets.put(transactionId, dataset);

        // Read the existing table's file format version to ensure consistent writes
        String fileFormatVersion = dataset.getLanceFileFormatVersion();
        log.debug("beginInsert: table=%s, path=%s, columns=%d, transactionId=%s, fileFormatVersion=%s",
                tableName, tablePath, columns.size(), transactionId, fileFormatVersion);

        return new LanceWritableTableHandle(
                tableName,
                tablePath,
                schemaJson,
                lanceColumns,
                tableId,
                storageOptions,
                false,
                false,
                true,
                transactionId,
                fileFormatVersion);
    }

    @Override
    public Optional<ConnectorOutputMetadata> finishInsert(
            ConnectorSession session,
            ConnectorInsertTableHandle insertHandle,
            List<ConnectorTableHandle> sourceTableHandles,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        LanceWritableTableHandle handle = (LanceWritableTableHandle) insertHandle;
        String transactionId = handle.transactionId();

        log.debug("finishInsert: table=%s, fragments=%d, transactionId=%s", handle.tableName(), fragments.size(), transactionId);

        Dataset dataset = transactionDatasets.remove(transactionId);
        if (dataset == null) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "No dataset found for transaction: " + transactionId);
        }

        try {
            if (fragments.isEmpty()) {
                return Optional.empty();
            }

            List<String> allFragmentsJson = collectFragmentsFromSlices(fragments);
            if (allFragmentsJson.isEmpty()) {
                return Optional.empty();
            }
            Map<String, String> storageOptions = handle.storageOptions();
            commitAppend(dataset, allFragmentsJson, storageOptions);

            String userIdentity = session.getUser();
            runtime.invalidate(userIdentity, handle.tablePath());
            return Optional.empty();
        }
        finally {
            dataset.close();
        }
    }

    // ===== DELETE/UPDATE/MERGE Operations =====

    @Override
    public RowChangeParadigm getRowChangeParadigm(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        return RowChangeParadigm.DELETE_ROW_AND_INSERT_ROW;
    }

    @Override
    public ColumnHandle getMergeRowIdColumnHandle(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        return LanceColumnHandle.required(LANCE_ROW_ADDRESS).setTrinoType(BIGINT).build();
    }

    @Override
    public Optional<ConnectorTableHandle> applyDelete(ConnectorSession session, ConnectorTableHandle handle)
    {
        // Return empty to use merge-on-read pattern for all deletes
        return Optional.empty();
    }

    @Override
    public ConnectorMergeTableHandle beginMerge(
            ConnectorSession session,
            ConnectorTableHandle tableHandle,
            Map<Integer, Collection<ColumnHandle>> updateCaseColumns,
            RetryMode retryMode)
    {
        LanceTableHandle table = (LanceTableHandle) tableHandle;
        rejectNamedRefWrite(table);
        SchemaTableName tableName = table.getName();

        String tablePath = table.getTablePath();
        List<String> tableId = table.getTableId();
        Map<String, String> storageOptions = getStorageOptionsForTable(tableId);

        String transactionId = UUID.randomUUID().toString();
        String userIdentity = session.getUser();
        // For write operations, open dataset directly (not cached)
        Dataset dataset = runtime.openDatasetDirect(userIdentity, tablePath, null, storageOptions);
        long readVersion = dataset.version();
        transactionDatasets.put(transactionId, dataset);

        List<LanceColumnHandle> columns = runtime.getColumnHandleList(userIdentity, tablePath, null, storageOptions);
        Schema arrowSchema = runtime.getSchema(userIdentity, tablePath, null, storageOptions);
        String schemaJson = arrowSchema.toJson();

        // Read the existing table's file format version to ensure consistent writes
        String fileFormatVersion = dataset.getLanceFileFormatVersion();
        log.debug("beginMerge: table=%s, path=%s, version=%d, transactionId=%s, fileFormatVersion=%s",
                tableName, tablePath, readVersion, transactionId, fileFormatVersion);

        return new LanceMergeTableHandle(
                table.withStorageOptions(storageOptions),
                getMergeRowIdColumnHandle(session, tableHandle),
                readVersion,
                schemaJson,
                columns,
                transactionId,
                fileFormatVersion);
    }

    @Override
    public void finishMerge(
            ConnectorSession session,
            ConnectorMergeTableHandle mergeTableHandle,
            List<ConnectorTableHandle> sourceTableHandles,
            Collection<Slice> fragments,
            Collection<ComputedStatistics> computedStatistics)
    {
        LanceMergeTableHandle handle = (LanceMergeTableHandle) mergeTableHandle;
        String transactionId = handle.transactionId();

        log.debug("finishMerge: table=%s, fragments=%d, transactionId=%s",
                handle.tableHandle().getName(), fragments.size(), transactionId);

        Dataset dataset = transactionDatasets.remove(transactionId);
        if (dataset == null) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "No dataset found for transaction: " + transactionId);
        }

        try {
            List<Long> removedFragmentIds = new ArrayList<>();
            List<FragmentMetadata> updatedFragments = new ArrayList<>();
            List<FragmentMetadata> newFragments = new ArrayList<>();

            // First, collect all deletions per fragment from all workers
            // We must merge deletions for the same fragment before calling deleteRows,
            // otherwise only the last deletion vector would be applied
            Map<Integer, List<Integer>> allDeletions = new HashMap<>();
            for (Slice slice : fragments) {
                LanceMergeCommitData commitData = mergeCommitDataCodec.fromJson(slice.getBytes());

                for (FragmentDeletion deletion : commitData.deletions()) {
                    allDeletions.computeIfAbsent(deletion.fragmentId(), k -> new ArrayList<>())
                            .addAll(deletion.rowIndexes());
                }

                newFragments.addAll(deserializeFragments(commitData.newFragmentsJson()));
            }

            // Now process merged deletions per fragment
            for (Map.Entry<Integer, List<Integer>> entry : allDeletions.entrySet()) {
                int fragmentId = entry.getKey();
                List<Integer> rowIndexes = entry.getValue();

                log.debug("finishMerge: deleting %d rows from fragment %d, first few indices: %s",
                        rowIndexes.size(),
                        fragmentId,
                        rowIndexes.stream().limit(5).toList());

                FragmentMetadata updated = dataset.getFragment(fragmentId)
                        .deleteRows(rowIndexes);
                if (updated != null) {
                    log.debug("finishMerge: fragment %d updated with deletion vector, deletionFile=%s",
                            fragmentId, updated.getDeletionFile());
                    updatedFragments.add(updated);
                }
                else {
                    log.debug("finishMerge: fragment %d fully deleted", fragmentId);
                    removedFragmentIds.add((long) fragmentId);
                }
            }

            Map<String, String> storageOptions = handle.getStorageOptions();

            if (!removedFragmentIds.isEmpty() || !updatedFragments.isEmpty() || !newFragments.isEmpty()) {
                log.debug("finishMerge: committing update with %d removed fragments, %d updated fragments, %d new fragments",
                        removedFragmentIds.size(), updatedFragments.size(), newFragments.size());
                Update update = Update.builder()
                        .removedFragmentIds(removedFragmentIds)
                        .updatedFragments(updatedFragments)
                        .newFragments(newFragments)
                        .updateMode(Optional.of(Update.UpdateMode.RewriteRows))
                        .build();

                commitOperation(dataset, update, storageOptions);
            }

            String userIdentity = session.getUser();
            runtime.invalidate(userIdentity, handle.getTablePath());
        }
        catch (RuntimeException e) {
            if (isCommitConflict(e)) {
                throw new TrinoException(TRANSACTION_CONFLICT, "Concurrent modification conflict", e);
            }
            throw e;
        }
        finally {
            dataset.close();
        }
    }

    @Override
    public void dropNotNullConstraint(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
    {
        LanceTableHandle table = (LanceTableHandle) tableHandle;
        LanceColumnHandle column = (LanceColumnHandle) columnHandle;
        String tablePath = table.getTablePath();
        String userIdentity = session.getUser();
        Map<String, String> storageOptions = getStorageOptionsForTable(table.getTableId());

        try (Dataset dataset = runtime.openDatasetDirect(userIdentity, tablePath, null, storageOptions)) {
            dataset.alterColumns(List.of(new ColumnAlteration.Builder(column.name()).nullable(true).build()));
        }
        runtime.invalidate(userIdentity, tablePath);
    }

    @Override
    public void truncateTable(ConnectorSession session, ConnectorTableHandle tableHandle)
    {
        LanceTableHandle table = (LanceTableHandle) tableHandle;
        rejectNamedRefWrite(table);
        String tablePath = table.getTablePath();
        String userIdentity = session.getUser();
        Map<String, String> storageOptions = getStorageOptionsForTable(table.getTableId());

        try (Dataset dataset = runtime.openDatasetDirect(userIdentity, tablePath, null, storageOptions)) {
            dataset.truncateTable();
        }
        runtime.invalidate(userIdentity, tablePath);
    }

    @Override
    public void addColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnMetadata column, ColumnPosition position)
    {
        if (column.getName().getBytes(UTF_8).length > MAX_COLUMN_NAME_LENGTH) {
            throw new TrinoException(NOT_SUPPORTED, "Column name is too long, maximum is %s bytes".formatted(MAX_COLUMN_NAME_LENGTH));
        }
        if (column.getComment() != null) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support adding columns with comments");
        }
        if (position instanceof ColumnPosition.First) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support adding columns with FIRST clause");
        }
        if (position instanceof ColumnPosition.After) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support adding columns with AFTER clause");
        }
        if (!column.isNullable()) {
            throw new TrinoException(NOT_SUPPORTED, "This connector does not support adding not null columns");
        }

        LanceTableHandle table = (LanceTableHandle) tableHandle;
        String tablePath = table.getTablePath();
        String userIdentity = session.getUser();
        Map<String, String> storageOptions = getStorageOptionsForTable(table.getTableId());

        Field field = toArrowField(column.getName(), column.getType(), column.isNullable(), false, null, false);
        try (Dataset dataset = runtime.openDatasetDirect(userIdentity, tablePath, null, storageOptions)) {
            dataset.addColumns(List.of(field));
        }
        catch (RuntimeException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to add column: " + requireNonNullElse(e.getMessage(), e), e);
        }
        runtime.invalidate(userIdentity, tablePath);
    }

    @Override
    public void dropColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle columnHandle)
    {
        LanceTableHandle table = (LanceTableHandle) tableHandle;
        LanceColumnHandle column = (LanceColumnHandle) columnHandle;
        String tablePath = table.getTablePath();
        String userIdentity = session.getUser();
        Map<String, String> storageOptions = getStorageOptionsForTable(table.getTableId());

        try (Dataset dataset = runtime.openDatasetDirect(userIdentity, tablePath, null, storageOptions)) {
            dataset.dropColumns(List.of(column.name()));
        }
        catch (RuntimeException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to drop column: " + requireNonNullElse(e.getMessage(), e), e);
        }
        runtime.invalidate(userIdentity, tablePath);
    }

    @Override
    public void renameColumn(ConnectorSession session, ConnectorTableHandle tableHandle, ColumnHandle source, String target)
    {
        if (target.getBytes(UTF_8).length > MAX_COLUMN_NAME_LENGTH) {
            throw new TrinoException(NOT_SUPPORTED, "Column name is too long, maximum is %s bytes".formatted(MAX_COLUMN_NAME_LENGTH));
        }

        LanceTableHandle table = (LanceTableHandle) tableHandle;
        LanceColumnHandle column = (LanceColumnHandle) source;
        String tablePath = table.getTablePath();
        String userIdentity = session.getUser();
        Map<String, String> storageOptions = getStorageOptionsForTable(table.getTableId());

        try (Dataset dataset = runtime.openDatasetDirect(userIdentity, tablePath, null, storageOptions)) {
            dataset.alterColumns(List.of(new ColumnAlteration.Builder(column.name()).rename(target).build()));
        }
        catch (RuntimeException e) {
            throw new TrinoException(GENERIC_INTERNAL_ERROR, "Failed to rename column: " + requireNonNullElse(e.getMessage(), e), e);
        }
        runtime.invalidate(userIdentity, tablePath);
    }

    // ===== Table Procedures =====

    @Override
    public Optional<ConnectorTableExecuteHandle> getTableHandleForExecute(
            ConnectorSession session,
            ConnectorAccessControl accessControl,
            ConnectorTableHandle tableHandle,
            String procedureName,
            Map<String, Object> executeProperties,
            RetryMode retryMode)
    {
        LanceTableHandle table = (LanceTableHandle) tableHandle;

        LanceTableProcedureId procedureId;
        try {
            procedureId = LanceTableProcedureId.valueOf(procedureName);
        }
        catch (IllegalArgumentException e) {
            throw new TrinoException(NOT_SUPPORTED, "Unknown table procedure: " + procedureName);
        }

        LanceProcedureHandle procedureHandle = switch (procedureId) {
            case VACUUM -> getTableHandleForVacuum(executeProperties);
        };
        return Optional.of(new LanceTableExecuteHandle(
                table.getName(),
                table.getTablePath(),
                table.getTableId(),
                getEffectiveStorageOptions(table),
                procedureId,
                procedureHandle));
    }

    private static LanceVacuumHandle getTableHandleForVacuum(Map<String, Object> properties)
    {
        return new LanceVacuumHandle((Duration) properties.get(LanceVacuumTableProcedure.RETENTION_THRESHOLD));
    }

    @Override
    public void executeTableExecute(ConnectorSession session, ConnectorTableExecuteHandle tableExecuteHandle)
    {
        LanceTableExecuteHandle handle = (LanceTableExecuteHandle) tableExecuteHandle;
        String userIdentity = session.getUser();

        switch (handle.procedureId()) {
            case VACUUM -> executeVacuum(session, handle.tablePath(), handle.storageOptions(), (LanceVacuumHandle) handle.procedureHandle());
        }
        runtime.invalidate(userIdentity, handle.tablePath());
    }

    private void executeVacuum(ConnectorSession session, String tablePath, Map<String, String> storageOptions, LanceVacuumHandle vacuumHandle)
    {
        long beforeTimestampMillis = System.currentTimeMillis() - vacuumHandle.retentionThreshold().toMillis();
        if (beforeTimestampMillis < 0) {
            throw new TrinoException(INVALID_ARGUMENTS, "%s is too large: %s".formatted(LanceVacuumTableProcedure.RETENTION_THRESHOLD, vacuumHandle.retentionThreshold()));
        }

        try (Dataset dataset = runtime.openDatasetDirect(session.getUser(), tablePath, null, storageOptions)) {
            CleanupPolicy policy = CleanupPolicy.builder()
                    .withBeforeTimestampMillis(beforeTimestampMillis)
                    .build();
            dataset.cleanupWithPolicy(policy);
            // TODO https://github.com/trinodb/trino/pull/26661 Report RemovalStats's fields after updating Trino version to 478+
        }
        catch (RuntimeException e) {
            throw new TrinoException(PROCEDURE_CALL_FAILED, "Failed to execute VACUUM on table: " + requireNonNullElse(e.getMessage(), e), e);
        }
    }

    // ===== Helper Methods =====

    private LanceNamespace getNamespace()
    {
        return runtime.getNamespace();
    }

    private boolean schemaExists(String schema)
    {
        if (runtime.isSingleLevelNs() && LanceRuntime.DEFAULT_SCHEMA.equals(schema)) {
            return true;
        }
        if (runtime.isSingleLevelNs()) {
            return false;
        }

        try {
            NamespaceExistsRequest request = new NamespaceExistsRequest();
            request.setId(runtime.trinoSchemaToLanceNamespace(schema));
            getNamespace().namespaceExists(request);
            return true;
        }
        catch (Exception e) {
            return false;
        }
    }

    private Optional<ResolvedTable> resolveTable(SchemaTableName name)
    {
        if (runtime.isSingleLevelNs() && !LanceRuntime.DEFAULT_SCHEMA.equals(name.getSchemaName())) {
            return Optional.empty();
        }

        Set<String> remoteTableNames;
        try {
            remoteTableNames = listRemoteTableNames(name.getSchemaName());
        }
        catch (NamespaceNotFoundException e) {
            return Optional.empty();
        }

        Optional<String> remoteTableName = resolveRemoteTableName(remoteTableNames, name.getTableName());
        if (remoteTableName.isEmpty()) {
            return Optional.empty();
        }

        List<String> tableId = runtime.getTableId(name.getSchemaName(), remoteTableName.get());
        try {
            DescribeTableResponse response = getNamespace().describeTable(new DescribeTableRequest().id(tableId));
            return Optional.of(new ResolvedTable(tableId, response));
        }
        catch (org.lance.namespace.errors.TableNotFoundException e) {
            return Optional.empty();
        }
    }

    private Set<String> listRemoteTableNames(String schema)
    {
        ListTablesRequest request = new ListTablesRequest();
        request.setId(runtime.trinoSchemaToLanceNamespace(schema));
        Set<String> tables = getNamespace().listTables(request).getTables();
        if (tables == null || tables.isEmpty()) {
            return Set.of();
        }
        return tables;
    }

    @VisibleForTesting
    static Optional<String> resolveRemoteTableName(Set<String> remoteTableNames, String trinoTableName)
    {
        requireNonNull(remoteTableNames, "remoteTableNames is null");
        requireNonNull(trinoTableName, "trinoTableName is null");
        List<String> matches = remoteTableNames.stream()
                .filter(name -> name.equalsIgnoreCase(trinoTableName))
                .sorted()
                .toList();
        if (matches.size() > 1) {
            throw new TrinoException(NOT_SUPPORTED,
                    "Multiple Lance tables match " + trinoTableName + ": " + String.join(", ", matches));
        }
        if (matches.size() == 1) {
            return Optional.of(matches.getFirst());
        }
        return Optional.empty();
    }

    private record ResolvedTable(List<String> tableId, DescribeTableResponse description)
    {
    }

    private Map<String, String> storageOptionsFrom(DescribeTableResponse response)
    {
        Map<String, String> storageOptions = response.getStorageOptions();
        if (storageOptions != null && !storageOptions.isEmpty()) {
            return storageOptions;
        }
        Map<String, String> nsOptions = runtime.getNamespaceStorageOptions();
        if (!nsOptions.isEmpty()) {
            return nsOptions;
        }
        return new HashMap<>();
    }

    private Map<String, String> getStorageOptionsForTable(List<String> tableId)
    {
        try {
            DescribeTableRequest request = new DescribeTableRequest().id(tableId);
            return storageOptionsFrom(getNamespace().describeTable(request));
        }
        catch (Exception e) {
            log.debug("Failed to get storage options from describeTable for %s: %s", tableId, e.getMessage());
        }

        Map<String, String> nsOptions = runtime.getNamespaceStorageOptions();
        if (!nsOptions.isEmpty()) {
            return nsOptions;
        }

        return new HashMap<>();
    }

    /**
     * Get effective storage options from the table handle, refreshing if expired.
     * This avoids repeated calls to getStorageOptionsForTable when the handle
     * already contains valid storage options.
     */
    private Map<String, String> getEffectiveStorageOptions(LanceTableHandle handle)
    {
        // If handle has storage options and they're not expired, use them directly
        if (!handle.getStorageOptions().isEmpty() && !handle.isStorageOptionsExpired()) {
            return handle.getStorageOptions();
        }
        // Otherwise, refresh from the namespace
        return getStorageOptionsForTable(handle.getTableId());
    }

    private List<String> collectFragmentsFromSlices(Collection<Slice> fragments)
    {
        List<String> allFragmentsJson = new ArrayList<>();
        for (Slice slice : fragments) {
            LanceCommitTaskData commitData = commitTaskDataCodec.fromJson(slice.getBytes());
            allFragmentsJson.addAll(commitData.getFragmentsJson());
        }
        return allFragmentsJson;
    }

    // ===== Write Operations (formerly in LanceWriter) =====

    private void createEmptyDataset(String datasetUri, Schema schema, Map<String, String> storageOptions, String fileFormatVersion)
    {
        Overwrite operation = Overwrite.builder().fragments(List.of()).schema(schema).build();
        try (Transaction txn = new Transaction.Builder()
                .operation(operation)
                .build()) {
            CommitBuilder builder = new CommitBuilder(datasetUri, runtime.getAllocator())
                    .writeParams(storageOptions);
            if (fileFormatVersion != null) {
                builder.storageFormat(fileFormatVersion);
            }
            try (Dataset committed = builder.execute(txn)) {
                log.debug("Created empty dataset %s at version %s", datasetUri, committed.version());
            }
        }
    }

    /**
     * Commit a transaction against an open dataset.
     * <p>
     * Storage options are commit-time write parameters, not transaction properties. Transaction
     * properties are persisted in {@code _transactions/*.txn} and in the new version's manifest,
     * so credentials placed there are readable by anyone who can read the table files.
     */
    private void commitOperation(Dataset dataset, Operation operation, Map<String, String> storageOptions)
    {
        try (Transaction transaction = new Transaction.Builder()
                .readVersion(dataset.version())
                .operation(operation)
                .build();
                Dataset committed = new CommitBuilder(dataset)
                        .writeParams(storageOptions)
                        .execute(transaction)) {
            log.debug("Committed transaction to dataset: %s (version %s)", dataset.uri(), committed.version());
        }
    }

    private void commitAppend(Dataset dataset, List<String> serializedFragments, Map<String, String> storageOptions)
    {
        log.debug("Committing %d fragments to dataset: %s (append)", serializedFragments.size(), dataset.uri());
        List<FragmentMetadata> fragments = deserializeFragments(serializedFragments);

        commitOperation(dataset, Append.builder().fragments(fragments).build(), storageOptions);
    }

    private void commitOverwrite(Dataset dataset, List<String> serializedFragments, Schema schema, Map<String, String> storageOptions)
    {
        log.debug("Committing %d fragments to dataset: %s (overwrite)", serializedFragments.size(), dataset.uri());
        List<FragmentMetadata> fragments = deserializeFragments(serializedFragments);

        commitOperation(dataset, Overwrite.builder().fragments(fragments).schema(schema).build(), storageOptions);
    }

    private void createDatasetWithFragments(String datasetUri, List<String> serializedFragments, Schema schema, Map<String, String> storageOptions)
    {
        List<FragmentMetadata> fragments = deserializeFragments(serializedFragments);

        Overwrite operation = Overwrite.builder().fragments(fragments).schema(schema).build();
        try (Transaction txn = new Transaction.Builder()
                .operation(operation)
                .build();
                Dataset committed = new CommitBuilder(datasetUri, runtime.getAllocator())
                        .writeParams(storageOptions)
                        .execute(txn)) {
            log.debug("Created dataset %s with %d fragments at version %s", datasetUri, serializedFragments.size(), committed.version());
        }
    }

    // ===== Fragment Serialization (static methods for use by LancePageSink) =====

    public static List<String> serializeFragments(List<FragmentMetadata> fragments)
    {
        List<String> result = new ArrayList<>();
        for (FragmentMetadata fragment : fragments) {
            result.add(serializeFragment(fragment));
        }
        return result;
    }

    public static String serializeFragment(FragmentMetadata fragment)
    {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            ObjectOutputStream oos = new ObjectOutputStream(baos);
            oos.writeObject(fragment);
            oos.close();
            return Base64.getEncoder().encodeToString(baos.toByteArray());
        }
        catch (IOException e) {
            throw new RuntimeException("Failed to serialize FragmentMetadata", e);
        }
    }

    public static List<FragmentMetadata> deserializeFragments(List<String> serializedFragments)
    {
        List<FragmentMetadata> result = new ArrayList<>();
        for (String serialized : serializedFragments) {
            result.add(deserializeFragment(serialized));
        }
        return result;
    }

    public static FragmentMetadata deserializeFragment(String serialized)
    {
        try {
            byte[] bytes = Base64.getDecoder().decode(serialized);
            ByteArrayInputStream bais = new ByteArrayInputStream(bytes);
            ObjectInputStream ois = new ObjectInputStream(bais);
            return (FragmentMetadata) ois.readObject();
        }
        catch (IOException | ClassNotFoundException e) {
            throw new RuntimeException("Failed to deserialize FragmentMetadata", e);
        }
    }

    /**
     * Check if the exception is a Lance commit conflict or concurrent modification error.
     */
    private static boolean isCommitConflict(RuntimeException e)
    {
        // Check entire causal chain for conflict messages
        Throwable current = e;
        while (current != null) {
            String message = current.getMessage();
            if (message != null && (
                    message.toLowerCase(ENGLISH).contains("commit conflict") ||
                    message.toLowerCase(ENGLISH).contains("concurrent") ||
                    message.toLowerCase(ENGLISH).contains("version") ||
                    message.toLowerCase(ENGLISH).contains("conflict") ||
                    message.toLowerCase(ENGLISH).contains("not found"))) {
                return true;
            }
            // NullPointerException in Fragment/Dataset operations is also a sign of concurrent modification
            if (current instanceof NullPointerException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    // Lance DatasetNotFound is "Dataset at path {path} was not found".
    private static boolean isDatasetNotFound(RuntimeException e)
    {
        Throwable current = e;
        while (current != null) {
            String message = current.getMessage();
            if (current instanceof IllegalArgumentException
                    && message != null
                    && message.contains("Dataset at path ")
                    && message.contains(" was not found")) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
