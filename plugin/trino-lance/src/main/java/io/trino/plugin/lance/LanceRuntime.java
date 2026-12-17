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

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.RemovalListener;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.trino.spi.TrinoException;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import jakarta.annotation.PreDestroy;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.gaul.modernizer_maven_annotations.SuppressModernizer;
import org.lance.Branch;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.ManifestSummary;
import org.lance.ReadOptions;
import org.lance.Ref;
import org.lance.Session;
import org.lance.Tag;
import org.lance.Version;
import org.lance.ipc.LanceScanner;
import org.lance.ipc.ScanOptions;
import org.lance.namespace.LanceNamespace;
import org.lance.schema.LanceField;
import org.lance.schema.LanceSchema;

import java.io.Closeable;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.plugin.lance.LanceTableProperties.BLOB_COLUMNS;
import static io.trino.plugin.lance.LanceTableProperties.VECTOR_COLUMNS;
import static io.trino.spi.StandardErrorCode.INVALID_ARGUMENTS;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/**
 * Central runtime component for Lance connector.
 * Holds the Arrow allocator, namespace, and dataset/session caches.
 *
 * <p>Key design principles:
 * <ul>
 *   <li>Single lifecycle: All resources (allocator, namespace, caches) share the same lifecycle.</li>
 *   <li>Session sharing: Different datasets opened by the same user share the same session,
 *       improving cache hit rates for index and metadata caches.</li>
 *   <li>User isolation: Different users get different sessions, ensuring cache isolation.</li>
 *   <li>Version-aware: Datasets are cached by (user, path, version) to support snapshot isolation.</li>
 * </ul>
 */
@SuppressModernizer
public class LanceRuntime
        implements Closeable
{
    private static final Logger log = Logger.get(LanceRuntime.class);

    // Virtual "default" schema for single-level namespace mode
    public static final String DEFAULT_SCHEMA = "default";
    public static final String TABLE_PATH_SUFFIX = ".lance";

    private static final String ANONYMOUS_USER = "__anonymous__";

    // Core resources
    private final BufferAllocator allocator;
    private final LanceNamespace namespace;

    // Namespace configuration
    private final String root;
    private final boolean singleLevelNs;
    private final Optional<List<String>> parentPrefix;
    private final Map<String, String> namespaceStorageOptions;

    // Caches
    private final Cache<String, Session> sessionCache;
    private final Cache<DatasetCacheKey, Dataset> datasetCache;
    private final Long sessionIndexCacheSizeBytes;
    private final Long sessionMetadataCacheSizeBytes;

    @Inject
    public LanceRuntime(LanceConfig config, @LanceNamespaceProperties Map<String, String> namespaceProperties)
    {
        // Initialize allocator first - it's needed for namespace initialization
        this.allocator = new RootAllocator(
                RootAllocator.configBuilder()
                        .from(RootAllocator.defaultConfig())
                        .maxAllocation(Long.MAX_VALUE)
                        .build());

        // Parse namespace properties
        String impl = config.getImpl();
        Map<String, String> properties = new HashMap<>();
        Map<String, String> storageOpts = new HashMap<>();
        for (Map.Entry<String, String> entry : namespaceProperties.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith("lance.")) {
                String strippedKey = key.substring(6);
                properties.put(strippedKey, entry.getValue());
                if (strippedKey.startsWith("storage.")) {
                    storageOpts.put(strippedKey.substring(8), entry.getValue());
                }
            }
        }
        this.namespaceStorageOptions = storageOpts;

        // For DirectoryNamespace, ensure default settings are applied
        if ("dir".equals(impl)) {
            properties.putIfAbsent("manifest_enabled", "true");
            properties.putIfAbsent("dir_listing_enabled", "true");
        }

        // Initialize namespace
        this.namespace = LanceNamespace.connect(resolveImpl(impl), properties, allocator);
        this.root = properties.get("root");

        // Initialize namespace level handling
        this.singleLevelNs = config.isSingleLevelNs();
        String parent = config.getParent();
        if (parent != null && !parent.isEmpty()) {
            this.parentPrefix = Optional.of(Arrays.asList(parent.split("\\$")));
        }
        else {
            this.parentPrefix = Optional.empty();
        }

        // Initialize caches
        this.sessionIndexCacheSizeBytes = config.getCacheSessionIndexCacheSizeBytes();
        this.sessionMetadataCacheSizeBytes = config.getCacheSessionMetadataCacheSizeBytes();

        this.sessionCache = CacheBuilder.newBuilder()
                .maximumSize(config.getCacheSessionMaxEntries())
                .expireAfterAccess(config.getCacheSessionTtlMinutes(), TimeUnit.MINUTES)
                .removalListener((RemovalListener<String, Session>) notification -> {
                    Session session = notification.getValue();
                    if (session != null && !session.isClosed()) {
                        log.debug("Closing expired session for user: %s", notification.getKey());
                        session.close();
                    }
                })
                .build();

        this.datasetCache = CacheBuilder.newBuilder()
                .maximumSize(config.getCacheDatasetMaxEntries())
                .expireAfterAccess(config.getCacheDatasetTtlMinutes(), TimeUnit.MINUTES)
                .removalListener((RemovalListener<DatasetCacheKey, Dataset>) notification -> {
                    Dataset dataset = notification.getValue();
                    if (dataset != null) {
                        try {
                            dataset.close();
                        }
                        catch (Exception e) {
                            log.warn(e, "Failed to close cached dataset");
                        }
                    }
                })
                .build();

        log.info("LanceRuntime initialized: impl=%s, root=%s, singleLevelNs=%s, maxSessions=%d, maxDatasets=%d",
                impl, root, singleLevelNs, config.getCacheSessionMaxEntries(), config.getCacheDatasetMaxEntries());
    }

    // ================== Core Accessors ==================

    public BufferAllocator getAllocator()
    {
        return allocator;
    }

    public LanceNamespace getNamespace()
    {
        return namespace;
    }

    public boolean isSingleLevelNs()
    {
        return singleLevelNs;
    }

    public Optional<List<String>> getParentPrefix()
    {
        return parentPrefix;
    }

    public Map<String, String> getNamespaceStorageOptions()
    {
        return new HashMap<>(namespaceStorageOptions);
    }

    // ================== Namespace Utilities ==================

    /**
     * Transform Trino schema name to Lance namespace identifier.
     * In single-level mode, "default" maps to empty (root).
     * Otherwise, adds parent prefix if configured.
     */
    public List<String> trinoSchemaToLanceNamespace(String schema)
    {
        if (singleLevelNs) {
            return Collections.emptyList();
        }
        List<String> namespaceId = List.of(schema);
        return addParentPrefix(namespaceId);
    }

    /**
     * Short names of the lance-namespace-impls implementations. lance-namespace-core only knows
     * "dir" and "rest"; the others resolve here when their class is on the plugin's classpath
     * (polaris ships with the plugin; glue, hive2, hive3, unity and iceberg need their jars added).
     */
    static final Map<String, String> IMPL_SHORT_NAMES = Map.of(
            "polaris", "org.lance.namespace.polaris.PolarisNamespace",
            "glue", "org.lance.namespace.glue.GlueNamespace",
            "hive2", "org.lance.namespace.hive2.Hive2Namespace",
            "hive3", "org.lance.namespace.hive3.Hive3Namespace",
            "unity", "org.lance.namespace.unity.UnityNamespace",
            "iceberg", "org.lance.namespace.iceberg.IcebergNamespace");

    static String resolveImpl(String impl)
    {
        String className = IMPL_SHORT_NAMES.get(impl);
        if (className == null) {
            return impl;
        }
        try {
            Class.forName(className, false, LanceRuntime.class.getClassLoader());
        }
        catch (ClassNotFoundException e) {
            throw new IllegalArgumentException(format(
                    "lance.impl=%s needs %s, which is not on the Lance plugin's classpath: add the lance-namespace-%s jar to the plugin directory",
                    impl, className, impl));
        }
        return className;
    }

    /**
     * Add parent prefix for 3+ level namespaces.
     */
    public List<String> addParentPrefix(List<String> namespaceId)
    {
        if (parentPrefix.isEmpty()) {
            return namespaceId;
        }
        List<String> result = new ArrayList<>(parentPrefix.get());
        result.addAll(namespaceId);
        return result;
    }

    /**
     * Convert a Trino SchemaTableName to a Lance table identifier.
     */
    public List<String> getTableId(String schemaName, String tableName)
    {
        List<String> tableId = new ArrayList<>();
        if (parentPrefix.isPresent()) {
            tableId.addAll(parentPrefix.get());
        }
        if (!singleLevelNs) {
            tableId.add(schemaName);
        }
        tableId.add(tableName);
        return tableId;
    }

    // ================== Session Management ==================

    private Session getOrCreateSession(String userIdentity)
    {
        String key = normalizeUserIdentity(userIdentity);
        try {
            return sessionCache.get(key, () -> {
                log.debug("Creating new session for user: %s", key);
                Session.Builder builder = Session.builder();
                if (sessionIndexCacheSizeBytes != null) {
                    builder.indexCacheSizeBytes(sessionIndexCacheSizeBytes);
                }
                if (sessionMetadataCacheSizeBytes != null) {
                    builder.metadataCacheSizeBytes(sessionMetadataCacheSizeBytes);
                }
                return builder.build();
            });
        }
        catch (ExecutionException e) {
            log.error(e, "Failed to create session for user: %s", key);
            throw new RuntimeException("Failed to create Lance session", e);
        }
    }

    private static String normalizeUserIdentity(String userIdentity)
    {
        return (userIdentity == null || userIdentity.isEmpty()) ? ANONYMOUS_USER : userIdentity;
    }

    // ================== Dataset Access ==================

    public Dataset getDataset(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        DatasetCacheKey key = new DatasetCacheKey(userIdentity, tablePath, version);
        try {
            return datasetCache.get(key, () -> openDataset(userIdentity, tablePath, version, storageOptions));
        }
        catch (ExecutionException e) {
            throw new RuntimeException("Failed to open dataset: " + tablePath, e);
        }
    }

    public Dataset openDatasetDirect(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        return openDataset(userIdentity, tablePath, version, storageOptions);
    }

    private Dataset openDataset(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        log.debug("Opening dataset: path=%s, version=%s, user=%s", tablePath, version, userIdentity);

        Session session = getOrCreateSession(userIdentity);

        ReadOptions.Builder optionsBuilder = new ReadOptions.Builder()
                .setSession(session);

        if (version != null) {
            optionsBuilder.setVersion(version);
        }

        if (storageOptions != null && !storageOptions.isEmpty()) {
            optionsBuilder.setStorageOptions(storageOptions);
        }

        // Use our shared allocator instead of letting Dataset create its own.
        // This prevents the allocator from being closed when datasets are closed,
        // which would break concurrent operations that are still using scanners.
        return Dataset.open().allocator(allocator).uri(tablePath).readOptions(optionsBuilder.build()).build();
    }

    public long getLatestVersion(String userIdentity, String tablePath, Map<String, String> storageOptions)
    {
        try (Dataset dataset = openDatasetDirect(userIdentity, tablePath, null, storageOptions)) {
            return dataset.version();
        }
    }

    public boolean versionExists(String userIdentity, String tablePath,
            long version, Map<String, String> storageOptions)
    {
        try (Dataset dataset = openDatasetDirect(userIdentity, tablePath, null, storageOptions)) {
            List<Version> versions = dataset.listVersions();
            return versions.stream().anyMatch(v -> v.getId() == version);
        }
    }

    public Optional<Long> getVersionAtTimestamp(String userIdentity, String tablePath,
            long timestampMillis, Map<String, String> storageOptions)
    {
        try (Dataset dataset = openDatasetDirect(userIdentity, tablePath, null, storageOptions)) {
            List<Version> versions = dataset.listVersions();

            Version bestMatch = null;
            for (Version version : versions) {
                long versionTimestamp = version.getDataTime().toInstant().toEpochMilli();
                if (versionTimestamp <= timestampMillis) {
                    if (bestMatch == null || version.getId() > bestMatch.getId()) {
                        bestMatch = version;
                    }
                }
            }

            if (bestMatch != null) {
                log.debug("Found version %d at timestamp %s for requested time %s",
                        bestMatch.getId(),
                        bestMatch.getDataTime(),
                        Instant.ofEpochMilli(timestampMillis));
                return Optional.of(bestMatch.getId());
            }

            log.debug("No version found at or before timestamp %s", Instant.ofEpochMilli(timestampMillis));
            return Optional.empty();
        }
    }

    public ResolvedLanceRef resolveNamedRef(String userIdentity, String tablePath,
            Map<String, String> storageOptions, String refName)
    {
        if (refName.isEmpty()) {
            throw new TrinoException(INVALID_ARGUMENTS, "Lance ref name must not be empty");
        }

        try (Dataset dataset = openDatasetDirect(userIdentity, tablePath, null, storageOptions)) {
            Branch branch = findBranch(dataset, refName);
            Tag tag = findTag(dataset, refName);
            // The branch list omits main. A tag named main still conflicts with it.
            if (tag != null && (branch != null || "main".equals(refName))) {
                throw new TrinoException(INVALID_ARGUMENTS, "Lance ref '" + refName + "' is both a branch and a tag");
            }
            if (branch != null) {
                CheckedOut head = branchHead(dataset, refName);
                return new ResolvedLanceRef(refName, head.version(), refName, head.uri());
            }
            if (tag != null) {
                String branchName = owningBranch(tag);
                if (branchName == null) {
                    return new ResolvedLanceRef(refName, tag.getVersion(), null, null);
                }
                CheckedOut pinned = checkout(dataset, Ref.ofBranch(branchName, tag.getVersion()));
                return new ResolvedLanceRef(refName, pinned.version(), branchName, pinned.uri());
            }
            if ("main".equals(refName)) {
                return new ResolvedLanceRef("main", dataset.version(), null, null);
            }
            throw new TrinoException(INVALID_ARGUMENTS, "Lance ref does not exist: " + refName);
        }
    }

    public List<LanceRef> listRefs(String userIdentity, String tablePath, Map<String, String> storageOptions)
    {
        try (Dataset dataset = openDatasetDirect(userIdentity, tablePath, null, storageOptions)) {
            List<Branch> branches = new ArrayList<>(dataset.branches().list());
            branches.sort(Comparator.comparing(Branch::getName));

            List<LanceRef> refs = new ArrayList<>();
            refs.add(new LanceRef("main", LanceRef.BRANCH, dataset.version(), null));
            for (Branch branch : branches) {
                refs.add(new LanceRef(
                        branch.getName(),
                        LanceRef.BRANCH,
                        branchHead(dataset, branch.getName()).version(),
                        branch.getParentBranch().orElse(null)));
            }

            List<Tag> tags = new ArrayList<>(dataset.tags().list());
            tags.sort(Comparator.comparing(Tag::getName));
            for (Tag tag : tags) {
                refs.add(new LanceRef(tag.getName(), LanceRef.TAG, tag.getVersion(), owningBranch(tag)));
            }
            return List.copyOf(refs);
        }
    }

    private static Branch findBranch(Dataset dataset, String name)
    {
        for (Branch branch : dataset.branches().list()) {
            if (name.equals(branch.getName())) {
                return branch;
            }
        }
        return null;
    }

    private static Tag findTag(Dataset dataset, String name)
    {
        for (Tag tag : dataset.tags().list()) {
            if (name.equals(tag.getName())) {
                return tag;
            }
        }
        return null;
    }

    private static String owningBranch(Tag tag)
    {
        // A tag on main has no branch, or the branch is named main.
        return tag.getBranch()
                .filter(name -> !name.isEmpty() && !"main".equals(name))
                .orElse(null);
    }

    private static CheckedOut branchHead(Dataset dataset, String branchName)
    {
        // parentVersion is the fork point. The checked-out version is the head.
        return checkout(dataset, Ref.ofBranch(branchName));
    }

    private static CheckedOut checkout(Dataset dataset, Ref ref)
    {
        Dataset checkedOut = dataset.checkout(ref);
        try {
            return new CheckedOut(checkedOut.version(), checkedOut.uri());
        }
        finally {
            // checkout may return the same dataset. Closing that would close the caller.
            if (checkedOut != dataset) {
                checkedOut.close();
            }
        }
    }

    // ================== Fragment Access ==================

    public List<Fragment> getFragments(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        Dataset dataset = getDataset(userIdentity, tablePath, version, storageOptions);
        return dataset.getFragments();
    }

    // ================== Schema Access ==================

    public Schema getSchema(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        Dataset dataset = getDataset(userIdentity, tablePath, version, storageOptions);
        return dataset.getSchema();
    }

    public LanceSchema getLanceSchema(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        Dataset dataset = getDataset(userIdentity, tablePath, version, storageOptions);
        return dataset.getLanceSchema();
    }

    public static Map<String, Object> getTableProperties(Schema arrowSchema)
    {
        ImmutableMap.Builder<String, Object> properties = ImmutableMap.builder();
        List<String> blobColumns = getBlobColumnsFromSchema(arrowSchema);
        if (!blobColumns.isEmpty()) {
            properties.put(BLOB_COLUMNS, String.join(", ", blobColumns));
        }

        String vectorColumns = arrowSchema.getFields().stream()
                .filter(field -> field.getType() instanceof ArrowType.FixedSizeList)
                .map(field -> "%s:%s".formatted(field.getName(), ((ArrowType.FixedSizeList) field.getType()).getListSize()))
                .collect(Collectors.joining(", "));
        if (!vectorColumns.isEmpty()) {
            properties.put(VECTOR_COLUMNS, vectorColumns);
        }

        // TODO Expose file_format_version properties
        return properties.buildOrThrow();
    }

    public Map<String, ColumnHandle> getColumnHandles(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        LanceSchema lanceSchema = getLanceSchema(userIdentity, tablePath, version, storageOptions);
        Schema arrowSchema = getSchema(userIdentity, tablePath, version, storageOptions);
        return getColumnHandles(lanceSchema, arrowSchema);
    }

    private static Map<String, ColumnHandle> getColumnHandles(LanceSchema lanceSchema, Schema arrowSchema)
    {
        List<String> blobColumns = getBlobColumnsFromSchema(arrowSchema);

        Map<String, ColumnHandle> result = new LinkedHashMap<>();

        for (LanceField f : lanceSchema.fields()) {
            boolean isBlob = blobColumns.contains(f.getName()) || BlobUtils.isBlobField(f);
            result.put(f.getName(), LanceColumnHandle.builder(f.getName())
                    .setTrinoType(LanceColumnHandle.toTrinoType(f))
                    .setNullable(f.isNullable())
                    .setFieldId(f.getId())
                    .setBlob(isBlob)
                    .build());

            if (isBlob) {
                String posColumnName = BlobUtils.getBlobPositionColumnName(f.getName());
                String sizeColumnName = BlobUtils.getBlobSizeColumnName(f.getName());

                result.put(posColumnName, LanceColumnHandle.optional(posColumnName)
                        .setTrinoType(BIGINT)
                        .setBlobVirtualColumnType(BlobUtils.BlobVirtualColumnType.POSITION)
                        .setBaseBlobColumnName(f.getName())
                        .build());

                result.put(sizeColumnName, LanceColumnHandle.optional(sizeColumnName)
                        .setTrinoType(BIGINT)
                        .setBlobVirtualColumnType(BlobUtils.BlobVirtualColumnType.SIZE)
                        .setBaseBlobColumnName(f.getName())
                        .build());
            }
        }

        return result;
    }

    public List<LanceColumnHandle> getColumnHandleList(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        LanceSchema lanceSchema = getLanceSchema(userIdentity, tablePath, version, storageOptions);
        Schema arrowSchema = getSchema(userIdentity, tablePath, version, storageOptions);
        List<String> blobColumns = getBlobColumnsFromSchema(arrowSchema);

        List<LanceColumnHandle> result = new ArrayList<>();

        for (LanceField f : lanceSchema.fields()) {
            boolean isBlob = blobColumns.contains(f.getName()) || BlobUtils.isBlobField(f);
            result.add(LanceColumnHandle.builder(f.getName())
                    .setTrinoType(LanceColumnHandle.toTrinoType(f))
                    .setNullable(f.isNullable())
                    .setFieldId(f.getId())
                    .setBlob(isBlob)
                    .build());

            if (isBlob) {
                result.add(LanceColumnHandle.optional(BlobUtils.getBlobPositionColumnName(f.getName()))
                        .setTrinoType(BIGINT)
                        .setBlobVirtualColumnType(BlobUtils.BlobVirtualColumnType.POSITION)
                        .setBaseBlobColumnName(f.getName())
                        .build());

                result.add(LanceColumnHandle.optional(BlobUtils.getBlobSizeColumnName(f.getName()))
                        .setTrinoType(BIGINT)
                        .setBlobVirtualColumnType(BlobUtils.BlobVirtualColumnType.SIZE)
                        .setBaseBlobColumnName(f.getName())
                        .build());
            }
        }

        return result;
    }

    private static List<String> getBlobColumnsFromSchema(Schema schema)
    {
        return schema.getFields().stream()
                .filter(BlobUtils::isBlobArrowField)
                .map(Field::getName)
                .collect(toImmutableList());
    }

    public List<ColumnMetadata> getColumnMetadata(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        LanceSchema lanceSchema = getLanceSchema(userIdentity, tablePath, version, storageOptions);
        Schema arrowSchema = getSchema(userIdentity, tablePath, version, storageOptions);
        return getColumnMetadata(lanceSchema, arrowSchema);
    }

    public static List<ColumnMetadata> getColumnMetadata(LanceSchema lanceSchema, Schema arrowSchema)
    {
        Map<String, ColumnHandle> columnHandles = getColumnHandles(lanceSchema, arrowSchema);
        return columnHandles.values().stream()
                .map(c -> ((LanceColumnHandle) c).getColumnMetadata())
                .collect(toImmutableList());
    }

    public ManifestSummary getManifestSummary(String userIdentity, String tablePath, Long version,
            Map<String, String> storageOptions)
    {
        Dataset dataset = getDataset(userIdentity, tablePath, version, storageOptions);
        return dataset.getVersion().getManifestSummary();
    }

    // ================== Cache Invalidation ==================

    public void invalidate(String userIdentity, String tablePath)
    {
        log.debug("Invalidating cache for user=%s, table=%s", userIdentity, tablePath);

        String normalizedUser = normalizeUserIdentity(userIdentity);

        datasetCache.asMap().keySet().removeIf(key ->
                Objects.equals(key.userIdentity, normalizedUser) &&
                        Objects.equals(key.tablePath, tablePath));
    }

    // ================== Scanner Operations ==================

    public LanceScanner openDatasetScanner(String userIdentity, String tablePath, Long version,
            Optional<List<Integer>> fragmentIds, ScanOptions scanOptions, Map<String, String> storageOptions)
    {
        Dataset dataset = getDataset(userIdentity, tablePath, version, storageOptions);

        return dataset.newScan(scanOptionsWithFragmentIds(scanOptions, fragmentIds));
    }

    private static ScanOptions scanOptionsWithFragmentIds(ScanOptions scanOptions, Optional<List<Integer>> fragmentIds)
    {
        requireNonNull(scanOptions, "scanOptions is null");
        requireNonNull(fragmentIds, "fragmentIds is null");

        return new ScanOptions(
                fragmentIds.map(List::copyOf),
                scanOptions.getBatchSize(),
                scanOptions.getColumns().map(List::copyOf),
                scanOptions.getFilter(),
                scanOptions.getSubstraitFilter().map(ByteBuffer::duplicate),
                scanOptions.getLimit(),
                scanOptions.getOffset(),
                scanOptions.getNearest(),
                scanOptions.getFullTextQuery(),
                scanOptions.isPrefilter(),
                scanOptions.isWithRowId(),
                scanOptions.isWithRowAddress(),
                scanOptions.getBatchReadahead(),
                scanOptions.getColumnOrderings().map(List::copyOf),
                scanOptions.isUseScalarIndex(),
                scanOptions.getSubstraitAggregate().map(ByteBuffer::duplicate),
                scanOptions.isCollectStats());
    }

    // ================== Lifecycle ==================

    @Override
    @PreDestroy
    public void close()
    {
        log.info("Closing LanceRuntime: %d sessions, %d datasets", sessionCache.size(), datasetCache.size());

        // Close datasets first
        datasetCache.asMap().forEach((key, dataset) -> {
            if (dataset != null) {
                try {
                    dataset.close();
                }
                catch (Exception e) {
                    log.warn(e, "Failed to close dataset during shutdown");
                }
            }
        });
        datasetCache.invalidateAll();

        // Close sessions
        sessionCache.asMap().forEach((key, session) -> {
            if (session != null && !session.isClosed()) {
                session.close();
            }
        });
        sessionCache.invalidateAll();

        // Close namespace
        if (namespace instanceof Closeable closeable) {
            try {
                closeable.close();
            }
            catch (Exception e) {
                log.warn(e, "Failed to close namespace");
            }
        }

        // Note: We intentionally do NOT close the allocator here.
        // Page sources may still be using the allocator asynchronously.
        // Arrow allocators just manage memory and will be cleaned up on JVM exit.
    }

    // ================== Cache Key ==================

    private static class DatasetCacheKey
    {
        private final String userIdentity;
        private final String tablePath;
        private final Long version;

        DatasetCacheKey(String userIdentity, String tablePath, Long version)
        {
            this.userIdentity = normalizeUserIdentity(userIdentity);
            this.tablePath = tablePath;
            this.version = version;
        }

        @Override
        public boolean equals(Object o)
        {
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            DatasetCacheKey that = (DatasetCacheKey) o;
            return Objects.equals(userIdentity, that.userIdentity) &&
                    Objects.equals(tablePath, that.tablePath) &&
                    Objects.equals(version, that.version);
        }

        @Override
        public int hashCode()
        {
            return Objects.hash(userIdentity, tablePath, version);
        }
    }

    // readUri is null on main. version belongs to that dataset.
    public record ResolvedLanceRef(String refName, long version, String branchName, String readUri) {}

    private record CheckedOut(long version, String uri) {}

    public record LanceRef(String name, String type, long version, String branch)
    {
        public static final String BRANCH = "BRANCH";
        public static final String TAG = "TAG";
    }
}
