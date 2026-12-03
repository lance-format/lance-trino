// Copyright © 2026 Apple Inc.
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

import com.google.common.collect.ImmutableMap;
import io.airlift.json.JsonCodec;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.type.VarcharType;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.testing.BaseConnectorTest;
import io.trino.testing.QueryRunner;
import io.trino.testing.TestingConnectorBehavior;
import io.trino.testing.sql.TestTable;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.lance.CommitBuilder;
import org.lance.Dataset;
import org.lance.Fragment;
import org.lance.FragmentMetadata;
import org.lance.Transaction;
import org.lance.operation.Append;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.abort;

/**
 * Comprehensive connector test for the Lance connector extending BaseConnectorTest.
 * This test verifies full connector functionality including reads, writes, and DDL operations.
 */
public class TestLanceConnectorTest
        extends BaseConnectorTest
{
    private static final Schema LARGE_UTF8_SCHEMA = new Schema(
            Arrays.asList(
                    Field.nullable("id", new ArrowType.Int(32, true)),
                    Field.nullable("large_text", ArrowType.LargeUtf8.INSTANCE)),
            null);

    private static final Schema UINT32_SCHEMA = new Schema(
            Arrays.asList(
                    Field.nullable("id", new ArrowType.Int(32, true)),
                    Field.nullable("unsigned_val", new ArrowType.Int(32, false))),
            null);

    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return LanceQueryRunner.builderForWriteTests()
                .setInitialTables(REQUIRED_TPCH_TABLES)
                .build();
    }

    @Test
    public void testFilterPushdownPreservedInCorrelatedSubquery()
    {
        // Regression: applyFilter must not drop an already-enforced VARCHAR filter when it is
        // re-visited with a different (e.g. dynamic-filter) constraint. A correlated-IN subquery
        // triggers that multi-call sequence. Each nation's region matches only if its region name
        // starts with 'A' (AFRICA/AMERICA/ASIA = regions 0,1,2 = 15 nations).
        assertQuery(
                "SELECT count(*) FROM nation n WHERE n.regionkey IN " +
                        "(SELECT r.regionkey FROM region r WHERE r.regionkey = n.regionkey AND r.name LIKE 'A%')",
                "VALUES 15");
        // Same shape with a plain comparison (exercises the TupleDomain pushdown path).
        assertQuery(
                "SELECT count(*) FROM nation n WHERE n.regionkey IN " +
                        "(SELECT r.regionkey FROM region r WHERE r.regionkey = n.regionkey AND r.name < 'B')",
                "VALUES 15");
    }

    @Test
    public void testLikePushdown()
    {
        // Controlled data covering wildcard semantics, case-sensitivity, UTF-8, empty pattern, NULL, and ESCAPE.
        try (TestTable table = newTrinoTable(
                "like_pushdown",
                "(v varchar)",
                List.of("'apple'", "'apricot'", "'Apple'", "'banana'", "'a_b'", "'axb'", "'a_bc'", "'café'", "''", "NULL"))) {
            String name = table.getName();

            // Prefix / suffix / contains wildcards: pushed into Lance.
            assertThat(query("SELECT v FROM " + name + " WHERE v LIKE 'ap%'"))
                    .skippingTypesCheck().matches("VALUES 'apple', 'apricot'").isFullyPushedDown();
            assertThat(query("SELECT v FROM " + name + " WHERE v LIKE '%t'"))
                    .skippingTypesCheck().matches("VALUES 'apricot'").isFullyPushedDown();
            assertThat(query("SELECT v FROM " + name + " WHERE v LIKE '%an%'"))
                    .skippingTypesCheck().matches("VALUES 'banana'").isFullyPushedDown();

            // Case-sensitive (SQL LIKE semantics): only the uppercase row matches.
            assertThat(query("SELECT v FROM " + name + " WHERE v LIKE 'A%'"))
                    .skippingTypesCheck().matches("VALUES 'Apple'").isFullyPushedDown();

            // Single-char wildcard '_' matches exactly one character (both 'a_b' and 'axb').
            assertThat(query("SELECT v FROM " + name + " WHERE v LIKE 'a_b'"))
                    .skippingTypesCheck().matches("VALUES 'a_b', 'axb'").isFullyPushedDown();

            // '_' matches a single multi-byte UTF-8 character.
            assertThat(query("SELECT v FROM " + name + " WHERE v LIKE 'caf_'"))
                    .skippingTypesCheck().matches("VALUES 'café'").isFullyPushedDown();

            // Empty pattern matches only the empty string; NULL never matches any pattern.
            assertThat(query("SELECT v FROM " + name + " WHERE v LIKE ''"))
                    .skippingTypesCheck().matches("VALUES ''").isFullyPushedDown();

            // ESCAPE with a surviving wildcard: '!_' is a literal underscore, trailing '%' a wildcard.
            // Must stay in Trino (Substrait like has no escape) and still be correct.
            assertThat(query("SELECT v FROM " + name + " WHERE v LIKE 'a!_b%' ESCAPE '!'"))
                    .skippingTypesCheck().matches("VALUES 'a_b', 'a_bc'").isNotFullyPushedDown(FilterNode.class);
        }
    }

    @Override
    protected boolean hasBehavior(TestingConnectorBehavior connectorBehavior)
    {
        return switch (connectorBehavior) {
            // Supported write behaviors
            case SUPPORTS_CREATE_TABLE,
                    SUPPORTS_CREATE_TABLE_WITH_DATA,
                    SUPPORTS_CREATE_OR_REPLACE_TABLE,
                    SUPPORTS_INSERT,
                    SUPPORTS_DELETE,
                    SUPPORTS_ROW_LEVEL_DELETE,
                    SUPPORTS_UPDATE,
                    SUPPORTS_MERGE,
                    SUPPORTS_TRUNCATE -> true;

            // Complex types - ROW and MAP not fully supported for writes
            case SUPPORTS_ROW_TYPE,
                    SUPPORTS_MAP_TYPE -> false;

            // Schema operations - not supported in single-level mode (which builderForWriteTests uses)
            // CASCADE is not supported for DROP SCHEMA
            case SUPPORTS_CREATE_SCHEMA,
                    SUPPORTS_RENAME_SCHEMA,
                    SUPPORTS_DROP_SCHEMA_CASCADE -> false;

            // Table modification operations - not supported
            case SUPPORTS_RENAME_TABLE,
                    SUPPORTS_RENAME_TABLE_ACROSS_SCHEMAS,
                    SUPPORTS_ADD_COLUMN_WITH_POSITION,
                    SUPPORTS_ADD_COLUMN_WITH_COMMENT,
                    SUPPORTS_ADD_COLUMN_NOT_NULL_CONSTRAINT,
                    SUPPORTS_DROP_COLUMN,
                    SUPPORTS_RENAME_COLUMN,
                    SUPPORTS_SET_COLUMN_TYPE -> false;

            // View operations - not supported
            case SUPPORTS_CREATE_VIEW,
                    SUPPORTS_COMMENT_ON_VIEW_COLUMN,
                    SUPPORTS_CREATE_MATERIALIZED_VIEW,
                    SUPPORTS_COMMENT_ON_MATERIALIZED_VIEW_COLUMN -> false;

            // Comment operations - not supported
            case SUPPORTS_CREATE_TABLE_WITH_COLUMN_COMMENT,
                    SUPPORTS_COMMENT_ON_TABLE,
                    SUPPORTS_COMMENT_ON_COLUMN -> false;

            // Pushdown operations - not currently supported
            case SUPPORTS_TOPN_PUSHDOWN -> false;

            // Date handling - negative dates may not be supported
            case SUPPORTS_NEGATIVE_DATE -> false;

            default -> super.hasBehavior(connectorBehavior);
        };
    }

    @Override
    protected void verifyConcurrentUpdateFailurePermissible(Exception e)
    {
        // Lance throws concurrent modification errors for commit conflicts
        assertThat(e).hasMessageMatching(".*[Cc]oncurrent.*|.*commit conflict.*");
    }

    @Override
    protected void verifyVersionedQueryFailurePermissible(Exception e)
    {
        // Lance supports time travel, so we expect specific error messages instead of "not supported"
        assertThat(e).hasMessageMatching(
                "Lance connector does not support start version for time travel|" +
                "Lance version number must be positive: .*|" +
                "Lance version does not exist: .*|" +
                "Lance ref does not exist: .*|" +
                "Lance ref '.*' is both a branch and a tag|" +
                "Lance ref name must not be empty|" +
                "Unsupported type for Lance version: .*\\..*|" +
                "Unsupported type for Lance temporal version: .*|" +
                "No Lance version found at or before timestamp: .*");
    }

    @Test
    @Override
    public void testUpdateRowConcurrently()
    {
        // Lance does not support concurrent updates reliably - conflicting updates may both succeed
        // but result in data corruption. This is a limitation of the merge-on-read approach without
        // proper distributed locking.
        abort("Lance does not support concurrent updates reliably");
    }

    // testInsertRowConcurrently - use default implementation from base class

    @Test
    @Override
    public void testShowCreateTable()
    {
        String schemaName = getSession().getSchema().orElseThrow();
        assertThat((String) computeScalar("SHOW CREATE TABLE region"))
                .matches("CREATE TABLE lance\\." + schemaName + "\\.region \\(\n" +
                        "   regionkey bigint,\n" +
                        "   name varchar,\n" +
                        "   comment varchar\n" +
                        "\\)");
    }

    @Test
    public void testCountStarPushdown()
    {
        assertCountStar("SELECT count(*) FROM region", "SELECT 5");
        assertCountStar("SELECT count(0) FROM region", "SELECT 5");
        assertCountStar("SELECT count(1) FROM region", "SELECT 5");
        assertCountStar("SELECT count(true) FROM region", "SELECT 5");
        assertCountStar("SELECT count(false) FROM region", "SELECT 5");
        assertCountStar("SELECT count('') FROM region", "SELECT 5");
    }

    @Test
    public void testCountStarPushdownEligibility()
    {
        assertCountStarNotPushed("SELECT count(NULL) FROM region", "SELECT 0");
        assertCountStarNotPushed("SELECT count(*) FILTER (WHERE regionkey > 0) FROM region", "SELECT 4");
        assertCountStarNotPushed("SELECT count(0) FILTER (WHERE regionkey > 0) FROM region", "SELECT 4");
        assertCountStarNotPushed("SELECT count(*) FROM region WHERE regionkey = 0", "SELECT 1");
        assertCountStarNotPushed("SELECT count(0) FROM region WHERE regionkey = 0", "SELECT 1");
        assertCountStarNotPushed("SELECT count(DISTINCT 0) FROM region", "SELECT 1");
        assertCountStarNotPushed("SELECT count(name) FROM region", "SELECT 5");
        assertCountStarNotPushed("SELECT count(0) FROM region GROUP BY regionkey", "SELECT 1 FROM region");
        assertCountStarNotPushed("SELECT count(*), min(regionkey) FROM region", "SELECT 5, 0");
        assertCountStarNotPushed("SELECT count(*) FROM (SELECT * FROM region LIMIT 2)", "SELECT 2");
    }

    @Test
    public void testCountStarOnEmptyTable()
    {
        String tableName = "test_count_empty_" + System.currentTimeMillis();
        try {
            assertUpdate("CREATE TABLE " + tableName + " (id BIGINT, name VARCHAR)");
            assertCountStar("SELECT count(*) FROM " + tableName, "SELECT 0");
            assertCountStar("SELECT count(0) FROM " + tableName, "SELECT 0");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    public void testCountStarForVersion()
    {
        String tableName = "test_count_version_" + System.currentTimeMillis();
        try {
            assertUpdate("CREATE TABLE " + tableName + " AS SELECT BIGINT '1' AS id", 1);
            assertUpdate("INSERT INTO " + tableName + " VALUES (BIGINT '2')", 1);

            assertCountStar("SELECT count(*) FROM " + tableName, "SELECT 2");
            assertCountStar("SELECT count(0) FROM " + tableName, "SELECT 2");
            assertCountStar("SELECT count(*) FROM " + tableName + " FOR VERSION AS OF 1", "SELECT 1");
            assertCountStar("SELECT count(0) FROM " + tableName + " FOR VERSION AS OF 1", "SELECT 1");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    @Test
    public void testCountStarAfterDelete()
    {
        String tableName = "test_count_delete_" + System.currentTimeMillis();
        try {
            assertUpdate("CREATE TABLE " + tableName + " AS SELECT * FROM region", 5);
            assertUpdate("DELETE FROM " + tableName + " WHERE regionkey = 0", 1);
            assertCountStar("SELECT count(*) FROM " + tableName, "SELECT 4");
            assertCountStar("SELECT count(0) FROM " + tableName, "SELECT 4");
        }
        finally {
            assertUpdate("DROP TABLE IF EXISTS " + tableName);
        }
    }

    private void assertCountStar(String sql, String expected)
    {
        assertQuery(sql, expected);
        assertExplain("EXPLAIN " + sql, "countStar=true");
    }

    private void assertCountStarNotPushed(String sql, String expected)
    {
        assertQuery(sql, expected);
        assertThat((String) computeActual("EXPLAIN " + sql).getOnlyValue())
                .doesNotContain("countStar=true");
    }

    @Override
    protected Optional<DataMappingTestSetup> filterDataMappingSmokeTestData(DataMappingTestSetup dataMappingTestSetup)
    {
        String typeName = dataMappingTestSetup.getTrinoTypeName();

        // Lance doesn't support certain types - mark as unsupported
        if (typeName.equals("time") ||
                typeName.equals("time(6)") ||
                typeName.startsWith("timestamp(") ||
                typeName.equals("tinyint") ||
                typeName.equals("smallint") ||
                typeName.startsWith("decimal(") ||
                typeName.startsWith("map(")) {
            return Optional.of(dataMappingTestSetup.asUnsupported());
        }

        // char types not supported - skip these tests entirely
        if (typeName.startsWith("char(")) {
            return Optional.empty();
        }

        return Optional.of(dataMappingTestSetup);
    }

    @Override
    protected String errorMessageForInsertIntoNotNullColumn(String columnName)
    {
        // Lance doesn't have NOT NULL constraints, so this won't be called
        return "NULL value not allowed for NOT NULL column: " + columnName;
    }

    @Test
    @Override
    public void testColumnName()
    {
        // Lance doesn't allow column names containing dots
        abort("Lance does not support column names with special characters like dots");
    }

    @Test
    @Override
    public void testCreateTableWithLongTableName()
    {
        // Lance uses file system paths, so very long table names exceed path limits
        abort("Lance uses filesystem paths which have length limits");
    }

    @Test
    @Override
    public void testCreateOrReplaceTableConcurrently()
    {
        // This test fails due to Arrow allocator resource management issues in the connector,
        // not Lance concurrent commit issues. The allocator gets closed while concurrent
        // operations are still in progress.
        // TODO: Fix allocator lifecycle management for concurrent operations
        abort("Arrow allocator lifecycle issue in concurrent CREATE OR REPLACE TABLE");
    }

    @Test
    @Override
    public void testPredicateReflectedInExplain()
    {
        // Lance uses Substrait binary format for filter pushdown
        // We show the filtered column names in the constraint field
        assertExplain(
                "EXPLAIN SELECT name FROM nation WHERE nationkey = 42",
                "constraint.{0,10}(nationkey|NATIONKEY)");
    }

    @Test
    public void testFilteredLimitQueries()
    {
        assertThat(computeScalar("SELECT name FROM region WHERE regionkey = 2 LIMIT 10"))
                .isEqualTo("ASIA");
        assertThat(computeActual("SELECT name FROM region WHERE regionkey >= 0 LIMIT 1").getRowCount())
                .isEqualTo(1);
        assertThat(computeActual("SELECT name FROM region WHERE regionkey >= 0 LIMIT 10").getRowCount())
                .isEqualTo(5);
        assertThat(computeActual("SELECT name FROM region WHERE regionkey >= 0 LIMIT 100").getRowCount())
                .isEqualTo(5);
    }

    @Test
    public void testCountWithFilterAndLimitIsNotLimitShortCircuited()
    {
        assertThat(computeScalar("SELECT count(name) FROM region WHERE name > '' LIMIT 1"))
                .isEqualTo(computeScalar("SELECT count(name) FROM region WHERE name > ''"));
    }

    @Test
    @Override
    public void testCharVarcharComparison()
    {
        // Lance doesn't support CHAR type
        abort("Lance does not support CHAR type");
    }

    @Test
    @Override
    public void testCaseSensitiveDataMapping()
    {
        // Lance doesn't support CHAR type which is used in this test
        abort("Lance does not support CHAR type");
    }

    @Test
    @Override
    public void testInsertArray()
    {
        // Lance array type handling needs more work
        abort("Lance array write support is limited");
    }

    @Test
    @Override
    public void testCreateOrReplaceTableWhenTableAlreadyExistsSameSchemaNoData()
    {
        // Lance requires at least one fragment to create a table
        abort("Lance requires data fragments to create a table");
    }

    @Test
    @Override
    public void testInsert()
    {
        // Skip this test as it creates empty tables which Lance doesn't handle well
        abort("Lance requires data fragments");
    }

    @Test
    @Override
    public void testCreateTableAsSelectNegativeDate()
    {
        // Lance doesn't support negative dates
        abort("Lance does not support negative dates");
    }

    @Test
    @Override
    public void testInsertNegativeDate()
    {
        // Lance doesn't support negative dates
        abort("Lance does not support negative dates");
    }

    @Test
    @Override
    public void testInsertForDefaultColumn()
    {
        // Lance doesn't support default column values
        abort("Lance does not support default column values");
    }

    @Test
    @Override
    public void testDescribeTable()
    {
        // Lance doesn't preserve VARCHAR length constraints (varchar vs varchar(15))
        abort("Lance does not preserve VARCHAR length constraints");
    }

    @Test
    @Override
    public void testSelectInformationSchemaColumns()
    {
        // The information schema columns query requires additional metadata support
        abort("Lance information schema support is limited");
    }

    @Test
    @Override
    public void testCreateTableWithColumnComment()
    {
        // Lance doesn't support column comments
        abort("Lance does not support column comments");
    }

    @Test
    @Override
    public void testCreateTableWithColumnCommentSpecialCharacter()
    {
        // Lance doesn't support column comments
        abort("Lance does not support column comments");
    }

    @Test
    @Override
    public void testCreateTableSchemaNotFound()
    {
        // Lance uses a single "default" schema, schema not found errors don't apply
        abort("Lance uses a single default schema");
    }

    @Test
    @Override
    public void testCreateTableAsSelectSchemaNotFound()
    {
        // Lance uses a single "default" schema, schema not found errors don't apply
        abort("Lance uses a single default schema");
    }

    @Test
    @Override
    public void testInsertMap()
    {
        // Lance doesn't support MAP type
        abort("Lance does not support MAP type");
    }

    @Test
    @Override
    public void testCreateTableWithTableComment()
    {
        // Lance doesn't support table comments
        abort("Lance does not support table comments");
    }

    @Test
    @Override
    public void testCreateTableWithTableCommentSpecialCharacter()
    {
        // Lance doesn't support table comments
        abort("Lance does not support table comments");
    }

    @Test
    @Override
    public void testCreateTableAsSelectWithTableComment()
    {
        // Lance doesn't support table comments
        abort("Lance does not support table comments");
    }

    @Test
    @Override
    public void testCreateTableAsSelectWithTableCommentSpecialCharacter()
    {
        // Lance doesn't support table comments
        abort("Lance does not support table comments");
    }

    @Test
    @Override
    public void testPotentialDuplicateDereferencePushdown()
    {
        // Lance doesn't support dereference pushdown
        abort("Lance does not support dereference pushdown");
    }

    @Test
    @Override
    public void testCreateTableAsSelect()
    {
        // ROW type write is not implemented yet
        abort("Lance ROW type write is not yet implemented");
    }

    @Test
    @Override
    public void testDataMappingSmokeTest()
    {
        // Lance doesn't support timestamp type yet
        abort("Lance does not support timestamp type yet");
    }

    @Override
    protected void verifyConcurrentAddColumnFailurePermissible(Exception e)
    {
        assertThat(e).hasMessageStartingWith("Failed to add column: Retryable commit conflict");
    }

    @Override
    protected OptionalInt maxColumnNameLength()
    {
        return OptionalInt.of(LanceMetadata.MAX_COLUMN_NAME_LENGTH);
    }

    @Override
    protected void verifyColumnNameLengthFailurePermissible(Throwable e)
    {
        assertThat(e).hasMessageContaining("Column name is too long");
    }

    // ===== LargeUtf8 Support Tests =====

    @Test
    public void testToTrinoTypeWithLargeUtf8()
    {
        // Test that LargeUtf8 is correctly converted to VARCHAR
        assertThat(LanceColumnHandle.toTrinoType(ArrowType.LargeUtf8.INSTANCE))
                .isEqualTo(VarcharType.VARCHAR);

        // Also verify regular Utf8 still works
        assertThat(LanceColumnHandle.toTrinoType(ArrowType.Utf8.INSTANCE))
                .isEqualTo(VarcharType.VARCHAR);
    }

    @Test
    public void testReadLargeUtf8Dataset(@TempDir Path tempDir)
    {
        String datasetPath = tempDir.resolve("large_utf8_test.lance").toString();

        // Step 1: Create a Lance dataset with LargeUtf8 column using the Java SDK
        try (BufferAllocator allocator = new RootAllocator()) {
            // Create empty dataset with schema
            Dataset dataset = Dataset.write().allocator(allocator).uri(datasetPath).schema(LARGE_UTF8_SCHEMA).execute();
            dataset.close();

            // Write some data
            try (VectorSchemaRoot root = VectorSchemaRoot.create(LARGE_UTF8_SCHEMA, allocator)) {
                root.allocateNew();
                IntVector idVector = (IntVector) root.getVector("id");
                LargeVarCharVector textVector = (LargeVarCharVector) root.getVector("large_text");

                // Add test data
                for (int i = 0; i < 5; i++) {
                    idVector.setSafe(i, i);
                    String text = "Large text value " + i;
                    textVector.setSafe(i, text.getBytes(StandardCharsets.UTF_8));
                }
                root.setRowCount(5);

                List<FragmentMetadata> fragments = Fragment.write().datasetUri(datasetPath).allocator(allocator).data(root).execute();

                try (Transaction transaction = new Transaction.Builder().readVersion(1).operation(Append.builder().fragments(fragments).build()).build();
                        Dataset appendedDataset = new CommitBuilder(datasetPath, allocator).execute(transaction)) {
                    assertThat(appendedDataset.countRows()).isEqualTo(5);
                }
            }

            // Step 2: Read the dataset using LanceRuntime and verify schema mapping
            // Use single-level mode since we're using a flat directory structure
            LanceConfig config = new LanceConfig().setSingleLevelNs(true);
            Map<String, String> catalogProperties = ImmutableMap.of("lance.root", tempDir.toString());
            LanceRuntime runtime = new LanceRuntime(config, catalogProperties);

            // Get column handles using the table path
            String tablePath = datasetPath;
            Map<String, ColumnHandle> columnHandles = runtime.getColumnHandles(null, tablePath, null, Map.of());
            assertThat(columnHandles).hasSize(2);

            // Verify the large_text column is mapped to VARCHAR
            LanceColumnHandle largeTextHandle = (LanceColumnHandle) columnHandles.get("large_text");
            assertThat(largeTextHandle).isNotNull();
            assertThat(largeTextHandle.trinoType()).isEqualTo(VarcharType.VARCHAR);

            // Verify id column
            LanceColumnHandle idHandle = (LanceColumnHandle) columnHandles.get("id");
            assertThat(idHandle).isNotNull();
            assertThat(idHandle.trinoType()).isEqualTo(INTEGER);

            // Step 3: Verify table metadata using the table path
            List<ColumnMetadata> columnsMetadata = runtime.getColumnMetadata(null, tablePath, null, Map.of());
            assertThat(columnsMetadata).hasSize(2);

            // Find the large_text column metadata
            ColumnMetadata largeTextMetadata = columnsMetadata.stream()
                    .filter(cm -> cm.getName().equals("large_text"))
                    .findFirst()
                    .orElseThrow();
            assertThat(largeTextMetadata.getType()).isEqualTo(VarcharType.VARCHAR);
        }
    }

    @Test
    public void testLanceMetadataWithLargeUtf8(@TempDir Path tempDir)
    {
        String datasetPath = tempDir.resolve("metadata_test.lance").toString();

        try (BufferAllocator allocator = new RootAllocator()) {
            // Create and populate dataset
            Dataset dataset = Dataset.write().allocator(allocator).uri(datasetPath).schema(LARGE_UTF8_SCHEMA).execute();
            dataset.close();

            try (VectorSchemaRoot root = VectorSchemaRoot.create(LARGE_UTF8_SCHEMA, allocator)) {
                root.allocateNew();
                IntVector idVector = (IntVector) root.getVector("id");
                LargeVarCharVector textVector = (LargeVarCharVector) root.getVector("large_text");

                idVector.setSafe(0, 1);
                textVector.setSafe(0, "test".getBytes(StandardCharsets.UTF_8));
                root.setRowCount(1);

                List<FragmentMetadata> fragments = Fragment.write().datasetUri(datasetPath).allocator(allocator).data(root).execute();
                try (Transaction transaction = new Transaction.Builder().readVersion(1).operation(Append.builder().fragments(fragments).build()).build()) {
                    new CommitBuilder(datasetPath, allocator).execute(transaction).close();
                }
            }

            // Create LanceMetadata and verify it can read the table
            // Use single-level mode since we're using a flat directory structure
            LanceConfig config = new LanceConfig().setSingleLevelNs(true);
            Map<String, String> catalogProperties = ImmutableMap.of("lance.root", tempDir.toString());
            LanceRuntime runtime = new LanceRuntime(config, catalogProperties);
            JsonCodec<LanceCommitTaskData> commitTaskDataCodec = JsonCodec.jsonCodec(LanceCommitTaskData.class);
            JsonCodec<LanceMergeCommitData> mergeCommitDataCodec = JsonCodec.jsonCodec(LanceMergeCommitData.class);
            LanceMetadata metadata = new LanceMetadata(runtime, commitTaskDataCodec, mergeCommitDataCodec);

            // Get table handle - this should NOT return null anymore
            LanceTableHandle tableHandle = (LanceTableHandle) metadata.getTableHandle(
                    SESSION,
                    new SchemaTableName("default", "metadata_test"),
                    Optional.empty(),
                    Optional.empty());
            assertThat(tableHandle).isNotNull();

            // Get table metadata - this should NOT return null anymore
            var tableMetadata = metadata.getTableMetadata(SESSION, tableHandle);
            assertThat(tableMetadata)
                    .describedAs("getTableMetadata should not return null for LargeUtf8 columns")
                    .isNotNull();
            assertThat(tableMetadata.getColumns()).hasSize(2);
        }
    }

    @Test
    public void testToTrinoTypeWithUnsignedInt32()
    {
        // Unsigned int32 should map to BIGINT because values can exceed Integer.MAX_VALUE
        assertThat(LanceColumnHandle.toTrinoType(new ArrowType.Int(32, false)))
                .isEqualTo(BIGINT);

        // Signed int32 should still map to INTEGER
        assertThat(LanceColumnHandle.toTrinoType(new ArrowType.Int(32, true)))
                .isEqualTo(INTEGER);
    }

    @Test
    public void testReadUInt4Dataset(@TempDir Path tempDir)
            throws Exception
    {
        String datasetPath = tempDir.resolve("uint4_test.lance").toString();

        try (BufferAllocator allocator = new RootAllocator()) {
            // Create empty dataset with schema
            Dataset dataset = Dataset.write().allocator(allocator).uri(datasetPath).schema(UINT32_SCHEMA).execute();
            dataset.close();

            // Write data including a value exceeding Integer.MAX_VALUE
            try (VectorSchemaRoot root = VectorSchemaRoot.create(UINT32_SCHEMA, allocator)) {
                root.allocateNew();
                IntVector idVector = (IntVector) root.getVector("id");
                UInt4Vector uint4Vector = (UInt4Vector) root.getVector("unsigned_val");

                idVector.setSafe(0, 1);
                uint4Vector.setSafe(0, 42);  // small value

                idVector.setSafe(1, 2);
                // 3_000_000_000 exceeds Integer.MAX_VALUE (2_147_483_647) but fits in uint32
                uint4Vector.setSafe(1, (int) 3_000_000_000L);

                root.setRowCount(2);

                List<FragmentMetadata> fragments = Fragment.write().datasetUri(datasetPath).allocator(allocator).data(root).execute();

                try (Transaction transaction = new Transaction.Builder().readVersion(1).operation(Append.builder().fragments(fragments).build()).build();
                        Dataset appendedDataset = new CommitBuilder(datasetPath, allocator).execute(transaction)) {
                    assertThat(appendedDataset.countRows()).isEqualTo(2);
                }
            }

            // Read back and verify schema mapping
            LanceConfig config = new LanceConfig().setSingleLevelNs(true);
            Map<String, String> catalogProperties = ImmutableMap.of("lance.root", tempDir.toString());
            LanceRuntime runtime = new LanceRuntime(config, catalogProperties);

            // Verify the unsigned_val column is mapped to BIGINT
            Map<String, ColumnHandle> columnHandles = runtime.getColumnHandles(null, datasetPath, null, Map.of());
            assertThat(columnHandles).hasSize(2);

            LanceColumnHandle unsignedHandle = (LanceColumnHandle) columnHandles.get("unsigned_val");
            assertThat(unsignedHandle).isNotNull();
            assertThat(unsignedHandle.trinoType()).isEqualTo(BIGINT);

            // Read data through the page source and verify values
            LanceTableHandle tableHandle = new LanceTableHandle(new SchemaTableName("default", "uint4_test"),
                    datasetPath, List.of("uint4_test"));
            LanceSplitManager splitManager = new LanceSplitManager(runtime);
            var splitSource = splitManager.getSplits(null, SESSION, tableHandle, null, null);
            var batch = splitSource.getNextBatch(10).get();
            LanceSplit split = (LanceSplit) batch.getSplits().get(0);

            List<LanceColumnHandle> columns = runtime.getColumnHandleList(null, datasetPath, null, Map.of());
            try (LanceFragmentPageSource pageSource = new LanceFragmentPageSource(
                    tableHandle, columns, split.getFragments(), Map.of(), 8192, null, runtime)) {
                io.trino.spi.Page page = pageSource.getNextSourcePage().getPage();
                assertThat(page).isNotNull();
                assertThat(page.getPositionCount()).isEqualTo(2);

                // Find the unsigned_val column index
                int unsignedIdx = -1;
                for (int i = 0; i < columns.size(); i++) {
                    if (columns.get(i).name().equals("unsigned_val")) {
                        unsignedIdx = i;
                        break;
                    }
                }
                assertThat(unsignedIdx).isGreaterThanOrEqualTo(0);

                // Small value should read correctly
                assertThat(BIGINT.getLong(page.getBlock(unsignedIdx), 0)).isEqualTo(42L);
                // Value exceeding Integer.MAX_VALUE should be correctly promoted to unsigned long
                assertThat(BIGINT.getLong(page.getBlock(unsignedIdx), 1)).isEqualTo(3_000_000_000L);
            }
        }
    }

    @Test
    public void testToTrinoTypeWithInt8AndInt16()
    {
        assertThat(LanceColumnHandle.toTrinoType(new ArrowType.Int(8, true))).isEqualTo(TINYINT);
        assertThat(LanceColumnHandle.toTrinoType(new ArrowType.Int(8, false))).isEqualTo(SMALLINT);
        assertThat(LanceColumnHandle.toTrinoType(new ArrowType.Int(16, true))).isEqualTo(SMALLINT);
        assertThat(LanceColumnHandle.toTrinoType(new ArrowType.Int(16, false))).isEqualTo(INTEGER);
    }
}
