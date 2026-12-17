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

import io.trino.testing.AbstractTestQueryFramework;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * lance.nested-namespace-enabled: a dotted Trino schema is a multi-level namespace.
 */
@TestInstance(PER_CLASS)
public class TestLanceNestedNamespaces
        extends AbstractTestQueryFramework
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        Path lanceRoot = Files.createTempDirectory("lance-nested-ns");
        lanceRoot.toFile().deleteOnExit();
        return LanceQueryRunner.builder()
                .addConnectorProperty("lance.root", lanceRoot.toUri().toString())
                .addConnectorProperty("lance.single_level_ns", "false")
                .addConnectorProperty("lance.nested-namespace-enabled", "true")
                .build();
    }

    @Test
    public void testNestedSchemasAndTables()
    {
        assertUpdate("CREATE SCHEMA lance.sales");
        assertUpdate("CREATE SCHEMA lance.\"sales.emea\"");
        assertUpdate("CREATE SCHEMA lance.\"sales.emea.retail\"");

        assertThat(computeActual("SHOW SCHEMAS FROM lance").getOnlyColumnAsSet())
                .contains("sales", "sales.emea", "sales.emea.retail");

        assertUpdate("CREATE TABLE lance.\"sales.emea.retail\".orders (id BIGINT, name VARCHAR)");
        assertUpdate("INSERT INTO lance.\"sales.emea.retail\".orders VALUES (1, 'a'), (2, 'b')", 2);
        assertQuery("SELECT id, name FROM lance.\"sales.emea.retail\".orders", "VALUES (1, 'a'), (2, 'b')");

        // The table is in the innermost namespace only
        assertThat(computeActual("SHOW TABLES FROM lance.\"sales.emea.retail\"").getOnlyColumnAsSet())
                .containsExactly("orders");
        assertThat(computeActual("SHOW TABLES FROM lance.\"sales.emea\"").getOnlyColumnAsSet()).isEmpty();
        assertThat(computeActual(
                "SELECT table_schema FROM lance.information_schema.tables WHERE table_name = 'orders'").getOnlyColumnAsSet())
                .containsExactly("sales.emea.retail");

        assertUpdate("DROP TABLE lance.\"sales.emea.retail\".orders");
        assertUpdate("DROP SCHEMA lance.\"sales.emea.retail\"");
        assertThat(computeActual("SHOW SCHEMAS FROM lance").getOnlyColumnAsSet())
                .contains("sales", "sales.emea")
                .doesNotContain("sales.emea.retail");
    }
}
