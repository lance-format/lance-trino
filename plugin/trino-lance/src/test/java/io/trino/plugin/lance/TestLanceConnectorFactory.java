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
import com.google.common.io.Resources;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.testing.TestingConnectorContext;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static com.google.common.collect.Iterables.getOnlyElement;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestLanceConnectorFactory
{
    private static final String ROOT = Resources.getResource(TestLanceConnectorFactory.class, "/example_db").toString();

    @Test
    void testConfigPropertiesAreBound()
    {
        // Previously these keys never reached LanceConfig, so even an invalid value was accepted
        for (String key : new String[] {"lance.read_batch_size", "lance.cache.session.max_entries", "lance.cache.session.index_cache_size_bytes"}) {
            assertThatThrownBy(() -> create(ImmutableMap.of("lance.root", ROOT, key, "not-a-number")))
                    .as(key)
                    .hasMessageContaining(key);
        }
    }

    @Test
    void testFreeFormNamespacePropertiesAreAccepted()
    {
        // Namespace and storage properties are not LanceConfig settings and must not be rejected as unused
        create(ImmutableMap.of(
                "lance.root", ROOT,
                "lance.storage.region", "us-east-1",
                "lance.some_namespace_option", "x",
                "lance.read_batch_size", "1024"));
    }

    private static void create(Map<String, String> config)
    {
        ConnectorFactory factory = getOnlyElement(new LancePlugin().getConnectorFactories());
        factory.create("test", ImmutableMap.<String, String>builder().putAll(config).put("bootstrap.quiet", "true").buildOrThrow(), new TestingConnectorContext())
                .shutdown();
    }
}
