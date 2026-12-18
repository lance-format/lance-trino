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

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestLanceImplShortNames
{
    @Test
    public void testImplShortNames()
    {
        assertThat(LanceRuntime.resolveImpl("dir")).isEqualTo("dir");
        assertThat(LanceRuntime.resolveImpl("rest")).isEqualTo("rest");
        assertThat(LanceRuntime.resolveImpl("polaris")).isEqualTo("org.lance.namespace.polaris.PolarisNamespace");
        assertThat(LanceRuntime.resolveImpl("com.example.MyNamespace")).isEqualTo("com.example.MyNamespace");
        assertThatThrownBy(() -> LanceRuntime.resolveImpl("glue"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("lance-namespace-glue");
    }
}
