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
package io.trino.plugin.lance.procedure;

import com.google.common.collect.ImmutableList;
import com.google.inject.Provider;
import io.airlift.units.Duration;
import io.trino.spi.connector.TableProcedureMetadata;
import io.trino.spi.session.PropertyMetadata;

import static io.trino.plugin.base.session.PropertyMetadataUtil.durationProperty;
import static io.trino.plugin.lance.procedure.LanceTableProcedureId.VACUUM;
import static io.trino.spi.connector.TableProcedureExecutionMode.coordinatorOnly;
import static java.util.concurrent.TimeUnit.DAYS;

public class LanceVacuumTableProcedure
        implements Provider<TableProcedureMetadata>
{
    public static final String RETENTION_THRESHOLD = "retention_threshold";
    private static final Duration DEFAULT_RETENTION_THRESHOLD = new Duration(14, DAYS);

    @Override
    public TableProcedureMetadata get()
    {
        return new TableProcedureMetadata(
                VACUUM.name(),
                coordinatorOnly(),
                ImmutableList.<PropertyMetadata<?>>builder()
                        .add(durationProperty(
                                RETENTION_THRESHOLD,
                                "Remove versions older than this duration",
                                DEFAULT_RETENTION_THRESHOLD,
                                false))
                        // TODO Add support for other properties such as before_version, delete_unverified, error_if_tagged_old_versions
                        .build());
    }
}
