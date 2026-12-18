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

import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * Data class representing commit information from a worker task.
 * This is serialized to JSON and sent from workers to the coordinator
 * during INSERT/CREATE TABLE AS SELECT operations.
 *
 * Contains fragment metadata that needs to be committed atomically.
 */
public record LanceCommitTaskData(List<String> fragmentsJson, long writtenBytes, long rowCount)
{
    public LanceCommitTaskData
    {
        requireNonNull(fragmentsJson, "fragmentsJson is null");
    }
}
