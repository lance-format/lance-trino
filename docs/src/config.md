# Configuration

Create a catalog properties file (e.g., `etc/catalog/lance.properties`) to configure the Lance connector.

## Configuration Properties

| Property | Description | Default |
|----------|-------------|---------|
| `connector.name` | Must be set to `lance` | - |
| `lance.impl` | Namespace implementation: `dir`, `rest`, `glue`, `hive2`, `hive3`, or full class name | `dir` |

Any other `lance.*` properties are stripped of the `lance.` prefix and passed to the namespace implementation.

## Namespace Levels

Lance namespaces support different access modes depending on the underlying namespace structure. These settings apply to all namespace implementations.

### Default Mode

Direct schema-to-namespace mapping. Schemas map directly to namespaces in the catalog.

```properties
connector.name=lance
lance.impl=dir
lance.root=s3://my-bucket/lance-warehouse
```

```sql
CREATE SCHEMA lance.myschema;
CREATE TABLE lance.myschema.users (id BIGINT, name VARCHAR);
```

### Single Level Mode

Uses a virtual `default` schema. All tables are stored at the root level. `CREATE SCHEMA` is not supported.

```properties
connector.name=lance
lance.impl=dir
lance.root=s3://my-bucket/lance-warehouse
lance.single_level_ns=true
```

```sql
-- Only the "default" schema is available
CREATE TABLE lance.default.users (id BIGINT, name VARCHAR);
```

### Parent Prefix Mode

For namespaces with deeper hierarchies (3+ levels). The parent prefix is prepended to all namespace operations.

```properties
connector.name=lance
lance.impl=dir
lance.root=s3://my-bucket/lance-warehouse
lance.parent=org$team
```

```sql
-- Schema "myschema" maps to namespace ["org", "team", "myschema"]
CREATE SCHEMA lance.myschema;
CREATE TABLE lance.myschema.users (id BIGINT, name VARCHAR);
```

| Property | Description | Default |
|----------|-------------|---------|
### Nested Namespace Mode

For namespaces nested more than one level below the root (or below `lance.parent`). A schema name containing `.` maps to one namespace level per part, and `SHOW SCHEMAS` lists every namespace below the root, not only the first level. Quote such schema names in SQL. This mirrors the Iceberg connector's `iceberg.rest-catalog.nested-namespace-enabled`.

```properties
connector.name=lance
lance.impl=dir
lance.root=s3://my-bucket/lance-warehouse
lance.nested-namespace-enabled=true
```

```sql
-- Schema "sales.emea" maps to namespace ["sales", "emea"]
CREATE SCHEMA lance.sales;
CREATE SCHEMA lance."sales.emea";
CREATE TABLE lance."sales.emea".orders (id BIGINT, amount DOUBLE);
```

It cannot be combined with `lance.single_level_ns`, and a namespace level whose own name contains `.` cannot be addressed while it is enabled.

| Property | Description | Default |
|----------|-------------|---------|
| `lance.single_level_ns` | Enable single-level mode with virtual `default` schema | `false` |
| `lance.parent` | Parent namespace prefix (levels separated by `$`) | - |
| `lance.nested-namespace-enabled` | Map dotted schema names to nested namespaces | `false` |

## Read and Write Settings

Control batch sizes for vectorized operations:

| Property | Description | Default |
|----------|-------------|---------|
| `lance.read_batch_size` | Rows per batch during vectorized reads | `8192` |
| `lance.write_batch_size` | Rows to batch before writing to Arrow | `10000` |
| `lance.max_rows_per_file` | Maximum rows per Lance file | `1000000` |
| `lance.max_rows_per_group` | Maximum rows per row group | `100000` |

## Examples

### Directory Namespace

The directory namespace allows operating against Lance datasets from any storage.

```properties
connector.name=lance
lance.impl=dir
lance.root=s3://my-bucket/lance-warehouse
lance.storage.region=us-east-1
lance.storage.access_key_id=YOUR_ACCESS_KEY
lance.storage.secret_access_key=YOUR_SECRET_KEY
```

### REST Namespace

The REST namespace connects to a Lance REST catalog server.

```properties
connector.name=lance
lance.impl=rest
lance.uri=http://localhost:8080
lance.header.Authorization=Bearer your-token
```
