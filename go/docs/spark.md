---
# Copyright (c) 2026 ADBC Drivers Contributors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#         http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
{}
---

{{ cross_reference|safe }}
# Apache Spark Driver {{ version }}

{{ heading|safe }}

This driver provides access to [Apache Spark][spark] (commonly referred to
as just "Spark").

:::{note}
This project is not affiliated with the Apache Software Foundation.
:::

## Installation & Quickstart

The driver can be installed with [dbc](https://docs.columnar.tech/dbc):

```bash
dbc install spark
```

## Connecting

To use the driver, provide a connection string as the `uri` option.

```python
from adbc_driver_manager import dbapi

dbapi.connect(
    driver="spark",
    db_kwargs={"uri": "spark://localhost:10000?auth_type=plain&api=thrift%2Bbinary"},
)
```

Note: The example above is for Python using the [adbc-driver-manager](https://pypi.org/project/adbc-driver-manager) package but the process will be similar for other driver managers.  See [adbc-quickstarts](https://github.com/columnar-tech/adbc-quickstarts).

### Connection String Format

- The URI scheme is "spark://".
- The host and port should be provided.
- If not specified, the `api` defaults to `thrift+binary` (URI-encoded: `thrift%2Bbinary`).
- Options can be specified as query parameters or as driver options.

For Spark Connect, the standard connection string also works:

```
sc://localhost:15002/;token=abc123;use_ssl=true;user_id=alice
```

- The URI scheme is "sc://" and the path must start with `/;`.
- The parameters are separated by `;` and are `key=value` pairs:
  - `token` sets bearer-token authentication (`auth_type=token`) and is sent as the password.
  - `use_ssl` sets `spark.tls`. TLS remains on unless `use_ssl=false` is set.
  - `user_id` sets the user (`username`).
  - `user_agent` sets `spark.connect.user_agent`, which is appended to the client type reported to the server.
  - `session_id` sets `spark.connect.session_id`.
  - Any other key is sent as a gRPC call header, as `spark.connect.call_header.<key>`.
- A parameter that sets an option already set elsewhere in the URI, to a different value, is an error.
- `auth_type` defaults to `token` when the URI has a token or a password (`/;token=...` or `sc://:token@host`), and to `none` otherwise, so `sc://host:15002` works as is. Set `auth_type` explicitly to override the default. A conflict with an explicit `auth_type` is an error.
- TLS is on by default for Spark Connect, unlike PySpark's `sc://`, which is plaintext by default. Set `use_ssl=false` for a plaintext server.

:::{note}
Reserved characters in URI elements must be URI-encoded. For example, `@` becomes `%40` and `+` becomes `%2B`. In a `/;key=value` parameter, `;`, `?`, and `#` inside a value must be encoded as `%3B`, `%3F`, and `%23`.
:::

### Connection Options

These parameters can be specified in the URI as query parameters, or as connection parameters:

`spark.api` (query parameter: `api`)
: **Values**: `connect`, `livy`, `thrift+binary`, or `thrift+http`.

  The protocol used to connect to Spark.

  | Value           | Backend                        |
  |-----------------|--------------------------------|
  | `connect`       | Spark Connect                  |
  | `livy`          | Apache Livy                    |
  | `thrift+binary` | HiveServer2 Thrift (over TCP)  |
  | `thrift+http`   | HiveServer2 Thrift (over HTTP) |

`spark.auth_type` (query parameter: `auth_type`)
: **Values**: `sql`, `spark`, or `pyspark`.

  How to authenticate to Spark.

  | Auth Type   | Applicable Backends            | Description               |
  |-------------|--------------------------------|---------------------------|
  | `aws_sigv4` | `livy`                         | Use AWS SDK               |
  | `basic`     | `livy`                         | Username/password         |
  | `ldap`      | `thrift+binary`, `thrift+http` | Not yet implemented       |
  | `kerberos`  | `thrift+binary`, `thrift+http` | Not yet implemented       |
  | `none`      | `connect`, `livy`              | No authentication         |
  | `nosasl`    | `thrift+binary`, `thrift+http` | No authentication         |
  | `plain`     | `thrift+binary`, `thrift+http` | Username/password         |
  | `token`     | `connect`                      | Username/password (token) |

`spark.livy.session_kind` (query parameter: `livy.session_kind`)
: **Values**: `sql`, `spark`, or `pyspark`.

  For the Livy backend, what kind of session to create.

  :::{warning}
  Currently only `sql` is tested/supported.
  :::

`spark.connect.call_header.<HEADER_NAME>` (query parameter: `connect.call_header.<HEADER_NAME>`)
: **Type**: string. **Scope**: database and connection.

  Only supported for Spark Connect. Add arbitrary HTTP headers to be sent on requests. Binary headers are not currently supported.

`spark.connect.user_agent` (query parameter: `connect.user_agent`)
: **Type**: string.

  For the Spark Connect backend, append this to the client type that the driver reports to the server, separated by a space.

`spark.connect.session_id` (query parameter: `connect.session_id`)
: **Type**: string.

  For the Spark Connect backend, reuse this client session.

`spark.connect.release_session` (query parameter: `connect.release_session`)
: **Type**: boolean. **Default**: true.

  For the Spark Connect backend, whether to call `ReleaseSession` when the connection is closed. Set to `false` to keep a session available after closing the connection.

`spark.livy.session_id` (query parameter: `livy.session_id`)
: **Type**: string.

  For the Livy backend, reuse this client session.

`spark.livy.release_session` (query parameter: `livy.release_session`)
: **Type**: boolean. **Default**: true.

  For the Livy backend, whether to delete the session when the connection is closed. Set to `false` to keep a session available after closing the connection.

`spark.livy.fabric.high_concurrency` (query parameter: `livy.fabric.high_concurrency`)
: **Type**: boolean. **Default**: false.

  For the Livy backend on Microsoft Fabric, use [high-concurrency sessions](https://learn.microsoft.com/en-us/fabric/data-engineering/high-concurrency-livy): each connection acquires its own REPL inside a Spark session, instead of starting a session of its own. Connections that use the same `spark.livy.fabric.session_tag` may share a Spark session, but sharing is not guaranteed (see below). `spark.livy.session_id` then reports and accepts the high-concurrency session ID, which identifies one REPL.

`spark.livy.fabric.session_tag` (query parameter: `livy.fabric.session_tag`)
: **Type**: string.

  With `spark.livy.fabric.high_concurrency`, the `sessionTag` sent to Fabric as a hint for which Spark session a connection should join. Fabric may place connections with the same tag in one Spark session, but this is not guaranteed: concurrent acquisitions can create multiple sessions, and sharing depends on available REPL capacity and compatible Spark configurations.

`spark.tls` (query parameter: `tls`)
: **Type** boolean. **Default**: true for `connect`, false otherwise.

  Whether to use TLS for connecting. Only applies to `connect`, `livy`, and `thrift+http`.

`spark.validate_server_certificate` (query parameter: `validateservercertificate`)
: **Type** boolean. **Default**: true.

  Whether to validate the server's TLS certificate. Should only be disabled for development/testing.

`adbc.connection.catalog` (query parameter: `catalog`)
: **Type**: string.

  This is a standard ADBC option; it can additionally be specified during connection to select which catalog to use instead of the server default.

## Limitations

Different backends and cluster configurations have limitations; some limitations related to data type support are also noted further below.

### HiveServer2/Thrift Protocol

- In Spark 3.x, binary data that does not happen to be valid UTF-8 will be corrupted.
- The client cannot tell whether a timestamp carries a time zone or not; all timestamps are assumed to be in UTC as a result.

### Apache Livy

- Only the first 1000 rows of a result set can be fetched. This can be tuned by configuring Spark with `spark.sql.repl.eagerEval.maxNumRows`.
- In general, we have found that performance is worse than with Spark Connect or HiveServer2.
- Connecting to an Amazon EMR (Serverless) cluster via Livy requires setting the `emr-serverless.session.executionRoleArn` session config option to an appropriate role ARN. This can be set via the ADBC option `spark.opt.emr-serverless.session.executionRoleArn`.
- By default, the driver will attempt to start a new Livy session, which tends to take some time (~a few minutes), especially when using Amazon EMR. To amortize this time across multiple connections, the option `spark.livy.session_id` can be used to fetch the session ID, and to provide it upon connection, bypassing creating a new session.
- By default, the driver will close the session when the connection is closed. Setting `spark.livy.release_session` to `false` on connection will avoid this, making it easier to reuse the session.
- When connecting to a Microsoft Fabric cluster with `spark.livy.fabric.high_concurrency`, closing a connection releases its REPL, and releasing the last REPL lets Fabric end the shared Spark session. To keep it warm for later connections, set `spark.livy.release_session` to `false` and reuse the IDs with `spark.livy.session_id`; Fabric ends the session after its idle timeout.

### Spark Connect

- To connect to Amazon EMR, the connection URI should look like this:

  ```
  spark://:<AUTH TOKEN>@<SESSION ID>.s.emr-serverless-services.<REGION>.amazonaws.com:443?tls=true&auth_type=token&api=connect
  ```

  The full hostname can be obtained from the AWS API, e.g. via the CLI:

  ```
  aws emr-serverless get-session-endpoint --application-id <APPLICATION ID> --session-id <SESSION ID>
  ```

  This command will also give you the auth token.

### Amazon EMR (Serverless)

- Amazon EMR is not currently enabled in our automated integration testing.
- To use bulk ingest, set `spark.ingest.location` to a path on S3 where the table data will be stored.
- In our testing, once 25 sessions have been created via Spark Connect (note that this is distinct from an EMR "session"), the server will reject further connections with `Maximum allowed sessions (25) exceeded`, even if prior sessions have been released. (In other words, the maximum session limit is not a maximum _concurrent_ session limit.) A new EMR session must be created to continue.

Also see the above caveats for specific ways to connect to EMR.

### Azure Synapse Analytics

:::{warning}
We are currently unsuccessful in confirming driver functionality with Azure Synapse Analytics.
:::

- Only Livy is supported.
- The hostname/port to use in the connection URI is `<WORKSPACE NAME>.dev.azuresynapse.net:443`. This can be found as the "Development endpoint" in the Azure portal.
- The connection URI must contain a path component like this:

  ```
  /livyApi/versions/2024-09-20/sparkpools/<NAME OF SPARK POOL>
  ```

- Your user or service principal must have the "Synapse Compute Operator" role. Synapse roles can only be assigned from Synapse Studio, not Azure Portal. See the [Azure documentation](https://learn.microsoft.com/azure/synapse-analytics/security/how-to-manage-synapse-rbac-role-assignments) for more details.

### Microsoft Fabric (Lakehouse)

:::{note}
Support is still experimental; Fabric is not yet part of integration testing.
:::

- Only Livy is supported, via the [Fabric Livy API](https://learn.microsoft.com/fabric/data-engineering/api-livy-overview).
- The host is `api.fabric.microsoft.com` and `spark.livy.base_url` must be set to:

  ```
  /v1/workspaces/<WORKSPACE GUID>/lakehouses/<LAKEHOUSE GUID>/livyapi/versions/2023-12-01
  ```

  The GUIDs of the workspace and the Lakehouse can be inferred by opening Microsoft Fabric, browsing to the Lakehouse, and looking at the URL. For example:

  ```
  https://app.fabric.microsoft.com/groups/xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx/lakehouses/xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
                                          ^WORKSPACE_GUID                                 ^LAKEHOUSE_GUID
  ```

- Set `spark.auth_type` to `azure_token`. The Microsoft Entra ID credential is selected with `spark.livy.azure.credential`:
  - `ActiveDirectoryDefault` (the default): tries several credential sources in order, selecting the first one that produces a result.
  - `ActiveDirectoryAzCli`: the local `az login` context.
  - `ActiveDirectoryServicePrincipal`: set the username to `<client id>@<tenant id>` and the password to the client secret.
  - `ActiveDirectoryEnvironment`: credentials from `AZURE_*` environment variables only.
  - `ActiveDirectoryManagedIdentity`: set the username to the client ID of a user-assigned identity.
- The OAuth token scope is inferred from the host (`https://api.fabric.microsoft.com/.default` for Fabric hosts). (It can be overridden with `spark.livy.azure.token_scope`.)
- The identity must have execute permissions on the lakehouse (e.g. workspace Contributor).
- Do not set `spark.driver.memory`/`spark.driver.cores` unless you know the capacity's node sizes. (Fabric refuses sessions that request less than the pool minimum.)

## Feature & Type Support

{{ features|safe }}

### Types

{{ types|safe }}

{{ footnotes|safe }}

## Compatibility

{{ compatibility_info|safe }}

[spark]: https://spark.apache.org/
