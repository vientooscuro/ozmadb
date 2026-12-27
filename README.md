# OzmaDB - REST-accessible SQL-like Database with Embedded JavaScript

[![Discord](https://img.shields.io/discord/938075538961080350.svg?label=Chat&logo=discord&color=7289da)](https://discord.gg/Mc8YcF63yt)

OzmaDB is the core database engine for the ozma.io platform. It provides robust features for query execution, data persistence, permission checking, and much more. One of the key principles of OzmaDB is its approach to customization: "all your metadata is also data."

## Features

- **Customizable Metadata**: All information about schemas, tables, columns, and permissions is stored in tables and can be edited in real-time.
- **System Fields**: Each entity has system fields like `id` and `sub_entity` which are automatically managed.
- **System Tables**: Comprehensive management of schemas, entities, columns, constraints, indexes, and more.
- **Public API**: Interact directly with your data through a public API.
- **Security Roles**: Fine-grained security roles to control access to data.
- **Open-Source**: Completely open-source project.

## System Tables

OzmaDB uses several system tables stored in the public schema to describe the current database settings:

- **schemas**: Contains generated schemas.
- **entities**: Contains created entities.
- **column_fields**: Contains columns for tables.
- **computed_fields**: Contains calculated columns.
- **unique_constraints**: Contains unique constraints.
- **check_constraints**: Contains data restrictions.
- **indexes**: Contains indexes for tables.
- **user_views**: Contains named queries that can be called.
- **actions**: Contains server-side functions working within a single transaction.
- **triggers**: Contains a list of triggers executed on specified operations.
- **roles**: Contains a list of roles restricting access to the database.
- **role_entities**: Contains restrictions set for given roles and entities.
- **role_column_fields**: Contains restrictions for given roles and entity fields.
- **role_denied_user_views**: Hides named user views from roles. This is not a data access control: a role can still run the same query as an anonymous view if its entity permissions allow that. Protect rows with `role_entities`.
- **role_allowed_actions**, **role_allowed_triggers**: Actions and triggers that run with superuser privileges when a given role calls them.
- **users**: Contains a list of users allowed to access the database.
- **events**: Contains the event log in the database.

### User-defined types and functions

Rows of **user_types** and **user_functions** contain DDL which OzmaDB executes on every migration, in the order of `priority`. The DDL has to be idempotent:

- use `create or replace function`, or `drop ... if exists` followed by `create`;
- a statement that fails because the object already exists is skipped with a warning in the log. If you change a plain `create type` or `create function`, the existing object stays as it was.

Statements are executed before the migration, where failures are ignored, and again after it, where a failure cancels the save. So a function can use an entity that is created by the same save.

Queries can't call some built-in functions even when they are written by an administrator. These are functions that run SQL text or read tables by name (`query_to_xml`, `ts_stat`), and functions that work with server files, large objects, replication, backups, advisory locks or settings (`pg_read_file`, `lo_import`, `pg_advisory_lock`, `set_config`). A registered function with the same name is not available either. This is only defence in depth: connect OzmaDB to PostgreSQL with an unprivileged role.

## Public API

OzmaDB provides a public API through which you can interact directly with your data. This API is used by FunApp and can be leveraged for custom solutions. Note that the API is currently not in a stable version.

## Cloud deployment Options

You can deploy OzmaDB on various cloud providers. Here are some options:

- [Placeholder for Heroku deployment guide]
- [Placeholder for Render deployment guide]
- [Placeholder for Railway deployment guide]

## Installation locally

To install OzmaDB, follow these steps:

1. Clone the repository:

   ```sh
   git clone https://github.com/ozma-io/ozmadb.git
   ```

2. Navigate to the project directory:

   ```sh
   cd ozmadb
   ```

3. Follow the setup instructions in the `dev/setup.sh` script.

### Text search indexes

Search in a table with a filter like `name ILIKE '%text%'` needs a trigram index to be fast on large tables. There are two ways to get one:

- add an index with the `trgm` operator class to the entities that need it, for example of the type `gin` with the expression `"name" trgm`;
- set `ozmaDB.mainFieldSearchIndexes` to `true` in the config to index text main fields of all entities. It is `false` by default.

The indexes are built and dropped on the first start after the setting is changed. Building blocks writes to the indexed tables, and each index slows down inserts and updates.

## Examples

Here are some basic examples to get you started:

// Placeholder for example of usage

## Contact and Support

For more information, visit [wiki.ozma.io/en/docs/fundb](https://wiki.ozma.io/en/docs/fundb).

If you have any questions or need support, feel free to reach out to our community or contact us via our [Discord](https://discord.gg/Mc8YcF63yt).
