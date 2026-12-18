use std::collections::HashMap;

use dbt_adapter_core::AdapterType;
use dbt_adbc::Connection;
use dbt_common::{AdapterError, AdapterErrorKind, AdapterResult};
use dbt_schemas::schemas::dbt_catalogs::{CatalogSpecView, CatalogType, DbtCatalogsView};

use crate::errors::adbc_error_to_adapter_error;

fn config_error(message: impl Into<String>) -> AdapterError {
    AdapterError::new(AdapterErrorKind::Configuration, message.into())
}

fn non_empty_field<'a>(block: &'a dbt_yaml::Mapping, field: &str) -> Option<&'a str> {
    block
        .get(dbt_yaml::Value::from(field))
        .and_then(|value| value.as_str())
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

/// Resolves `(attach_database, catalog_database)` for a catalog that declares a
/// `motherduck` platform block.
pub(crate) fn attach_names(catalog: &CatalogSpecView<'_>) -> AdapterResult<(String, String)> {
    let block = catalog.config_block("motherduck").ok_or_else(|| {
        config_error(format!(
            "Catalog '{}' requires a 'motherduck' config block",
            catalog.name
        ))
    })?;
    let attach_database = non_empty_field(block, "attach_database").unwrap_or(catalog.name);
    let catalog_database = non_empty_field(block, "catalog_database")
        .map(|db| dbt_adapter_sql::ident::sanitize_identifier(db, AdapterType::MotherDuck))
        .filter(|db| !db.is_empty())
        .ok_or_else(|| {
            config_error(format!(
                "Catalog '{}' motherduck requires catalog_database",
                catalog.name
            ))
        })?;
    Ok((attach_database.to_string(), catalog_database))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CatalogAttachStatement {
    pub(crate) sql: String,
    pub(crate) catalog: String,
}

fn catalog_attach_sql(view: &DbtCatalogsView<'_>) -> AdapterResult<Vec<CatalogAttachStatement>> {
    let mut seen_aliases = HashMap::new();
    let mut statements = Vec::new();

    for catalog in &view.catalogs {
        match catalog.catalog_type {
            CatalogType::MotherDuck => {}
            CatalogType::DuckLake if catalog.config_block("motherduck").is_some() => {}
            _ => continue,
        }
        let (database, alias) = attach_names(catalog)?;
        let collision_key = alias.to_lowercase();
        if let Some(prior) = seen_aliases.insert(collision_key, catalog.name) {
            return Err(config_error(format!(
                "Catalog '{}' MotherDuck attach alias '{alias}' collides case-insensitively with catalog '{prior}'",
                catalog.name
            )));
        }

        let target = dbt_adapter_sql::literal::quote_string_literal(
            &format!("md:{database}"),
            AdapterType::MotherDuck,
        );
        let alias = crate::adapter::adapter_impl::quote_ident(AdapterType::MotherDuck, &alias);
        statements.push(CatalogAttachStatement {
            sql: format!("ATTACH IF NOT EXISTS {target} AS {alias}"),
            catalog: catalog.name.to_string(),
        });
    }

    Ok(statements)
}

pub(crate) fn catalog_attach_statements() -> AdapterResult<Vec<CatalogAttachStatement>> {
    if !crate::load_catalogs::fetch_use_catalogs_v2() {
        return Ok(Vec::new());
    }
    let Some(catalogs) = crate::load_catalogs::fetch_catalogs() else {
        return Ok(Vec::new());
    };
    let view = catalogs
        .view()
        .map_err(|error| config_error(error.to_string()))?;
    catalog_attach_sql(&view)
}

fn attach_statement_error(index: usize, catalog: &str, source: &AdapterError) -> AdapterError {
    AdapterError::new(
        AdapterErrorKind::Driver,
        format!(
            "MotherDuck catalog attachment statement {index} failed for catalog '{catalog}': {}",
            source.message()
        ),
    )
}

/// Attaches every configured MotherDuck catalog on a freshly opened connection.
pub(crate) fn apply_catalog_attachments(conn: &mut dyn Connection) -> AdapterResult<()> {
    for (idx, statement) in catalog_attach_statements()?.iter().enumerate() {
        let mut stmt = conn.new_statement().map_err(adbc_error_to_adapter_error)?;
        let fail = |err| {
            attach_statement_error(
                idx + 1,
                &statement.catalog,
                &adbc_error_to_adapter_error(err),
            )
        };
        stmt.set_sql_query(&statement.sql).map_err(fail)?;
        stmt.execute_update().map_err(fail)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_catalogs(yaml: &str, f: impl FnOnce(&DbtCatalogsView<'_>)) {
        use dbt_schemas::schemas::dbt_catalogs_deprecated::DbtCatalogs;

        let value: dbt_yaml::Value = dbt_yaml::from_str(yaml).unwrap();
        let dbt_yaml::Value::Mapping(mapping, span) = value else {
            panic!("expected mapping");
        };
        let catalogs = DbtCatalogs::new(mapping, span);
        let view = catalogs.view().unwrap();
        f(&view);
    }

    #[test]
    fn catalog_attach_sql_applies_defaults_and_aliases() {
        with_catalogs(
            r#"
catalogs:
  - name: analytics
    type: motherduck
    table_format: default
    config:
      motherduck:
        catalog_database: analytics
  - name: reporting
    type: motherduck
    table_format: default
    config:
      motherduck:
        attach_database: source_db
        catalog_database: routed_db
  - name: alias_only
    type: motherduck
    table_format: default
    config:
      motherduck:
        catalog_database: routed_db_only
"#,
            |view| {
                let statements = catalog_attach_sql(view).unwrap();
                assert_eq!(
                    statements
                        .iter()
                        .map(|statement| statement.sql.as_str())
                        .collect::<Vec<_>>(),
                    vec![
                        r#"ATTACH IF NOT EXISTS 'md:analytics' AS "analytics""#,
                        r#"ATTACH IF NOT EXISTS 'md:source_db' AS "routed_db""#,
                        r#"ATTACH IF NOT EXISTS 'md:alias_only' AS "routed_db_only""#,
                    ]
                );
            },
        );
    }

    #[test]
    fn catalog_attach_sql_escapes_database_and_sanitizes_alias() {
        with_catalogs(
            r#"
catalogs:
  - name: reporting
    type: motherduck
    table_format: default
    config:
      motherduck:
        attach_database: "team's data"
        catalog_database: "route-db"
"#,
            |view| {
                let statements = catalog_attach_sql(view).unwrap();
                assert_eq!(
                    statements
                        .iter()
                        .map(|statement| statement.sql.as_str())
                        .collect::<Vec<_>>(),
                    vec![r#"ATTACH IF NOT EXISTS 'md:team''s data' AS "routedb""#]
                );
            },
        );
    }

    #[test]
    fn catalog_attach_sql_rejects_case_insensitive_alias_collisions() {
        with_catalogs(
            r#"
catalogs:
  - name: first
    type: motherduck
    table_format: default
    config:
      motherduck:
        catalog_database: Reporting
  - name: second
    type: motherduck
    table_format: default
    config:
      motherduck:
        catalog_database: reporting
"#,
            |view| {
                let err = catalog_attach_sql(view).unwrap_err();
                assert_eq!(err.kind(), AdapterErrorKind::Configuration);
                assert!(err.message().contains("collides case-insensitively"));
                assert!(err.message().contains("first"));
                assert!(err.message().contains("second"));
            },
        );
    }

    #[test]
    fn catalog_attach_sql_attaches_motherduck_ducklake_and_skips_duckdb_only_ducklake() {
        with_catalogs(
            r#"
catalogs:
  - name: hot_dog_lake
    type: ducklake
    table_format: default
    config:
      motherduck:
        attach_database: dbt_fusion_hot_dog_lake
        catalog_database: hot_dog_lake
  - name: local_ducklake
    type: ducklake
    table_format: default
    config:
      duckdb:
        metadata_path: local.ducklake
  - name: analytics
    type: motherduck
    table_format: default
    config:
      motherduck:
        attach_database: warehouse
        catalog_database: analytics
"#,
            |view| {
                let statements = catalog_attach_sql(view).unwrap();
                assert_eq!(
                    statements
                        .iter()
                        .map(|statement| statement.sql.as_str())
                        .collect::<Vec<_>>(),
                    vec![
                        r#"ATTACH IF NOT EXISTS 'md:dbt_fusion_hot_dog_lake' AS "hot_dog_lake""#,
                        r#"ATTACH IF NOT EXISTS 'md:warehouse' AS "analytics""#,
                    ]
                );
            },
        );
    }

    #[test]
    fn catalog_attach_sql_ignores_non_motherduck_catalogs() {
        with_catalogs(
            r#"
catalogs:
  - name: local
    type: local_filesystem
    table_format: default
    config:
      duckdb:
        root_path: /tmp/data
"#,
            |view| assert!(catalog_attach_sql(view).unwrap().is_empty()),
        );
    }

    #[test]
    fn attach_statement_error_includes_catalog_and_driver_detail() {
        let driver = AdapterError::new(
            AdapterErrorKind::Driver,
            "Catalog Error: database 'missing' does not exist",
        );
        let err = attach_statement_error(1, "reporting", &driver);
        assert_eq!(
            err.message(),
            "MotherDuck catalog attachment statement 1 failed for catalog 'reporting': Catalog Error: database 'missing' does not exist"
        );
    }
}
