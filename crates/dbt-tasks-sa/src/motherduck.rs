use std::collections::BTreeMap;

use dbt_adapter::adapter::motherduck::take_staging;
use dbt_jinja_utils::jinja_environment::JinjaEnv;
use minijinja::Value;
use minijinja::value::OverlayMap;

/// MotherDuck incremental and snapshot models stage into `dbt_temp`. Creating
/// that schema from each model races, so register it once with the node schemas.
pub(crate) fn include_temp_schema(catalog_schemas: &mut BTreeMap<String, BTreeMap<String, String>>) {
    dbt_adapter::adapter::motherduck::include_temp_schema(catalog_schemas);
}

pub(crate) fn drop_staging_after_failure(jinja_env: &JinjaEnv, context: &mut OverlayMap) {
    let Some((database, schema, identifier)) = take_staging() else {
        return;
    };
    context.insert(
        "__motherduck_staging_database".to_string(),
        Value::from(database),
    );
    context.insert(
        "__motherduck_staging_schema".to_string(),
        Value::from(schema),
    );
    context.insert(
        "__motherduck_staging_identifier".to_string(),
        Value::from(identifier),
    );
    if let Err(error) = jinja_env.render_str(
        "{{ motherduck__drop_staging_relation(__motherduck_staging_database, __motherduck_staging_schema, __motherduck_staging_identifier) }}",
        context,
        &[],
    ) {
        tracing::warn!(
            "failed to drop MotherDuck staging relation after materialization error: {error}"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::include_temp_schema;
    use std::collections::BTreeMap;

    #[test]
    fn motherduck_adds_dbt_temp_once_per_database() {
        let mut catalogs = BTreeMap::from([(
            "analytics".to_owned(),
            BTreeMap::from([("main".to_owned(), "model.proj.orders".to_owned())]),
        )]);
        include_temp_schema(&mut catalogs);
        assert_eq!(catalogs["analytics"]["dbt_temp"], "motherduck.dbt_temp");
        assert_eq!(catalogs["analytics"]["main"], "model.proj.orders");

        catalogs
            .get_mut("analytics")
            .unwrap()
            .insert("dbt_temp".to_owned(), "model.proj.keep".to_owned());
        include_temp_schema(&mut catalogs);
        assert_eq!(catalogs["analytics"]["dbt_temp"], "model.proj.keep");
    }

    #[test]
    fn empty_catalogs_are_left_alone() {
        let mut catalogs = BTreeMap::from([(
            String::new(),
            BTreeMap::from([("main".to_owned(), "model.proj.orders".to_owned())]),
        )]);
        include_temp_schema(&mut catalogs);
        assert!(!catalogs[""].contains_key("dbt_temp"));
    }
}
