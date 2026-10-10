//! Vary MySQL column spelling and rename each table alias consistently.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;

use indexmap::IndexSet;
use readyset_sql::Dialect;
use readyset_sql::analysis::visit::{self, Visitor};
use readyset_sql::analysis::visit_mut::{self, VisitorMut};
use readyset_sql::ast::{
    Column, FieldDefinitionExpr, Relation, SelectSpecification, SqlIdentifier, TableExpr,
    TableExprInner,
};

use crate::entropy::Entropy;

pub(crate) fn vary_mysql_identifier_case(
    query: &mut SelectSpecification,
    dialect: Dialect,
    entropy: &mut Entropy<'_>,
) {
    if dialect != Dialect::MySQL || !entropy.probability(0.25) {
        return;
    }

    let mut names = RelationNames::default();
    let Ok(()) = match &*query {
        SelectSpecification::Simple(stmt) => names.visit_select_statement(stmt),
        SelectSpecification::Compound(stmt) => names.visit_compound_select_statement(stmt),
    };
    let aliases = names
        .aliases
        .into_iter()
        .filter(|alias| !names.unaliased.contains(&alias.to_ascii_lowercase()))
        .map(|alias| {
            let respelled = recase(&alias, entropy);
            (alias, respelled)
        })
        .collect();
    let mut respeller = Respeller { aliases, entropy };
    let Ok(()) = match query {
        SelectSpecification::Simple(stmt) => respeller.visit_select_statement(stmt),
        SelectSpecification::Compound(stmt) => respeller.visit_compound_select_statement(stmt),
    };
}

fn recase(ident: &str, entropy: &mut Entropy<'_>) -> SqlIdentifier {
    let spelling = match entropy.range(0..3u8) {
        0 => ident.to_ascii_uppercase(),
        1 => {
            let mut chars = ident.chars();
            chars
                .next()
                .map(|first| {
                    std::iter::once(first.to_ascii_uppercase())
                        .chain(chars)
                        .collect()
                })
                .unwrap_or_default()
        }
        _ => ident
            .chars()
            .map(|c| {
                if entropy.coin_flip() {
                    c.to_ascii_uppercase()
                } else {
                    c.to_ascii_lowercase()
                }
            })
            .collect(),
    };
    spelling.into()
}

#[derive(Default)]
struct RelationNames {
    // Draw one spelling per alias in traversal order for seed reproducibility.
    aliases: IndexSet<SqlIdentifier>,
    // Keep base-table and CTE qualifiers intact, even if an alias shares their name elsewhere.
    unaliased: HashSet<String>,
}

impl<'ast> Visitor<'ast> for RelationNames {
    type Error = Infallible;

    fn visit_table_expr(&mut self, table: &'ast TableExpr) -> Result<(), Self::Error> {
        if let Some(alias) = &table.alias {
            self.aliases.insert(alias.clone());
        } else if let TableExprInner::Table(relation) = &table.inner {
            self.unaliased.insert(relation.name.to_ascii_lowercase());
        }
        visit::walk_table_expr(self, table)
    }
}

struct Respeller<'a, 'e> {
    aliases: HashMap<SqlIdentifier, SqlIdentifier>,
    entropy: &'a mut Entropy<'e>,
}

impl Respeller<'_, '_> {
    fn respell_qualifier(&self, relation: &mut Relation) {
        if relation.schema.is_none()
            && let Some(respelled) = self.aliases.get(&relation.name)
        {
            relation.name = respelled.clone();
        }
    }
}

impl<'ast> VisitorMut<'ast> for Respeller<'_, '_> {
    type Error = Infallible;

    fn visit_table_expr(&mut self, table: &'ast mut TableExpr) -> Result<(), Self::Error> {
        if let Some(alias) = &mut table.alias
            && let Some(respelled) = self.aliases.get(alias)
        {
            *alias = respelled.clone();
        }
        visit_mut::walk_table_expr(self, table)
    }

    fn visit_column(&mut self, column: &'ast mut Column) -> Result<(), Self::Error> {
        column.name = recase(&column.name, self.entropy);
        if let Some(table) = &mut column.table {
            self.respell_qualifier(table);
        }
        Ok(())
    }

    fn visit_field_definition_expr(
        &mut self,
        field: &'ast mut FieldDefinitionExpr,
    ) -> Result<(), Self::Error> {
        if let FieldDefinitionExpr::AllInTable(table) = field {
            self.respell_qualifier(table);
        }
        visit_mut::walk_field_definition_expr(self, field)
    }
}
