//! Stands in for `mongo` in a web page, which can't connect to a database.
use super::remote::{Promises, Remote, Stored};
use crate::check::{Table, Ty};
use crate::error::{Error, Result};
use datafusion::logical_expr::LogicalPlan;
use std::sync::Arc;

fn no<T>() -> Result<T> {
    Err(Error::Unsupported("connecting to a database from a web page".into()))
}

impl Remote {
    pub async fn mongo_tables(&self) -> Result<Vec<String>> {
        no()
    }
    pub async fn mongo_table(self: &Arc<Self>, _: &Table) -> Result<Option<(LogicalPlan, Promises)>> {
        no()
    }
    pub async fn mongo_fit(&self, _: &Table, _: &Promises, _: &[(&str, Option<&[String]>)]) -> Result<()> {
        no()
    }
    pub async fn mongo_sample(
        &self,
        _: &str,
        _: usize,
        _: impl FnMut(Vec<(String, String, bool)>) + Send,
    ) -> Result<Option<usize>> {
        no()
    }
    pub async fn mongo_strays(&self, _: &str, _: &[(String, Ty, Stored)]) -> Result<Vec<(i64, i64)>> {
        no()
    }
}
