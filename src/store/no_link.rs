//! Stands in for `link` in a web page, which can't connect to a database.
use super::remote::{Cell, Find, Product, Trouble};
use crate::error::{Error, Result};
use crate::exec::Budget;
use std::sync::Arc;

#[derive(Debug)]
pub enum Fault {}
pub enum Link {}

pub fn said(e: &Fault) -> String {
    match *e {}
}

impl Link {
    pub async fn open(
        _: Product,
        _: &str,
        _: &Arc<Budget>,
        _: impl Fn(Fault) -> Error,
        _: impl Fn(Fault) -> Error,
    ) -> Result<Link> {
        Err(Error::Unsupported("connecting to a database from a web page".into()))
    }

    pub async fn postgres(&mut self, _: &'static str) -> std::result::Result<(), Fault> {
        match *self {}
    }

    pub async fn find(
        &mut self,
        _: &Find,
        _: impl FnMut(Vec<Cell>) -> std::result::Result<(), datafusion::error::DataFusionError> + Send,
    ) -> std::result::Result<(), Trouble> {
        match *self {}
    }

    pub async fn read(
        &mut self,
        _: String,
        _: &[String],
        _: impl FnMut(Vec<Cell>) -> std::result::Result<(), datafusion::error::DataFusionError> + Send,
    ) -> std::result::Result<(), Trouble> {
        match *self {}
    }
}
