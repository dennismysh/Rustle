//! A filter that can overflow, and so has to stay where it is.
//!
//! The optimizer moves filters towards the tables, before joins that would have dropped some of the rows. It does so
//! even with a volatile function. For most filters that is a gain, but this one would then stop the query because of a
//! row that isn't part of it, or give away a row that a rule hides. Other filters can still move past this one.
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::{DFSchemaRef, Result};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_planner::{ExtensionPlanner, PhysicalPlanner};
use std::fmt;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct Checked {
    input: Arc<LogicalPlan>,
    test: Expr,
}

impl Checked {
    pub fn plan(input: LogicalPlan, test: Expr) -> LogicalPlan {
        LogicalPlan::Extension(Extension { node: Arc::new(Checked { input: input.into(), test }) })
    }
}

impl UserDefinedLogicalNodeCore for Checked {
    fn name(&self) -> &str {
        "Checked"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }
    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![self.test.clone()]
    }
    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Checked: {}", self.test)
    }
    fn with_exprs_and_inputs(&self, mut tests: Vec<Expr>, mut inputs: Vec<LogicalPlan>) -> Result<Self> {
        Ok(Checked { input: inputs.pop().unwrap().into(), test: tests.pop().unwrap() })
    }
    fn necessary_children_exprs(&self, output: &[usize]) -> Option<Vec<Vec<usize>>> {
        let schema = self.input.schema();
        let used = self.test.column_refs().into_iter().map(|c| schema.maybe_index_of_column(c));
        let mut all: Vec<usize> = used.collect::<Option<_>>()?;
        all.extend(output);
        all.sort_unstable();
        all.dedup();
        Some(vec![all])
    }
}

#[derive(Debug)]
pub struct CheckedPlanner;

#[async_trait]
impl ExtensionPlanner for CheckedPlanner {
    async fn plan_extension(
        &self,
        planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _: &[&LogicalPlan],
        inputs: &[Arc<dyn ExecutionPlan>],
        session: &dyn Session,
        context: &PhysicalPlanningContext,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Some(c) = node.as_any().downcast_ref::<Checked>() else { return Ok(None) };
        let test = planner.create_physical_expr(&c.test, c.input.schema(), session, context)?;
        Ok(Some(Arc::new(FilterExec::try_new(test, inputs[0].clone())?)))
    }
}
