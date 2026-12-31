//! A filter that can overflow, and so has to stay where it is.
//!
//! The optimizer moves filters towards the tables, before joins that would have dropped some of the rows. It does so
//! even with a volatile function. For most filters that is a gain, but this one would then stop the query because of a
//! row that isn't part of it, or give away a row that a rule hides. Other filters can still move past this one.
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DFSchemaRef, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, Extension, LogicalPlan, UserDefinedLogicalNode, UserDefinedLogicalNodeCore, lit};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::execution_plan::ReplaceChildrenOptions;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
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
        // Without a test, it is there to keep things apart. A filter that lets every row pass wouldn't last.
        if c.test == lit(true) {
            return Ok(Some(Arc::new(Wall(inputs[0].clone()))));
        }
        Ok(Some(Arc::new(FilterExec::try_new(test, inputs[0].clone())?)))
    }
}

/// Hands on its rows as they are. The optimizer can't move a filter past it, and so doesn't write the calculations below
/// into the filter. If each uses the one before twice, that would never end.
#[derive(Debug)]
struct Wall(Arc<dyn ExecutionPlan>);

impl DisplayAs for Wall {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Wall")
    }
}

impl ExecutionPlan for Wall {
    fn name(&self) -> &str {
        "Wall"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.0.properties()
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.0]
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn replace_children(
        self: Arc<Self>,
        mut c: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Wall(c.remove(0))))
    }
    fn with_new_children(self: Arc<Self>, mut c: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Wall(c.remove(0))))
    }
    fn execute(&self, partition: usize, ctx: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        self.0.execute(partition, ctx)
    }
}
