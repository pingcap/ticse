// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Session-owned coordinator for the closed TPCC transaction flows.

use super::{
    delivery::DeliveryExecution,
    inventory::TransactionClass,
    new_order::NewOrderExecution,
    order_status::OrderStatusExecution,
    payment::PaymentExecution,
    plan::LocalTpccPlan,
    stock_level::StockLevelExecution,
    transaction::TpccTransactionContext,
    update::CurrentValueWorkspace,
    value::{TypedParameters, TypedQueryResult},
};
use crate::embedded_sql::{
    error::{Error, Result},
    executor::ExecutionTransaction,
    types::ErrorClass,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum CommitExpectation {
    ReadOnly,
    OnePhase,
}

enum TransactionFlow {
    Empty,
    NewOrder(NewOrderExecution),
    Payment(PaymentExecution),
    OrderStatus(OrderStatusExecution),
    Delivery(DeliveryExecution),
    StockLevel(StockLevelExecution),
}

/// Mutable SQL-layer state for exactly one U4 TPCC transaction.
///
/// U4 remains the only owner of locks, mutations, timestamps, persistence,
/// cleanup, and commit outcome. This value retains only bounded typed flow
/// state and the current rows returned by U4 lock acquisition.
pub(crate) struct TpccRunTransaction {
    plan_context: TpccTransactionContext,
    current_values: CurrentValueWorkspace,
    flow: TransactionFlow,
}

impl Default for TpccRunTransaction {
    fn default() -> Self {
        Self {
            plan_context: TpccTransactionContext::default(),
            current_values: CurrentValueWorkspace::default(),
            flow: TransactionFlow::Empty,
        }
    }
}

impl TpccRunTransaction {
    pub(crate) fn transaction_class(&self) -> Option<TransactionClass> {
        match self.flow {
            TransactionFlow::Empty => None,
            TransactionFlow::NewOrder(_) => Some(TransactionClass::NewOrder),
            TransactionFlow::Payment(_) => Some(TransactionClass::Payment),
            TransactionFlow::OrderStatus(_) => Some(TransactionClass::OrderStatus),
            TransactionFlow::Delivery(_) => Some(TransactionClass::Delivery),
            TransactionFlow::StockLevel(_) => Some(TransactionClass::StockLevel),
        }
    }

    pub(crate) async fn execute(
        &mut self,
        transaction: &mut dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
        parameters: &TypedParameters,
    ) -> Result<TypedQueryResult> {
        match plan.transaction() {
            TransactionClass::NewOrder => {
                if matches!(self.flow, TransactionFlow::Empty) {
                    self.flow = TransactionFlow::NewOrder(NewOrderExecution::default());
                }
                let TransactionFlow::NewOrder(flow) = &mut self.flow else {
                    return Err(invalid_session_state());
                };
                flow.execute(
                    &mut self.plan_context,
                    transaction,
                    plan,
                    &mut self.current_values,
                    parameters,
                )
                .await
            }
            TransactionClass::Payment => {
                if matches!(self.flow, TransactionFlow::Empty) {
                    self.flow = TransactionFlow::Payment(PaymentExecution::default());
                }
                let TransactionFlow::Payment(flow) = &mut self.flow else {
                    return Err(invalid_session_state());
                };
                flow.execute(
                    &mut self.plan_context,
                    transaction,
                    plan,
                    &mut self.current_values,
                    parameters,
                )
                .await
            }
            TransactionClass::OrderStatus => {
                if matches!(self.flow, TransactionFlow::Empty) {
                    self.flow = TransactionFlow::OrderStatus(OrderStatusExecution::default());
                }
                let TransactionFlow::OrderStatus(flow) = &mut self.flow else {
                    return Err(invalid_session_state());
                };
                flow.execute(&mut self.plan_context, transaction, plan, parameters)
                    .await
            }
            TransactionClass::Delivery => {
                if matches!(self.flow, TransactionFlow::Empty) {
                    self.flow = TransactionFlow::Delivery(DeliveryExecution::default());
                }
                let TransactionFlow::Delivery(flow) = &mut self.flow else {
                    return Err(invalid_session_state());
                };
                flow.execute(
                    &mut self.plan_context,
                    transaction,
                    plan,
                    &mut self.current_values,
                    parameters,
                )
                .await
            }
            TransactionClass::StockLevel => {
                if matches!(self.flow, TransactionFlow::Empty) {
                    self.flow = TransactionFlow::StockLevel(StockLevelExecution::default());
                }
                let TransactionFlow::StockLevel(flow) = &mut self.flow else {
                    return Err(invalid_session_state());
                };
                flow.execute(&mut self.plan_context, transaction, plan, parameters)
                    .await
            }
        }
    }

    pub(crate) fn validate_commit(&self) -> Result<CommitExpectation> {
        match &self.flow {
            TransactionFlow::Empty => Ok(CommitExpectation::ReadOnly),
            TransactionFlow::NewOrder(flow) => {
                flow.validate_commit(&self.current_values)?;
                Ok(CommitExpectation::OnePhase)
            }
            TransactionFlow::Payment(flow) => {
                flow.validate_commit(&self.current_values)?;
                Ok(CommitExpectation::OnePhase)
            }
            TransactionFlow::OrderStatus(flow) => {
                flow.validate_commit(&self.current_values)?;
                Ok(CommitExpectation::ReadOnly)
            }
            TransactionFlow::Delivery(flow) => flow.validate_commit(&self.current_values),
            TransactionFlow::StockLevel(flow) => {
                flow.validate_commit(&self.current_values)?;
                Ok(CommitExpectation::ReadOnly)
            }
        }
    }

    pub(crate) fn validate_plan(
        &mut self,
        transaction: &dyn ExecutionTransaction,
        plan: &LocalTpccPlan,
    ) -> Result<()> {
        self.plan_context.validate_plan(transaction, plan)
    }

    #[cfg(test)]
    pub(crate) fn catalog_identity(
        &self,
    ) -> Option<&crate::embedded_sql::catalog::snapshot::CatalogIdentity> {
        self.plan_context.catalog_identity()
    }
}

fn invalid_session_state() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidSessionState,
    }
}
