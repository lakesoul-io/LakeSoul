// SPDX-FileCopyrightText: 2026 LakeSoul Contributors
//
// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::sync::Arc;

use datafusion::arrow::error::ArrowError;
use datafusion::error::DataFusionError;
use datafusion_postgres::pgwire::error::{ErrorInfo, PgWireError};
use rootcause::ReportRef;
use rootcause::compat::ReportAsError;
use rootcause::markers::{Cloneable, Dynamic};
use tokio_postgres::error::SqlState;

pub(crate) fn user_error(code: &str, message: impl Into<String>) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_string(),
        code.to_string(),
        message.into(),
    )))
}

pub(crate) fn sqlstate_error(code: &SqlState, message: impl Into<String>) -> PgWireError {
    user_error(code.code(), message)
}

/// A setting value PostgreSQL would reject with `22023 invalid_parameter_value`,
/// raised inside query execution (for example by `set_config`) and mapped back
/// to that SQLSTATE by the statement error mapper.
#[derive(Debug)]
pub(crate) struct InvalidParameterValue(pub String);

impl std::fmt::Display for InvalidParameterValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for InvalidParameterValue {}

/// An INSERT passes through only metadata serialization failures and deadlocks.
pub(crate) fn metadata_retry_sqlstate(code: &SqlState) -> bool {
    *code == SqlState::T_R_SERIALIZATION_FAILURE
        || *code == SqlState::T_R_DEADLOCK_DETECTED
}

/// The metadata PostgreSQL errors that statement and commit paths pass through.
pub(crate) fn metadata_sqlstate(error: &tokio_postgres::Error) -> Option<&SqlState> {
    error.code().filter(|code| {
        metadata_retry_sqlstate(code)
            || **code == SqlState::LOCK_NOT_AVAILABLE
            || **code == SqlState::QUERY_CANCELED
    })
}

#[derive(Clone, Copy)]
pub(crate) enum ErrorCause<'a> {
    Error(&'a (dyn Error + 'static)),
    Report(ReportRef<'a, Dynamic, Cloneable>),
}

/// Independent failures with no single cause to use as the statement SQLSTATE.
pub(crate) struct AmbiguousCause;

impl<'a> ErrorCause<'a> {
    fn downcast<E: Error + 'static>(self) -> Option<&'a E> {
        match self {
            Self::Error(error) => error.downcast_ref(),
            Self::Report(report) => report.downcast_current_context(),
        }
    }

    pub(crate) fn downcast_ref<E: Error + 'static>(self) -> Option<&'a E> {
        self.downcast::<E>().or_else(|| {
            self.downcast::<ReportAsError<E>>()
                .map(|report| report.0.current_context())
        })
    }

    fn next(self) -> Result<Option<Self>, AmbiguousCause> {
        // `into_boxed_error()` erases the report's context type. Explicitly
        // boxed typed reports can also carry DataFusion or Arrow wrappers.
        let report = self
            .downcast::<ReportAsError>()
            .map(|error| error.0.as_ref())
            .or_else(|| {
                self.downcast::<ReportAsError<DataFusionError>>()
                    .map(|error| error.0.as_ref().into_dynamic())
            })
            .or_else(|| {
                self.downcast::<ReportAsError<ArrowError>>()
                    .map(|error| error.0.as_ref().into_dynamic())
            });
        if let Some(report) = report {
            return Ok(Some(Self::Report(report)));
        }
        if let Some(error) = self.downcast::<Arc<DataFusionError>>() {
            return Ok(Some(Self::Error(error.as_ref())));
        }
        if matches!(self.downcast::<DataFusionError>(), Some(DataFusionError::Collection(errors)) if errors.len() > 1)
        {
            return Err(AmbiguousCause);
        }
        match self {
            Self::Error(error) => Ok(error.source().map(Self::Error)),
            Self::Report(report) => match report.children().len() {
                0 => Ok(report.current_context_error_source().map(Self::Error)),
                1 => Ok(report.children().get(0).map(Self::Report)),
                _ => Err(AmbiguousCause),
            },
        }
    }
}

/// DataFusion and Arrow expose their wrappers through `source()`. A boxed
/// rootcause report does not; inspect its context before following its cause.
pub(crate) fn classify_error<'a, T>(
    error: &'a (dyn Error + 'static),
    mut classify: impl FnMut(ErrorCause<'a>) -> Option<T>,
) -> Result<Option<T>, AmbiguousCause> {
    let mut cause = ErrorCause::Error(error);
    loop {
        if let Some(result) = classify(cause) {
            return Ok(Some(result));
        }
        let Some(next) = cause.next()? else {
            return Ok(None);
        };
        cause = next;
    }
}
