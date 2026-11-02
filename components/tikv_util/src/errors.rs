// Copyright 2025 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::{error, fmt, io, ops};

pub type BoxError = Box<dyn std::error::Error + Sync + Send>;

pub struct ErrorWithCtx<E> {
    pub inner: E,
    ctx: String,
}

impl<E: error::Error> fmt::Debug for ErrorWithCtx<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?} ({})", self.inner, self.ctx)
    }
}

impl<E: error::Error> fmt::Display for ErrorWithCtx<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.inner, self.ctx)
    }
}

impl<E: error::Error> error::Error for ErrorWithCtx<E> {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        self.inner.source()
    }
}

impl<E> ops::Deref for ErrorWithCtx<E> {
    type Target = E;

    fn deref(&self) -> &E {
        &self.inner
    }
}

impl<E> ErrorWithCtx<E> {
    pub fn new(e: E, ctx: String) -> Self {
        Self { inner: e, ctx }
    }

    pub fn ctx(&self) -> &str {
        &self.ctx
    }
}

// Ref: [`anyhow::Context`](https://github.com/dtolnay/anyhow/blob/1.0.26/src/lib.rs#L543)
pub trait Context<T, E> {
    fn ctx<C>(self, ctx: C) -> Result<T, ErrorWithCtx<E>>
    where
        C: fmt::Display + Send + Sync + 'static;

    fn with_ctx<C, F>(self, f: F) -> Result<T, ErrorWithCtx<E>>
    where
        C: fmt::Display + Send + Sync + 'static,
        F: FnOnce() -> C;
}

pub type IoError = ErrorWithCtx<io::Error>;

impl<T> Context<T, io::Error> for io::Result<T> {
    fn ctx<C>(self, ctx: C) -> Result<T, IoError>
    where
        C: fmt::Display + Send + Sync + 'static,
    {
        self.map_err(|err| ErrorWithCtx {
            inner: err,
            ctx: format!("{ctx}"),
        })
    }

    fn with_ctx<C, F>(self, ctx_fn: F) -> Result<T, IoError>
    where
        C: fmt::Display + Send + Sync + 'static,
        F: FnOnce() -> C,
    {
        self.map_err(|err| ErrorWithCtx {
            inner: err,
            ctx: format!("{}", ctx_fn()),
        })
    }
}
