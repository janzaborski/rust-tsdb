use thiserror::Error;

use crate::engine::DbError;

#[derive(Error, Debug)]
pub enum ServerError {
    #[error(transparent)]
    Db(#[from] DbError),

    #[error(transparent)]
    Io(#[from] std::io::Error),

    #[error("invalid server configuration: {0}")]
    Config(String),
}
