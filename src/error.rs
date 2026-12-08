//! Error categories, reported the same way labgrid-client does.

pub enum CliError {
    /// Invalid usage or place state ("labrust: Error: <msg>", exit code 1)
    User(String),
    /// Failure reported by / talking to the coordinator
    /// ("Server error: Error: <msg>", exit code 1)
    Server(String),
    /// A failure labgrid-client does not catch (in a driver, e.g. an HTTP
    /// error from pdudaemon): Python prints a traceback ending in
    /// "<ExceptionType>: <msg>" and exits with code 2. This holds that line.
    Exception(String),
}
